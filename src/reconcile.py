#!/usr/bin/env python3
"""Réconciliation quotidienne RPOS vs base SQL — demande explicite du 2026-12-01 : "je dois
faire un cron qui va faire la vérification des donner du jour qu'il a récupéré si c'est le même
nombre dans sa base et qui est sur api... si y a un écart il doit lancer une extraction auto".

Usage (lancé par cron juste après minuit, ex: 00h15) :
  python src/reconcile.py                — vérifie HIER (journée calendaire complète qui vient
                                            de se terminer), les 4 flux, tous les magasins.
  python src/reconcile.py --date JJ-MM-AAAA — force une journée précise (utile pour rejouer un
                                            contrôle après coup, ex: suite à une alerte).
  --shops 035,110                        — limite le contrôle à ces magasins précis.
  --flows sales,stock,delivery,supplier_order — limite le contrôle à ces flux précis (défaut :
                                            les 4), équivalent à combiner les flags ci-dessous.
  --sales / --stock / --delivery / --supplier — flags dédiés par flux (demande explicite du
                                            2026-12-03), combinables : "--stock --delivery" ne
                                            vérifie que ces deux flux. Si AUCUN de ces flags ni
                                            --flows n'est fourni, les 4 flux sont vérifiés
                                            (comportement par défaut inchangé).

Pour chaque magasin et chaque flux : compte RPOS (appel léger, pas de téléchargement complet,
cf. rpos_client.count_rpos_rows) vs compte SQL (COUNT(*) filtré sur la même journée). Si écart
(RPOS != base), relance automatiquement `run_<flux>.py sync --date <jour> --shops <magasin>`
pour CE magasin précis — sûr grâce à l'upsert déjà en place sur delivery/supplier_order
(MERGE) et à l'anti-doublon sur sales/stock (INSERT ... WHERE NOT EXISTS) : aucun risque de
doublon à relancer la même journée plusieurs fois, quelle que soit la cause de l'écart (ligne
RPOS statut changé entre-temps, échec réseau transitoire du run initial, etc.).

Ne modifie JAMAIS sync_state.py (ni directement, ni via le sous-process relancé — --date
n'avance jamais last_synced_until, cf. chunked_sync.sync_or_backfill(advance_state=False)) : ce
contrôle est un filet de sécurité a posteriori, jamais une source de vérité sur la progression
normale de la synchro incrémentale.
"""
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone

from dotenv import load_dotenv

sys.path.insert(0, os.path.dirname(__file__))

BASE_DIR = os.path.join(os.path.dirname(__file__), "..")
load_dotenv(os.path.join(BASE_DIR, ".env"))

from shops import load_shops as _load_shops, ensure_shop_id
import chunked_sync
from rpos_client import count_rpos_rows, fetch_all_stock_moves, RposError
from run_logger import RunLogger
import mailer
import db_writer
import stock_db_writer
import delivery_db_writer
import supplier_order_db_writer

ALL_FLOWS = ("sales", "stock", "delivery", "supplier_order")

# Flag CLI dédié par flux (demande explicite du 2026-12-03 : "--stock... il doit prendre que
# pour les stok... si je met tout --stock --supplier --delivery") — combinable avec --flows,
# mappé 1:1 sur les clés de ALL_FLOWS/_FLOW_CONFIG.
_FLOW_FLAGS = {
    "--sales": "sales",
    "--stock": "stock",
    "--delivery": "delivery",
    "--supplier": "supplier_order",
}


def load_shops() -> list:
    return _load_shops(BASE_DIR)


def _count_sql(conn, table: str, date_column: str, shop_column: str, shop_reference: str,
                day_start: datetime, day_end: datetime) -> int:
    cursor = conn.cursor()
    cursor.execute(
        f"SELECT COUNT(*) FROM {table} WHERE {shop_column} = ? AND {date_column} >= ? AND {date_column} <= ?;",
        shop_reference, day_start, day_end,
    )
    return cursor.fetchone()[0]


def _count_rpos_stock(shop: dict, day_start: datetime, day_end: datetime) -> int:
    """/api/stock_move/ n'a pas de "count" documenté comme fiable (pagination par taille de
    page, jamais next_page, cf. rpos_client.fetch_all_stock_moves) — compte réellement en
    paginant plutôt que de risquer un count RPOS absent/faux qui déclencherait des extractions
    automatiques inutiles à chaque exécution du cron."""
    result = fetch_all_stock_moves(shop, day_start, day_end, lambda rows, reported: None)
    return result["total"]


# Un seul endroit par flux : nom RPOS (path + préfixe de filtre date), writer SQL (module +
# nom de fonction _table_name), colonnes SQL (date/shop), et le mode run_*.py à relancer.
_FLOW_CONFIG = {
    "sales": {
        "label": "ventes",
        "run_module": "run",
        "writer": db_writer,
        "date_column": "[date]",
        "shop_column": "[numéro magasin]",
        "rpos_count": lambda shop, ds, de: count_rpos_rows(shop, "/api/product_line/", "date", ds, de),
    },
    "stock": {
        "label": "mouvements de stock",
        "run_module": "run_stock",
        "writer": stock_db_writer,
        "date_column": "[date]",
        "shop_column": "[numéro magasin]",
        "rpos_count": _count_rpos_stock,
    },
    "delivery": {
        "label": "réceptions",
        "run_module": "run_delivery",
        "writer": delivery_db_writer,
        "table_name_fn": lambda: delivery_db_writer._delivery_table_name(),
        "date_column": "[date]",
        "shop_column": "[numéro magasin]",
        "rpos_count": lambda shop, ds, de: count_rpos_rows(shop, "/api/delivery/", "date", ds, de),
    },
    "supplier_order": {
        "label": "commandes fournisseur",
        "run_module": "run_supplier_order",
        "writer": supplier_order_db_writer,
        "table_name_fn": lambda: supplier_order_db_writer._supplier_order_table_name(),
        "date_column": "[OrderDate]",
        "shop_column": "[ShopReference]",
        "rpos_count": lambda shop, ds, de: count_rpos_rows(shop, "/api/supplier_order/", "date", ds, de),
    },
}


def _table_name(flow: str) -> str:
    cfg = _FLOW_CONFIG[flow]
    if "table_name_fn" in cfg:
        return cfg["table_name_fn"]()
    return cfg["writer"]._table_name()


def check_shop_flow(shop: dict, flow: str, day_start: datetime, day_end: datetime) -> dict:
    """Retourne {"rpos": N, "db": M, "match": bool} pour un magasin/flux/journée donnés. Lève
    si l'appel RPOS ou SQL échoue (l'appelant décide s'il considère ça comme un écart ou une
    erreur à part, cf. main())."""
    cfg = _FLOW_CONFIG[flow]
    writer = cfg["writer"]
    rpos_count = cfg["rpos_count"](shop, day_start, day_end)

    conn = writer._connection()
    try:
        table = _table_name(flow)
        db_count = _count_sql(
            conn, table, cfg["date_column"], cfg["shop_column"],
            shop["shop_reference"], day_start, day_end,
        )
    finally:
        conn.close()

    return {"rpos": rpos_count, "db": db_count, "match": rpos_count == db_count}


def trigger_reextraction(flow: str, shop_reference: str, day: datetime) -> bool:
    """Relance en sous-process `python src/run_<flow>.py sync --date JJ-MM-AAAA --shops <ref>`
    pour CE magasin précis — même interpréteur Python que celui qui exécute reconcile.py
    (sys.executable), jamais un simple "python" qui pourrait pointer vers un autre environnement
    virtuel sur le serveur. Retourne True si le sous-process a terminé avec un code 0."""
    cfg = _FLOW_CONFIG[flow]
    run_script = os.path.join(os.path.dirname(__file__), f"{cfg['run_module']}.py")
    date_str = day.strftime("%d-%m-%Y")
    cmd = [sys.executable, run_script, "sync", "--date", date_str, "--shops", shop_reference]
    print(f"[{shop_reference}] écart {cfg['label']} détecté — relance automatique : {' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=os.path.dirname(__file__))
    return result.returncode == 0


def main() -> None:
    now = datetime.now(timezone.utc)

    try:
        forced_date = chunked_sync.parse_forced_date(sys.argv)
    except ValueError as err:
        print(str(err), file=sys.stderr)
        sys.exit(1)

    if forced_date is not None:
        day_start, day_end = chunked_sync.day_bounds(forced_date)
    else:
        # Lancé juste après minuit (cf. module docstring) : HIER, journée calendaire complète —
        # jamais aujourd'hui, qui vient à peine de commencer et n'a quasiment aucune donnée.
        yesterday = (now - timedelta(days=1)).date()
        day_start, day_end = chunked_sync.day_bounds(yesterday)

    try:
        shop_filter = chunked_sync.parse_shop_filter(sys.argv)
        shops = chunked_sync.filter_shops(load_shops(), shop_filter)
    except ValueError as err:
        print(str(err), file=sys.stderr)
        sys.exit(1)

    # Demande explicite du 2026-12-03 : flags dédiés par flux (--sales/--stock/--delivery/
    # --supplier), combinables entre eux ET avec --flows — "--stock --delivery" ne vérifie que
    # ces deux flux. Aucun des deux (flags ou --flows) fourni -> les 4 flux (comportement par
    # défaut inchangé).
    requested = set()
    for flag, flow in _FLOW_FLAGS.items():
        if flag in sys.argv:
            requested.add(flow)

    if "--flows" in sys.argv:
        idx = sys.argv.index("--flows")
        if idx + 1 >= len(sys.argv):
            print("--flows requiert une valeur, ex: --flows sales,stock", file=sys.stderr)
            sys.exit(1)
        from_flows_option = {f.strip() for f in sys.argv[idx + 1].split(",") if f.strip()}
        unknown = from_flows_option - set(ALL_FLOWS)
        if unknown:
            print(f"Flux inconnu(s) : {', '.join(sorted(unknown))} (disponibles : {', '.join(ALL_FLOWS)})", file=sys.stderr)
            sys.exit(1)
        requested |= from_flows_option

    flows = [f for f in ALL_FLOWS if f in requested] if requested else list(ALL_FLOWS)

    with RunLogger("reconcile") as logger:
        print(f"Log complet de cette exécution : {logger.file_path}")
        print(f"Réconciliation RPOS vs base SQL pour {day_start.date().isoformat()} — flux : {', '.join(flows)}")

        mismatches = []
        errors = []
        for shop in shops:
            shop_reference = shop["shop_reference"]
            shop_with_id = ensure_shop_id(shop)
            for flow in flows:
                cfg = _FLOW_CONFIG[flow]
                if not cfg["writer"].is_configured():
                    continue  # pas de base configurée pour ce flux : rien à comparer
                try:
                    result = check_shop_flow(shop_with_id, flow, day_start, day_end)
                except Exception as err:
                    msg = f"[{shop_reference}] {cfg['label']} : vérification impossible : {err}"
                    print(msg, file=sys.stderr)
                    errors.append((shop_reference, flow, str(err)))
                    continue

                if result["match"]:
                    print(f"[{shop_reference}] {cfg['label']} : OK ({result['rpos']} ligne(s) des deux côtés)")
                    logger.record_shop_ok(f"{shop_reference}:{flow}", result["rpos"])
                else:
                    print(
                        f"[{shop_reference}] {cfg['label']} : ÉCART — RPOS={result['rpos']}, "
                        f"base={result['db']}"
                    )
                    reextraction_day = datetime(day_start.year, day_start.month, day_start.day, tzinfo=timezone.utc).date()
                    ok = trigger_reextraction(flow, shop_reference, reextraction_day)
                    # Un code retour 0 veut juste dire que le sous-process n'a pas levé — jamais
                    # une garantie que l'écart est comblé (RPOS a pu re-servir le même compte, ou
                    # des lignes ont pu être rejetées silencieusement côté writer). On revérifie
                    # le compte en base après coup avant d'annoncer un succès (bug observé en
                    # prod le 2026-12-03 : "terminée avec succès" alors que le compte n'avait pas
                    # bougé).
                    if ok:
                        try:
                            recheck = check_shop_flow(shop_with_id, flow, day_start, day_end)
                        except Exception as err:
                            recheck = None
                            msg = f"réextraction terminée mais revérification impossible : {err}"
                            print(f"[{shop_reference}] {cfg['label']} : {msg}", file=sys.stderr)
                            errors.append((shop_reference, flow, msg))
                        if recheck is not None and recheck["match"]:
                            print(f"[{shop_reference}] {cfg['label']} : réextraction terminée avec succès (écart corrigé)")
                            logger.record_shop_ok(f"{shop_reference}:{flow}", recheck["rpos"], detail="écart corrigé")
                            continue
                        if recheck is not None:
                            result = recheck
                            print(
                                f"[{shop_reference}] {cfg['label']} : écart PERSISTANT après réextraction — "
                                f"RPOS={result['rpos']}, base={result['db']}"
                            )
                    else:
                        msg = "réextraction automatique échouée (code retour non nul)"
                        print(f"[{shop_reference}] {cfg['label']} : {msg}", file=sys.stderr)
                        logger.record_shop_failed(f"{shop_reference}:{flow}", msg)
                    mismatches.append((shop_reference, flow, result))

        print(f"\n=== Bilan réconciliation {day_start.date().isoformat()} ===")
        print(f"Écarts détectés : {len(mismatches)}")
        for shop_reference, flow, result in mismatches:
            print(f"  - [{shop_reference}] {_FLOW_CONFIG[flow]['label']} : RPOS={result['rpos']}, base={result['db']}")
        if errors:
            print(f"Vérifications impossibles : {len(errors)}")
            for shop_reference, flow, err in errors:
                print(f"  - [{shop_reference}] {_FLOW_CONFIG[flow]['label']} : {err}")

        if mailer.is_configured():
            try:
                if logger.has_errors() or mismatches:
                    subject = f"[rpos-reconcile] ÉCARTS — {len(mismatches)} écart(s) détecté(s) ({day_start.date().isoformat()})"
                else:
                    subject = f"[rpos-reconcile] OK — aucun écart ({day_start.date().isoformat()})"
                mailer.send_alert(subject, logger.render_email_body())
                print("Email envoyé.")
            except Exception as mail_err:
                print(f"⚠ Échec de l'envoi de l'email : {mail_err}", file=sys.stderr)


if __name__ == "__main__":
    main()
