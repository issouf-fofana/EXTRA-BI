#!/usr/bin/env python3
"""Point d'entrée pour les commandes fournisseur RPOS (/api/supplier_order/ +
/api/supplier_order_line/) — même surface CLI que run.py/run_stock.py/run_delivery.py :
  python src/run_supplier_order.py sync                  — incrémental (à relancer périodiquement, ex: cron)
  python src/run_supplier_order.py sync --date JJ-MM-AAAA — force UNE journée calendaire précise
  python src/run_supplier_order.py sync --from JJ-MM-AAAA --to JJ-MM-AAAA — force une période exacte
  python src/run_supplier_order.py backfill [jours]       — historique (défaut 90 jours)
  --shops 035,110,220                                      — limite le traitement à ces magasins précis

Utilise les mêmes shops.json/.env que run.py/run_stock.py/run_delivery.py (RPOS_USER/
RPOS_PASSWORD, OUTPUT_DIR, EXPORT_DEST_DIR, etc.) mais un fichier d'état de synchro SÉPARÉ
(data/sync_state_supplier_order.json) — la progression de la synchro des ventes, du stock, des
réceptions et des commandes fournisseur pour un même magasin sont quatre flux indépendants, qui
ne doivent jamais s'écraser mutuellement.

Deux entités liées (même principe que delivery/delivery_line, deux tables SQL séparées reliées
comme en SQL classique) : /api/supplier_order/ (en-tête de commande) et
/api/supplier_order_line/ (chaque article commandé). Même structure de module que
run_delivery.py — voir ce fichier pour le détail des commentaires sur le mécanisme de fusion des
deux CSV de tranche.

Confirmé par appel réel le 2026-11-24 (magasin 035, src/diag_supplier_order_fields.py) :
- ni supplier_order ni supplier_order_line n'ont de champ shop dans la réponse RPOS — le numéro
  magasin vient de la requête (shop_reference connu de l'appelant), même situation que
  stock_move.
- /api/supplier_order/ filtre correctement sur date_0/date_1.
- /api/supplier_order_line/ IGNORE ce filtre (count quasi inchangé) — filtré sur
  created_at_0/created_at_1 à la place, même piège que delivery_line.
"""
import functools
import os
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone

from dotenv import load_dotenv

sys.path.insert(0, os.path.dirname(__file__))

BASE_DIR = os.path.join(os.path.dirname(__file__), "..")
load_dotenv(os.path.join(BASE_DIR, ".env"))

# Doit être fixé AVANT `import sync_state` : sync_state.py lit SYNC_STATE_FILE au moment de
# l'import (STATE_FILE = os.environ.get(...) au niveau module).
os.environ.setdefault("SYNC_STATE_FILE", os.path.join(BASE_DIR, "data", "sync_state_supplier_order.json"))

from rpos_client import fetch_all_supplier_orders, fetch_all_supplier_order_lines, RposError
from supplier_order_csv_writer import write_supplier_order_rows, write_supplier_order_line_rows
from shops import load_shops as _load_shops, ensure_shop_id
import chunked_sync
import sync_state
import export_dest
import progress_bar
from run_logger import RunLogger
import mailer
import supplier_order_db_writer
import shop_lock

# SUPPLIER_ORDER_OUTPUT_DIR a priorité : dossier dédié aux commandes fournisseur, séparé des
# ventes/stock/réceptions. Si absente, retombe sur OUTPUT_DIR (comportement historique, les
# types de CSV cohabitent).
OUTPUT_DIR = os.environ.get("SUPPLIER_ORDER_OUTPUT_DIR") or os.environ.get("OUTPUT_DIR", os.path.join(BASE_DIR, "data", "output"))
OVERLAP_MINUTES = 30  # même marge de sécurité que run.py/run_stock.py/run_delivery.py

# Même marge que run.py/run_stock.py/run_delivery.py (voir ces fichiers pour le détail) : évite
# d'interroger RPOS jusqu'à l'instant présent exact, où le count annoncé peut encore changer
# entre deux tentatives sur un magasin actif. Rattrapé sans perte au passage suivant grâce à
# OVERLAP_MINUTES.
NOW_SAFETY_MARGIN_MINUTES = 2

MAX_SHOP_ATTEMPTS = chunked_sync.MAX_SHOP_ATTEMPTS
CHUNK_DAYS = 1  # même principe que run.py/run_stock.py/run_delivery.py : découpage pour robustesse/reprise sur gros volume

# Mêmes paramètres que run.py/run_stock.py/run_delivery.py : plusieurs magasins en parallèle,
# verrou anti-chevauchement distinct ("supplier_order", jamais mélangé avec
# "sales"/"stock"/"delivery" sur le même magasin).
SUPPLIER_ORDER_SYNC_WORKERS = 10


def load_shops() -> list:
    return _load_shops(BASE_DIR)


def _supplier_order_file_name(shop: dict, date_end: datetime) -> str:
    stamp = date_end.strftime("%Y-%m-%dT%H-%M-%S")
    return os.path.join(OUTPUT_DIR, f"{shop['shop_reference']}_commandes-fournisseur_{stamp}.csv")


def _supplier_order_line_file_name(shop: dict, date_end: datetime) -> str:
    stamp = date_end.strftime("%Y-%m-%dT%H-%M-%S")
    return os.path.join(OUTPUT_DIR, f"{shop['shop_reference']}_commandes-fournisseur-lignes_{stamp}.csv")


def _line_run_key(shop_reference: str, label: str, date_start: datetime, date_end: datetime) -> str:
    """Même formule que run_delivery.py::_line_run_key (voir ce fichier pour le détail), sur un
    shop_reference distinct (suffixe __lines) pour que les fichiers de tranche des lignes
    d'article ne collisionnent jamais avec ceux de l'en-tête de commande."""
    return f"{shop_reference}__lines:{label}:{date_start.isoformat()}:{date_end.isoformat()}"


def _fetch_and_write(shop: dict, date_start: datetime, date_end: datetime, final_path: str,
                      chunk_index: int = None, label: str = "synchro",
                      period_start: datetime = None, period_end: datetime = None,
                      counters: dict = None) -> dict:
    """Récupère les commandes fournisseur (en-têtes) ET leurs lignes d'article pour la même
    fenêtre, écrit deux fichiers de tranche CSV séparés, insère dans les deux tables SQL si
    configuré. Même mécanisme que run_delivery.py::_fetch_and_write — voir ce fichier pour le
    détail des commentaires."""
    partial_path = final_path + ".part"
    if os.path.exists(partial_path):
        os.remove(partial_path)

    effective_chunk_index = chunk_index if chunk_index is not None else 0
    line_run_key = _line_run_key(shop["shop_reference"], label, period_start, period_end)
    line_partial_path = _line_chunk_path(shop, line_run_key, effective_chunk_index)

    prefix = f"[{shop['shop_reference']}] tranche {chunk_index} " if chunk_index is not None else f"[{shop['shop_reference']}] "

    # --- 1. En-têtes de commande (/api/supplier_order/) ---
    running_total = 0
    all_order_rows = []

    def on_order_page(rows, reported_count):
        nonlocal running_total
        write_supplier_order_rows(partial_path, rows, shop_reference=shop["shop_reference"], append=True)
        all_order_rows.extend(rows)
        running_total += len(rows)
        progress_bar.render(running_total, reported_count, prefix + "(commandes) ")

    try:
        order_result = fetch_all_supplier_orders(shop, date_start, date_end, on_order_page)
    finally:
        progress_bar.finish()

    # --- 2. Lignes d'article commandées (/api/supplier_order_line/), fichier de tranche séparé ---
    if os.path.exists(line_partial_path):
        os.remove(line_partial_path)

    running_total_lines = 0
    all_order_line_rows = []

    def on_line_page(rows, reported_count):
        nonlocal running_total_lines
        write_supplier_order_line_rows(line_partial_path, rows, append=True)
        all_order_line_rows.extend(rows)
        running_total_lines += len(rows)
        progress_bar.render(running_total_lines, reported_count, prefix + "(lignes) ")

    try:
        line_result = fetch_all_supplier_order_lines(shop, date_start, date_end, on_line_page)
    finally:
        progress_bar.finish()

    # --- Réconciliation (unique, couvre les deux appels) ---
    covers_now = (datetime.now(timezone.utc) - date_end) <= timedelta(minutes=NOW_SAFETY_MARGIN_MINUTES + 1)

    def _reconciliation_ok(reported, total):
        return reported is None or total == reported or (covers_now and total >= reported)

    order_reported = order_result.get("reported_count")
    order_total = order_result["total"]
    line_reported = line_result.get("reported_count")
    line_total = line_result["total"]

    if not _reconciliation_ok(order_reported, order_total):
        os.remove(partial_path)
        if os.path.exists(line_partial_path):
            os.remove(line_partial_path)
        raise RposError(
            f"Réconciliation échouée (commandes fournisseur) : RPOS annonçait {order_reported} ligne(s), {order_total} reçue(s) et écrite(s)."
        )
    if not _reconciliation_ok(line_reported, line_total):
        os.remove(partial_path)
        if os.path.exists(line_partial_path):
            os.remove(line_partial_path)
        raise RposError(
            f"Réconciliation échouée (lignes de commande fournisseur) : RPOS annonçait {line_reported} ligne(s), {line_total} reçue(s) et écrite(s)."
        )

    # --- Insertion en base AVANT la promotion des CSV en fichiers finaux ---
    if supplier_order_db_writer.is_configured():
        db_inserted = supplier_order_db_writer.insert_supplier_order_rows(shop["shop_reference"], all_order_rows)
        db_skipped = len(all_order_rows) - db_inserted
        prefix_log = f"[{shop['shop_reference']}] tranche {chunk_index}" if chunk_index is not None else f"[{shop['shop_reference']}]"
        print(f"{prefix_log} {db_inserted} commande(s) fournisseur insérée(s) en base ({db_skipped} doublon(s) ignoré(s))")

        line_inserted = supplier_order_db_writer.insert_supplier_order_line_rows(shop["shop_reference"], all_order_line_rows)
        line_skipped = len(all_order_line_rows) - line_inserted
        print(f"{prefix_log} {line_inserted} ligne(s) de commande fournisseur insérée(s) en base ({line_skipped} doublon(s) ignoré(s))")

        # Accumulé au niveau du magasin (plusieurs tranches possibles) — lu ensuite par
        # _process_shop pour le récap final (demande du 2026-11-30 : nombre inséré en base par
        # magasin, en plus du nombre récupéré depuis RPOS).
        if counters is not None:
            counters["db_order_inserted"] = counters.get("db_order_inserted", 0) + db_inserted
            counters["db_line_inserted"] = counters.get("db_line_inserted", 0) + line_inserted

    # --- Promotion atomique des deux fichiers de tranche ---
    if order_total > 0:
        os.replace(partial_path, final_path)
    elif os.path.exists(partial_path):
        os.remove(partial_path)

    if line_total == 0 and os.path.exists(line_partial_path):
        os.remove(line_partial_path)

    return order_result


def _line_chunk_path(shop: dict, run_key: str, chunk_index: int) -> str:
    return chunked_sync.chunk_file_name(OUTPUT_DIR, f"{shop['shop_reference']}__lines", run_key, chunk_index)


def _sync_or_backfill(shop: dict, date_start: datetime, date_end: datetime, label: str, advance_state: bool = True) -> dict:
    """Retourne un dict récap pour CE magasin (demande du 2026-11-30, même principe que
    run_delivery.py::_sync_or_backfill) — counters est un dict local à CET appel, jamais partagé
    entre magasins traités en parallèle."""
    line_run_key = _line_run_key(shop["shop_reference"], label, date_start, date_end)
    chunks = chunked_sync.build_chunks(date_start, date_end, CHUNK_DAYS)
    counters = {}

    fetch_fn = functools.partial(
        _fetch_and_write, label=label, period_start=date_start, period_end=date_end, counters=counters
    )

    total = chunked_sync.sync_or_backfill(
        shop, date_start, date_end, label, OUTPUT_DIR, fetch_fn, _supplier_order_file_name,
        CHUNK_DAYS, advance_state=advance_state,
    )

    line_chunk_paths = [_line_chunk_path(shop, line_run_key, i) for i in range(len(chunks))]
    line_final_path = _supplier_order_line_file_name(shop, date_end)
    line_total = chunked_sync.merge_chunk_files(line_chunk_paths, line_final_path)

    return {
        "total": total,
        "line_total": line_total,
        "period_start": date_start,
        "period_end": date_end,
        "db_order_inserted": counters.get("db_order_inserted"),
        "db_line_inserted": counters.get("db_line_inserted"),
    }


def sync_shop(shop: dict, forced_date: date = None, forced_range: tuple = None) -> dict:
    """Même logique que run.py/run_stock.py/run_delivery.py::sync_shop — voir ces fichiers pour
    le détail des règles de reprise (overlap, premier lancement = hier complet + aujourd'hui,
    --date/--from/--to n'avancent jamais last_synced_until)."""
    now = datetime.now(timezone.utc)
    safe_now = now - timedelta(minutes=NOW_SAFETY_MARGIN_MINUTES)

    if forced_date is not None:
        date_start, date_end = chunked_sync.day_bounds(forced_date)
        print(f"[{shop['shop_reference']}] synchro commandes fournisseur (jour forcé {forced_date.isoformat()}) {date_start.isoformat()} -> {date_end.isoformat()}")
        return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=False)

    if forced_range is not None:
        date_start, date_end = forced_range
        print(f"[{shop['shop_reference']}] synchro commandes fournisseur (période forcée) {date_start.isoformat()} -> {date_end.isoformat()}")
        return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=False)

    # Demande explicite du 2026-12-03 : "quand je fair sync il recupere les donner d'hier 00h a
    # auj 23h59" — TOUJOURS hier (00h00) -> maintenant à chaque lancement, peu importe
    # last_synced_until (continue d'avancer, utile pour reconcile.py/diagnostic, mais plus
    # utilisé ici pour calculer la fenêtre). Remplace l'ancienne fenêtre glissante
    # (last_synced_until - OVERLAP_MINUTES) — sûr grâce à l'upsert déjà en place.
    yesterday_start, _ = chunked_sync.day_bounds((now - timedelta(days=1)).date())
    date_start = yesterday_start
    date_end = safe_now

    print(f"[{shop['shop_reference']}] synchro commandes fournisseur {date_start.isoformat()} -> {date_end.isoformat()}")
    return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=True)


def backfill_shop(shop: dict, days: int) -> dict:
    now = datetime.now(timezone.utc)
    date_start = now - timedelta(days=days)
    print(f"[{shop['shop_reference']}] backfill commandes fournisseur {days}j : {date_start.isoformat()} -> {now.isoformat()}")
    return _sync_or_backfill(shop, date_start, now, "backfill")


def _process_shop(shop: dict, logger: RunLogger, mode: str, forced_date: date = None,
                   forced_range: tuple = None, days: int = None) -> None:
    """Même pattern que run.py/run_stock.py/run_delivery.py::_process_shop — verrou
    prefix="supplier_order", distinct de "sales"/"stock"/"delivery" sur le même magasin."""
    shop_reference = shop["shop_reference"]
    if not shop_lock.acquire(shop_reference, prefix="supplier_order"):
        print(f"[{shop_reference}] déjà en cours de traitement par une autre exécution — ignoré")
        return

    shop_started_at = datetime.now(timezone.utc)
    try:
        if mode == "sync":
            result = sync_shop(ensure_shop_id(shop), forced_date=forced_date, forced_range=forced_range)
        else:
            result = backfill_shop(ensure_shop_id(shop), days)
        shop_ended_at = datetime.now(timezone.utc)
        detail = f"{result['line_total']} ligne(s) d'article"
        if result["db_line_inserted"] is not None:
            detail += f", {result['db_line_inserted']} insérée(s)/mise(s) à jour en base"
        logger.record_shop_ok(
            shop_reference, result["total"],
            period_start=result["period_start"], period_end=result["period_end"],
            shop_started_at=shop_started_at, shop_ended_at=shop_ended_at,
            db_inserted=result["db_order_inserted"], detail=detail,
        )
    except Exception as err:
        msg = f"ÉCHEC définitif après {MAX_SHOP_ATTEMPTS} tentative(s) : {err}"
        print(f"[{shop_reference}] {msg}", file=sys.stderr)
        logger.record_shop_failed(shop_reference, msg)
    finally:
        shop_lock.release(shop_reference, prefix="supplier_order")


def main() -> None:
    if len(sys.argv) < 2 or sys.argv[1] not in ("sync", "backfill"):
        print(
            "Usage : python src/run_supplier_order.py sync [--date JJ-MM-AAAA | --from JJ-MM-AAAA --to JJ-MM-AAAA] [--shops 035,110]"
            " | backfill [jours] [--shops 035,110]",
            file=sys.stderr,
        )
        sys.exit(1)

    mode = sys.argv[1]
    log_mode = f"supplier_order_{mode}"
    try:
        shop_filter = chunked_sync.parse_shop_filter(sys.argv)
        shops = chunked_sync.filter_shops(load_shops(), shop_filter)
    except ValueError as err:
        print(str(err), file=sys.stderr)
        sys.exit(1)
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    with RunLogger(log_mode) as logger:
        print(f"Log complet de cette exécution : {logger.file_path}")

        if export_dest.is_configured():
            print(f"Destination externe configurée : les CSV seront aussi copiés vers {os.environ.get('EXPORT_DEST_DIR')}")
        else:
            print("Aucune destination externe configurée (EXPORT_DEST_DIR vide dans .env) — les CSV resteront uniquement dans " + OUTPUT_DIR)

        if supplier_order_db_writer.is_configured():
            try:
                supplier_order_db_writer.check_connection()
                print(
                    f"Base SQL Server configurée : les commandes fournisseur seront aussi insérées dans "
                    f"{os.environ.get('DB_NAME')}.{os.environ.get('DB_SUPPLIER_ORDER_TABLE', 'supplier_order_asten_2026')} "
                    f"et {os.environ.get('DB_NAME')}.{os.environ.get('DB_SUPPLIER_ORDER_LINE_TABLE', 'supplier_order_line_asten_2026')}"
                )
            except Exception as db_err:
                print(f"⚠ Connexion à la base SQL Server impossible : {db_err}", file=sys.stderr)
                sys.exit(1)
        else:
            print("Aucune base SQL Server configurée (DB_ENABLED vide/false dans .env) — commandes fournisseur écrites en CSV uniquement.")

        if mode == "sync":
            try:
                forced_date = chunked_sync.parse_forced_date(sys.argv)
                forced_range = chunked_sync.parse_forced_range(sys.argv)
                if forced_date is not None and forced_range is not None:
                    raise ValueError("--date et --from/--to sont exclusifs : utilisez l'un ou l'autre, pas les deux.")
            except ValueError as err:
                print(str(err), file=sys.stderr)
                sys.exit(1)
            with ThreadPoolExecutor(max_workers=SUPPLIER_ORDER_SYNC_WORKERS) as executor:
                futures = [
                    executor.submit(_process_shop, shop, logger, "sync", forced_date=forced_date, forced_range=forced_range)
                    for shop in shops
                ]
                for future in as_completed(futures):
                    future.result()
        elif mode == "backfill":
            positional = chunked_sync.positional_args(sys.argv)
            days = int(positional[0]) if positional else 90
            with ThreadPoolExecutor(max_workers=SUPPLIER_ORDER_SYNC_WORKERS) as executor:
                futures = [
                    executor.submit(_process_shop, shop, logger, "backfill", days=days)
                    for shop in shops
                ]
                for future in as_completed(futures):
                    future.result()

        failing = sync_state.get_failing_shops()
        if failing:
            print(f"\n⚠ Magasin(s) en échec (dernière tentative) : {', '.join(failing)}", file=sys.stderr)

        if mailer.is_configured():
            try:
                if logger.has_errors():
                    subject = f"[rpos-supplier-order-extractor] ÉCHEC — {len(logger.failed_shops)} magasin(s) en échec ({mode})"
                else:
                    subject = f"[rpos-supplier-order-extractor] OK — {len(logger.ok_shops)} magasin(s) synchronisé(s) ({mode})"
                mailer.send_alert(subject, logger.render_email_body())
                print("Email envoyé.")
            except Exception as mail_err:
                print(f"⚠ Échec de l'envoi de l'email : {mail_err}", file=sys.stderr)


if __name__ == "__main__":
    main()
