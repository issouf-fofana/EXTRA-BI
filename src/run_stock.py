#!/usr/bin/env python3
"""Point d'entrée pour les mouvements de stock RPOS (/api/stock_move/) — même surface CLI que
run.py (lignes de vente), TOUS les types de mouvement confondus par exécution (le type devient
une colonne du CSV, pas un filtre de requête) :
  python src/run_stock.py sync                  — incrémental (à relancer périodiquement, ex: cron)
  python src/run_stock.py sync --date JJ-MM-AAAA — force UNE journée calendaire précise
  python src/run_stock.py sync --from JJ-MM-AAAA --to JJ-MM-AAAA — force une période exacte
  python src/run_stock.py backfill [jours]       — historique (défaut 90 jours)
  --shops 035,110,220                            — limite le traitement à ces magasins précis

Utilise les mêmes shops.json/.env que run.py (RPOS_USER/RPOS_PASSWORD, OUTPUT_DIR,
EXPORT_DEST_DIR, etc.) mais un fichier d'état de synchro SÉPARÉ (data/sync_state_stock.json) —
la progression de la synchro des ventes et celle des mouvements de stock pour un même magasin
sont deux flux indépendants, qui ne doivent jamais s'écraser mutuellement.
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
# l'import (STATE_FILE = os.environ.get(...) au niveau module). setdefault() pour ne pas écraser
# une valeur déjà explicitement fournie par l'environnement (ex: tests).
os.environ.setdefault("SYNC_STATE_FILE", os.path.join(BASE_DIR, "data", "sync_state_stock.json"))

from rpos_client import fetch_all_stock_moves, RposError
from stock_csv_writer import write_rows
from shops import load_shops as _load_shops, ensure_shop_id
import chunked_sync
import sync_state
import export_dest
import progress_bar
from run_logger import RunLogger
import mailer
import stock_db_writer
import shop_lock

# STOCK_OUTPUT_DIR a priorité : dossier dédié aux mouvements de stock, séparé des ventes
# (OUTPUT_DIR), pour ne pas mélanger les deux types de CSV dans le même dossier. Si absente,
# retombe sur OUTPUT_DIR (comportement historique, les deux types de CSV cohabitent).
OUTPUT_DIR = os.environ.get("STOCK_OUTPUT_DIR") or os.environ.get("OUTPUT_DIR", os.path.join(BASE_DIR, "data", "output"))
OVERLAP_MINUTES = 30  # même marge de sécurité que run.py, pour ne jamais perdre de mouvement à la frontière de fenêtre

# Même marge que run.py (voir ce fichier pour le détail) : évite d'interroger RPOS jusqu'à
# l'instant présent exact, où RPOS peut encore être en train d'indexer les tout derniers
# mouvements sur un magasin à fort volume — la réconciliation échouerait sinon de façon
# instable (le "count" annoncé changeant entre deux tentatives sur la même fenêtre de dates).
# Rattrapé sans perte au passage suivant grâce à OVERLAP_MINUTES.
NOW_SAFETY_MARGIN_MINUTES = 2

MAX_SHOP_ATTEMPTS = chunked_sync.MAX_SHOP_ATTEMPTS
CHUNK_DAYS = 1  # même principe que run.py : découpage pour robustesse/reprise sur gros volume

# Traite plusieurs magasins en parallèle plutôt qu'un par un — chaque magasin peut viser un
# serveur RPOS physiquement différent (pos1-prod, pos4-prod, pos16-prod, ...), donc un seul
# magasin lent ou en panne ne doit pas retarder tous les suivants (décision explicite de
# l'utilisateur le 2026-11-22, même pattern que RECEIPT_FETCH_WORKERS dans run.py).
STOCK_SYNC_WORKERS = 10


def load_shops() -> list:
    return _load_shops(BASE_DIR)


def output_file_name(shop: dict, date_end: datetime) -> str:
    """Nom du fichier CSV FINAL pour une exécution (un seul par magasin, tous types de mouvement
    confondus, même si plusieurs tranches internes ont été nécessaires)."""
    stamp = date_end.strftime("%Y-%m-%dT%H-%M-%S")
    return os.path.join(OUTPUT_DIR, f"{shop['shop_reference']}_mouvements-stock_{stamp}.csv")


def _fetch_and_write(shop: dict, date_start: datetime, date_end: datetime, final_path: str,
                      chunk_index: int = None, counters: dict = None) -> dict:
    """Même garantie atomique que run.py::_fetch_and_write — fichier final uniquement si
    l'écriture complète a réussi, jamais un fichier .part exposé comme résultat."""
    partial_path = final_path + ".part"
    if os.path.exists(partial_path):
        os.remove(partial_path)

    prefix = f"[{shop['shop_reference']}] tranche {chunk_index} " if chunk_index is not None else f"[{shop['shop_reference']}] "
    running_total = 0
    all_rows = []  # accumulé en plus du CSV, pour l'insertion DB groupée par tranche (cf. stock_db_writer)

    def on_page(rows, reported_count):
        nonlocal running_total
        write_rows(partial_path, rows, append=True)
        all_rows.extend(rows)
        running_total += len(rows)
        progress_bar.render(running_total, reported_count, prefix)

    try:
        result = fetch_all_stock_moves(shop, date_start, date_end, on_page)
    finally:
        progress_bar.finish()

    reported = result.get("reported_count")
    total = result["total"]
    # Même tolérance que run.py::_fetch_and_write (cf. ce fichier pour le détail) : sur une
    # période couvrant les dernières minutes, le count RPOS peut légitimement augmenter pendant
    # la pagination (mouvements de stock en temps réel sur un magasin actif) — on tolère alors
    # total >= reported, jamais total < reported (vraie page manquée).
    covers_now = (datetime.now(timezone.utc) - date_end) <= timedelta(minutes=NOW_SAFETY_MARGIN_MINUTES + 1)
    reconciliation_ok = reported is None or total == reported or (covers_now and total >= reported)
    if not reconciliation_ok:
        os.remove(partial_path)
        raise RposError(
            f"Réconciliation échouée : RPOS annonçait {reported} ligne(s), {total} reçue(s) et écrite(s)."
        )

    # Insertion en base AVANT la promotion du CSV en fichier final — même garantie que run.py
    # (échec DB -> .part jamais promu, chunked_sync retente toute la tranche).
    if stock_db_writer.is_configured():
        db_inserted = stock_db_writer.insert_rows(shop["shop_reference"], all_rows)
        db_skipped = len(all_rows) - db_inserted
        prefix_log = f"[{shop['shop_reference']}] tranche {chunk_index}" if chunk_index is not None else f"[{shop['shop_reference']}]"
        print(f"{prefix_log} {db_inserted} ligne(s) insérée(s) en base ({db_skipped} doublon(s) ignoré(s))")

        # Accumulé au niveau du magasin (plusieurs tranches possibles) — lu ensuite par
        # _process_shop pour le récap final (demande du 2026-11-30 : nombre inséré en base par
        # magasin, en plus du nombre récupéré depuis RPOS).
        if counters is not None:
            counters["db_inserted"] = counters.get("db_inserted", 0) + db_inserted

    if total > 0:
        os.replace(partial_path, final_path)
    elif os.path.exists(partial_path):
        os.remove(partial_path)

    return result


def _sync_or_backfill(shop: dict, date_start: datetime, date_end: datetime, label: str, advance_state: bool = True) -> dict:
    """Retourne un dict récap pour CE magasin (demande du 2026-11-30 : récap final par magasin
    avec période interrogée, nombre récupéré, nombre inséré/mis à jour en base) — counters est un
    dict local à CET appel (jamais partagé entre magasins, important car plusieurs magasins sont
    traités en parallèle via ThreadPoolExecutor)."""
    counters = {}
    fetch_fn = functools.partial(_fetch_and_write, counters=counters)
    total = chunked_sync.sync_or_backfill(
        shop, date_start, date_end, label, OUTPUT_DIR, fetch_fn, output_file_name,
        CHUNK_DAYS, advance_state=advance_state,
    )
    return {
        "total": total,
        "period_start": date_start,
        "period_end": date_end,
        "db_inserted": counters.get("db_inserted"),
    }


def sync_shop(shop: dict, forced_date: date = None, forced_range: tuple = None) -> dict:
    """Même logique que run.py::sync_shop — voir ce fichier pour le détail des règles de reprise
    (overlap, premier lancement = hier complet + aujourd'hui, --date/--from/--to n'avancent
    jamais last_synced_until)."""
    now = datetime.now(timezone.utc)
    safe_now = now - timedelta(minutes=NOW_SAFETY_MARGIN_MINUTES)

    if forced_date is not None:
        date_start, date_end = chunked_sync.day_bounds(forced_date)
        print(f"[{shop['shop_reference']}] synchro stock (jour forcé {forced_date.isoformat()}) {date_start.isoformat()} -> {date_end.isoformat()}")
        return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=False)

    if forced_range is not None:
        date_start, date_end = forced_range
        print(f"[{shop['shop_reference']}] synchro stock (période forcée) {date_start.isoformat()} -> {date_end.isoformat()}")
        return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=False)

    # Demande explicite du 2026-12-03 : "quand je fair sync il recupere les donner d'hier 00h a
    # auj 23h59" — TOUJOURS hier (00h00) -> maintenant à chaque lancement, peu importe
    # last_synced_until (continue d'avancer, utile pour reconcile.py/diagnostic, mais plus
    # utilisé ici pour calculer la fenêtre). Remplace l'ancienne fenêtre glissante
    # (last_synced_until - OVERLAP_MINUTES) — sûr grâce à l'anti-doublon déjà en place.
    yesterday_start, _ = chunked_sync.day_bounds((now - timedelta(days=1)).date())
    date_start = yesterday_start
    date_end = safe_now

    print(f"[{shop['shop_reference']}] synchro stock {date_start.isoformat()} -> {date_end.isoformat()}")
    return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=True)


def backfill_shop(shop: dict, days: int) -> dict:
    now = datetime.now(timezone.utc)
    date_start = now - timedelta(days=days)
    print(f"[{shop['shop_reference']}] backfill stock {days}j : {date_start.isoformat()} -> {now.isoformat()}")
    return _sync_or_backfill(shop, date_start, now, "backfill")


def _process_shop(shop: dict, logger: RunLogger, mode: str, forced_date: date = None,
                   forced_range: tuple = None, days: int = None) -> None:
    """Traite UN magasin (sync ou backfill), destiné à être soumis à un ThreadPoolExecutor.
    Acquiert d'abord un verrou par magasin (cf. shop_lock) : si une autre exécution de
    run_stock.py traite déjà ce magasin (cron qui se chevauche — confirmé possible par
    l'utilisateur le 2026-11-22), on l'ignore silencieusement cette fois-ci plutôt que
    d'attendre ou de le retraiter en double — il sera repris normalement au prochain passage.
    Jamais une erreur de CE magasin ne doit remonter jusqu'à l'appelant : chaque future doit
    pouvoir échouer indépendamment des autres soumises au même executor."""
    shop_reference = shop["shop_reference"]
    if not shop_lock.acquire(shop_reference):
        print(f"[{shop_reference}] déjà en cours de traitement par une autre exécution — ignoré")
        return

    shop_started_at = datetime.now(timezone.utc)
    try:
        if mode == "sync":
            result = sync_shop(ensure_shop_id(shop), forced_date=forced_date, forced_range=forced_range)
        else:
            result = backfill_shop(ensure_shop_id(shop), days)
        shop_ended_at = datetime.now(timezone.utc)
        logger.record_shop_ok(
            shop_reference, result["total"],
            period_start=result["period_start"], period_end=result["period_end"],
            shop_started_at=shop_started_at, shop_ended_at=shop_ended_at,
            db_inserted=result["db_inserted"],
        )
    except Exception as err:
        msg = f"ÉCHEC définitif après {MAX_SHOP_ATTEMPTS} tentative(s) : {err}"
        print(f"[{shop_reference}] {msg}", file=sys.stderr)
        logger.record_shop_failed(shop_reference, msg)
    finally:
        shop_lock.release(shop_reference)


def main() -> None:
    if len(sys.argv) < 2 or sys.argv[1] not in ("sync", "backfill"):
        print(
            "Usage : python src/run_stock.py sync [--date JJ-MM-AAAA | --from JJ-MM-AAAA --to JJ-MM-AAAA] [--shops 035,110]"
            " | backfill [jours] [--shops 035,110]",
            file=sys.stderr,
        )
        sys.exit(1)

    mode = sys.argv[1]
    log_mode = f"stock_{mode}"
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

        # Même validation précoce que run.py (voir ce fichier pour le détail) — échoue vite et
        # clairement plutôt qu'au milieu de la première tranche.
        if stock_db_writer.is_configured():
            try:
                stock_db_writer.check_connection()
                print(f"Base SQL Server configurée : les mouvements de stock seront aussi insérés dans {os.environ.get('DB_NAME')}.{os.environ.get('DB_STOCK_TABLE', 'mouvements_stock_asten_2026')}")
            except Exception as db_err:
                print(f"⚠ Connexion à la base SQL Server impossible : {db_err}", file=sys.stderr)
                sys.exit(1)
        else:
            print("Aucune base SQL Server configurée (DB_ENABLED vide/false dans .env) — mouvements de stock écrits en CSV uniquement.")

        if mode == "sync":
            try:
                forced_date = chunked_sync.parse_forced_date(sys.argv)
                forced_range = chunked_sync.parse_forced_range(sys.argv)
                if forced_date is not None and forced_range is not None:
                    raise ValueError("--date et --from/--to sont exclusifs : utilisez l'un ou l'autre, pas les deux.")
            except ValueError as err:
                print(str(err), file=sys.stderr)
                sys.exit(1)
            with ThreadPoolExecutor(max_workers=STOCK_SYNC_WORKERS) as executor:
                futures = [
                    executor.submit(_process_shop, shop, logger, "sync", forced_date=forced_date, forced_range=forced_range)
                    for shop in shops
                ]
                for future in as_completed(futures):
                    future.result()  # propage une éventuelle exception inattendue (bug, pas un échec RPOS normal déjà géré dans _process_shop)
        elif mode == "backfill":
            positional = chunked_sync.positional_args(sys.argv)
            days = int(positional[0]) if positional else 90
            with ThreadPoolExecutor(max_workers=STOCK_SYNC_WORKERS) as executor:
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
                    subject = f"[rpos-stock-extractor] ÉCHEC — {len(logger.failed_shops)} magasin(s) en échec ({mode})"
                else:
                    subject = f"[rpos-stock-extractor] OK — {len(logger.ok_shops)} magasin(s) synchronisé(s) ({mode})"
                mailer.send_alert(subject, logger.render_email_body())
                print("Email envoyé.")
            except Exception as mail_err:
                print(f"⚠ Échec de l'envoi de l'email : {mail_err}", file=sys.stderr)


if __name__ == "__main__":
    main()
