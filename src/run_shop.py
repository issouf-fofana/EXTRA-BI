#!/usr/bin/env python3
"""Point d'entrée pour le référentiel magasins RPOS (/api/shop/ — infos complètes : adresse,
société, SIRET, fournisseur préféré, etc., PAS le stock/prix d'articles, cf. run_product.py pour
ça) — même surface CLI que run.py/run_stock.py/run_delivery.py/run_product.py :
  python src/run_shop.py sync                  — incrémental (à relancer périodiquement, ex: cron)
  python src/run_shop.py sync --date JJ-MM-AAAA — force UNE journée calendaire précise
  python src/run_shop.py sync --from JJ-MM-AAAA --to JJ-MM-AAAA — force une période exacte
  python src/run_shop.py backfill [jours]       — historique (défaut 90 jours)
  --shops 035,110,220                           — limite le traitement à ces magasins précis

Utilise les mêmes shops.json/.env que les autres flux (RPOS_USER/RPOS_PASSWORD, OUTPUT_DIR,
EXPORT_DEST_DIR, etc.) mais un fichier d'état de synchro SÉPARÉ (data/sync_state_shop.json) — la
progression de la synchro des ventes/stock/réceptions/articles/magasins pour un même magasin
sont cinq flux indépendants, qui ne doivent jamais s'écraser mutuellement.

Même logique que run_product.py (référentiel qui change en continu, pas un événement figé) :
filtre sur updated_at_0/updated_at_1, upsert sur [id magasin] (une fiche par magasin, jamais de
clé composite ici — contrairement à product, un magasin n'existe que dans SA propre fiche, pas
dans plusieurs).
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
os.environ.setdefault("SYNC_STATE_FILE", os.path.join(BASE_DIR, "data", "sync_state_shop.json"))

from rpos_client import fetch_all_shop_details, RposError
from shop_csv_writer import write_shop_rows
from shops import load_shops as _load_shops, ensure_shop_id
import chunked_sync
import sync_state
import export_dest
import progress_bar
from run_logger import RunLogger
import mailer
import shop_db_writer
import shop_lock

# SHOP_OUTPUT_DIR a priorité : dossier dédié au référentiel magasins, séparé des autres flux. Si
# absente, retombe sur OUTPUT_DIR (comportement historique, les types de CSV cohabitent).
OUTPUT_DIR = os.environ.get("SHOP_OUTPUT_DIR") or os.environ.get("OUTPUT_DIR", os.path.join(BASE_DIR, "data", "output"))
OVERLAP_MINUTES = 30  # même marge de sécurité que les autres flux

NOW_SAFETY_MARGIN_MINUTES = 2

MAX_SHOP_ATTEMPTS = chunked_sync.MAX_SHOP_ATTEMPTS
CHUNK_DAYS = 1

# Même paramètre que les autres flux — plusieurs magasins en parallèle, verrou
# anti-chevauchement distinct ("shop", jamais mélangé avec "sales"/"stock"/"delivery"/"product"
# sur le même magasin).
SHOP_SYNC_WORKERS = 10


def load_shops() -> list:
    return _load_shops(BASE_DIR)


def output_file_name(shop: dict, date_end: datetime) -> str:
    """Nom du fichier CSV FINAL pour une exécution (un seul par magasin, même si plusieurs
    tranches internes ont été nécessaires)."""
    stamp = date_end.strftime("%Y-%m-%dT%H-%M-%S")
    return os.path.join(OUTPUT_DIR, f"{shop['shop_reference']}_fiche-magasin_{stamp}.csv")


def _fetch_and_write(shop: dict, date_start: datetime, date_end: datetime, final_path: str,
                      chunk_index: int = None, counters: dict = None) -> dict:
    """Même garantie atomique que les autres flux — fichier final uniquement si l'écriture
    complète a réussi, jamais un fichier .part exposé comme résultat."""
    partial_path = final_path + ".part"
    if os.path.exists(partial_path):
        os.remove(partial_path)

    prefix = f"[{shop['shop_reference']}] tranche {chunk_index} " if chunk_index is not None else f"[{shop['shop_reference']}] "
    running_total = 0
    all_rows = []  # accumulé en plus du CSV, pour l'insertion DB groupée par tranche (cf. shop_db_writer)

    def on_page(rows, reported_count):
        nonlocal running_total
        write_shop_rows(partial_path, rows, shop_reference=shop["shop_reference"], append=True)
        all_rows.extend(rows)
        running_total += len(rows)
        progress_bar.render(running_total, reported_count, prefix)

    try:
        result = fetch_all_shop_details(shop, date_start, date_end, on_page)
    finally:
        progress_bar.finish()

    reported = result.get("reported_count")
    total = result["total"]
    covers_now = (datetime.now(timezone.utc) - date_end) <= timedelta(minutes=NOW_SAFETY_MARGIN_MINUTES + 1)
    reconciliation_ok = reported is None or total == reported or (covers_now and total >= reported)
    if not reconciliation_ok:
        os.remove(partial_path)
        raise RposError(
            f"Réconciliation échouée : RPOS annonçait {reported} fiche(s), {total} reçue(s) et écrite(s)."
        )

    if shop_db_writer.is_configured():
        db_inserted = shop_db_writer.insert_shop_rows(shop["shop_reference"], all_rows)
        db_skipped = len(all_rows) - db_inserted
        prefix_log = f"[{shop['shop_reference']}] tranche {chunk_index}" if chunk_index is not None else f"[{shop['shop_reference']}]"
        print(f"{prefix_log} {db_inserted} fiche(s) magasin inséré(s)/mis à jour en base ({db_skipped} doublon(s) ignoré(s))")

        if counters is not None:
            counters["db_inserted"] = counters.get("db_inserted", 0) + db_inserted

    if total > 0:
        os.replace(partial_path, final_path)
    elif os.path.exists(partial_path):
        os.remove(partial_path)

    return result


def _sync_or_backfill(shop: dict, date_start: datetime, date_end: datetime, label: str, advance_state: bool = True) -> dict:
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
    """Même logique que les autres flux::sync_shop — voir ces fichiers pour le détail des règles
    de reprise (overlap, premier lancement = hier complet + aujourd'hui, --date/--from/--to
    n'avancent jamais last_synced_until)."""
    now = datetime.now(timezone.utc)
    safe_now = now - timedelta(minutes=NOW_SAFETY_MARGIN_MINUTES)

    if forced_date is not None:
        date_start, date_end = chunked_sync.day_bounds(forced_date)
        print(f"[{shop['shop_reference']}] synchro fiche magasin (jour forcé {forced_date.isoformat()}) {date_start.isoformat()} -> {date_end.isoformat()}")
        return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=False)

    if forced_range is not None:
        date_start, date_end = forced_range
        print(f"[{shop['shop_reference']}] synchro fiche magasin (période forcée) {date_start.isoformat()} -> {date_end.isoformat()}")
        return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=False)

    yesterday_start, _ = chunked_sync.day_bounds((now - timedelta(days=1)).date())
    date_start = yesterday_start
    date_end = safe_now

    print(f"[{shop['shop_reference']}] synchro fiche magasin {date_start.isoformat()} -> {date_end.isoformat()}")
    return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=True)


def backfill_shop(shop: dict, days: int) -> dict:
    now = datetime.now(timezone.utc)
    date_start = now - timedelta(days=days)
    print(f"[{shop['shop_reference']}] backfill fiche magasin {days}j : {date_start.isoformat()} -> {now.isoformat()}")
    return _sync_or_backfill(shop, date_start, now, "backfill")


def _process_shop(shop: dict, logger: RunLogger, mode: str, forced_date: date = None,
                   forced_range: tuple = None, days: int = None) -> None:
    """Même pattern que les autres flux::_process_shop — verrou prefix="shop", distinct de
    "sales"/"stock"/"delivery"/"product" sur le même magasin (cinq flux indépendants)."""
    shop_reference = shop["shop_reference"]
    if not shop_lock.acquire(shop_reference, prefix="shop"):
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
        msg = f"ÉCHEC définitif : {err}"
        print(f"[{shop_reference}] {msg}", file=sys.stderr)
        logger.record_shop_failed(shop_reference, msg)
    finally:
        shop_lock.release(shop_reference, prefix="shop")


def main() -> None:
    if len(sys.argv) < 2 or sys.argv[1] not in ("sync", "backfill"):
        print(
            "Usage : python src/run_shop.py sync [--date JJ-MM-AAAA | --from JJ-MM-AAAA --to JJ-MM-AAAA] [--shops 035,110]"
            " | backfill [jours] [--shops 035,110]",
            file=sys.stderr,
        )
        sys.exit(1)

    mode = sys.argv[1]
    log_mode = f"shop_{mode}"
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

        if shop_db_writer.is_configured():
            try:
                shop_db_writer.check_connection()
                print(f"Base SQL Server configurée : les fiches magasin seront aussi insérées dans {os.environ.get('DB_NAME')}.{os.environ.get('DB_SHOP_TABLE', 'shop_asten_2026')}")
            except Exception as db_err:
                print(f"⚠ Connexion à la base SQL Server impossible : {db_err}", file=sys.stderr)
                sys.exit(1)
        else:
            print("Aucune base SQL Server configurée (DB_ENABLED vide/false dans .env) — fiches magasin écrites en CSV uniquement.")

        if mode == "sync":
            try:
                forced_date = chunked_sync.parse_forced_date(sys.argv)
                forced_range = chunked_sync.parse_forced_range(sys.argv)
                if forced_date is not None and forced_range is not None:
                    raise ValueError("--date et --from/--to sont exclusifs : utilisez l'un ou l'autre, pas les deux.")
            except ValueError as err:
                print(str(err), file=sys.stderr)
                sys.exit(1)
            with ThreadPoolExecutor(max_workers=SHOP_SYNC_WORKERS) as executor:
                futures = [
                    executor.submit(_process_shop, shop, logger, "sync", forced_date=forced_date, forced_range=forced_range)
                    for shop in shops
                ]
                for future in as_completed(futures):
                    future.result()
        elif mode == "backfill":
            positional = chunked_sync.positional_args(sys.argv)
            days = int(positional[0]) if positional else 90
            with ThreadPoolExecutor(max_workers=SHOP_SYNC_WORKERS) as executor:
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
                    subject = f"[rpos-shop-extractor] ÉCHEC — {len(logger.failed_shops)} magasin(s) en échec ({mode})"
                else:
                    subject = f"[rpos-shop-extractor] OK — {len(logger.ok_shops)} magasin(s) synchronisé(s) ({mode})"
                mailer.send_alert(subject, logger.render_email_body())
                print("Email envoyé.")
            except Exception as mail_err:
                print(f"⚠ Échec de l'envoi de l'email : {mail_err}", file=sys.stderr)


if __name__ == "__main__":
    main()
