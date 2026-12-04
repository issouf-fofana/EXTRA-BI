#!/usr/bin/env python3
"""Point d'entrée pour les réceptions de commande fournisseur RPOS (/api/delivery/ +
/api/delivery_line/) — même surface CLI que run.py/run_stock.py :
  python src/run_delivery.py sync                  — incrémental (à relancer périodiquement, ex: cron)
  python src/run_delivery.py sync --date JJ-MM-AAAA — force UNE journée calendaire précise
  python src/run_delivery.py sync --from JJ-MM-AAAA --to JJ-MM-AAAA — force une période exacte
  python src/run_delivery.py backfill [jours]       — historique (défaut 90 jours)
  --shops 035,110,220                                — limite le traitement à ces magasins précis

Utilise les mêmes shops.json/.env que run.py/run_stock.py (RPOS_USER/RPOS_PASSWORD, OUTPUT_DIR,
EXPORT_DEST_DIR, etc.) mais un fichier d'état de synchro SÉPARÉ (data/sync_state_delivery.json)
— la progression de la synchro des ventes, du stock et des réceptions pour un même magasin sont
trois flux indépendants, qui ne doivent jamais s'écraser mutuellement.

Deux entités liées (décision explicite de l'utilisateur le 2026-11-23, deux tables SQL séparées
reliées comme en SQL classique) : /api/delivery/ (en-tête de réception) et /api/delivery_line/
(chaque article reçu). chunked_sync.py ne gère qu'UN SEUL fichier CSV final par appel — plutôt
que d'appeler sync_or_backfill() deux fois (ce qui dupliquerait/corromprait le suivi d'état de
synchro, basé sur shop_reference seul), UNE SEULE passe de _fetch_and_write fait les deux appels
API pour la même fenêtre de temps, écrit les deux CSV (fichiers de tranche séparés, mêmes
conventions de nommage que chunked_sync.chunk_file_name) et insère dans les deux tables — une
seule réconciliation/retry couvrant les deux (si l'un échoue, toute la tranche est retentée).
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
os.environ.setdefault("SYNC_STATE_FILE", os.path.join(BASE_DIR, "data", "sync_state_delivery.json"))

from rpos_client import fetch_all_deliveries, fetch_all_delivery_lines, RposError
from delivery_csv_writer import write_delivery_rows, write_delivery_line_rows
from shops import load_shops as _load_shops, ensure_shop_id
import chunked_sync
import sync_state
import export_dest
import progress_bar
from run_logger import RunLogger
import mailer
import delivery_db_writer
import shop_lock

# DELIVERY_OUTPUT_DIR a priorité : dossier dédié aux réceptions, séparé des ventes/stock. Si
# absente, retombe sur OUTPUT_DIR (comportement historique, les types de CSV cohabitent).
OUTPUT_DIR = os.environ.get("DELIVERY_OUTPUT_DIR") or os.environ.get("OUTPUT_DIR", os.path.join(BASE_DIR, "data", "output"))
OVERLAP_MINUTES = 30  # même marge de sécurité que run.py/run_stock.py

# Même marge que run.py/run_stock.py (voir ces fichiers pour le détail) : évite d'interroger
# RPOS jusqu'à l'instant présent exact, où le count annoncé peut encore changer entre deux
# tentatives sur un magasin actif. Rattrapé sans perte au passage suivant grâce à OVERLAP_MINUTES.
NOW_SAFETY_MARGIN_MINUTES = 2

MAX_SHOP_ATTEMPTS = chunked_sync.MAX_SHOP_ATTEMPTS
CHUNK_DAYS = 1  # même principe que run.py/run_stock.py : découpage pour robustesse/reprise sur gros volume

# Mêmes paramètres que run.py/run_stock.py (décision explicite de l'utilisateur le 2026-11-22,
# étendue aux réceptions) : plusieurs magasins en parallèle, verrou anti-chevauchement distinct
# ("delivery", jamais mélangé avec "sales"/"stock" sur le même magasin).
DELIVERY_SYNC_WORKERS = 10


def load_shops() -> list:
    return _load_shops(BASE_DIR)


def _delivery_file_name(shop: dict, date_end: datetime) -> str:
    stamp = date_end.strftime("%Y-%m-%dT%H-%M-%S")
    return os.path.join(OUTPUT_DIR, f"{shop['shop_reference']}_receptions-commande_{stamp}.csv")


def _delivery_line_file_name(shop: dict, date_end: datetime) -> str:
    stamp = date_end.strftime("%Y-%m-%dT%H-%M-%S")
    return os.path.join(OUTPUT_DIR, f"{shop['shop_reference']}_receptions-lignes_{stamp}.csv")


def _line_run_key(shop_reference: str, label: str, date_start: datetime, date_end: datetime) -> str:
    """Même formule que le run_key interne de chunked_sync.sync_or_backfill (shop_reference,
    label, bornes de période) mais sur un shop_reference distinct (suffixe __lines) — pour que
    les fichiers de tranche des lignes d'article ne collisionnent jamais avec ceux de l'en-tête
    de réception, gérés eux par chunked_sync.py. Ne touche jamais sync_state (pas de progression
    de reprise séparée pour les lignes : elles sont retentées avec l'en-tête dans la même
    tranche, cf. module docstring)."""
    return f"{shop_reference}__lines:{label}:{date_start.isoformat()}:{date_end.isoformat()}"


def _fetch_and_write(shop: dict, date_start: datetime, date_end: datetime, final_path: str,
                      chunk_index: int = None, label: str = "synchro",
                      period_start: datetime = None, period_end: datetime = None,
                      counters: dict = None) -> dict:
    """Récupère les réceptions (en-têtes) ET leurs lignes d'article pour la même fenêtre,
    écrit deux fichiers de tranche CSV séparés, insère dans les deux tables SQL si configuré.
    `final_path` (imposé par chunked_sync.run_chunk_with_retry) est le fichier de tranche de
    l'en-tête ; le fichier de tranche des lignes est dérivé indépendamment (cf. _line_run_key,
    recalculé ici à partir des mêmes shop/label/date_start/date_end — jamais d'état partagé
    entre threads, important puisque plusieurs magasins sont traités en parallèle) et fusionné
    manuellement par _sync_or_backfill une fois toute la période réussie — jamais par
    chunked_sync.py lui-même, qui ne connaît que le fichier d'en-tête.

    Réconciliation UNIQUE pour les deux appels : si l'un des deux échoue (réconciliation RPOS
    ou erreur réseau), toute la tranche est retentée depuis le début (même garantie que
    run.py/run_stock.py) — jamais un CSV d'en-tête promu sans ses lignes, ou l'inverse."""
    partial_path = final_path + ".part"
    if os.path.exists(partial_path):
        os.remove(partial_path)

    # chunk_index est None pour un backfill_shop sans découpage visible côté appelant, mais
    # chunked_sync.build_chunks() découpe TOUJOURS en tranches (CHUNK_DAYS) avant d'appeler
    # run_chunk_with_retry avec un chunk_index explicite (0, 1, 2, ...) — donc chunk_index vaut
    # ici 0 au minimum dès qu'on est appelé depuis sync_or_backfill, jamais None en pratique
    # pour ce module (contrairement à un appel direct hors chunked_sync, qui n'existe pas ici).
    effective_chunk_index = chunk_index if chunk_index is not None else 0
    # IMPORTANT : line_run_key doit être calculé à partir des bornes de la PÉRIODE GLOBALE
    # (period_start/period_end, liées via functools.partial par _sync_or_backfill), jamais des
    # bornes de CETTE tranche (date_start/date_end ci-dessus, différentes à chaque tranche) —
    # sinon chaque tranche produirait un run_key différent et _sync_or_backfill ne retrouverait
    # jamais tous les fichiers de tranche "lignes" au moment de la fusion finale.
    line_run_key = _line_run_key(shop["shop_reference"], label, period_start, period_end)
    line_partial_path = _line_chunk_path(shop, line_run_key, effective_chunk_index)

    prefix = f"[{shop['shop_reference']}] tranche {chunk_index} " if chunk_index is not None else f"[{shop['shop_reference']}] "

    # --- 1. En-têtes de réception (/api/delivery/) ---
    running_total = 0
    all_delivery_rows = []

    def on_delivery_page(rows, reported_count):
        nonlocal running_total
        write_delivery_rows(partial_path, rows, shop_reference=shop["shop_reference"], append=True)
        all_delivery_rows.extend(rows)
        running_total += len(rows)
        progress_bar.render(running_total, reported_count, prefix + "(réceptions) ")

    try:
        delivery_result = fetch_all_deliveries(shop, date_start, date_end, on_delivery_page)
    finally:
        progress_bar.finish()

    # --- 2. Lignes d'article reçues (/api/delivery_line/), fichier de tranche séparé ---
    if os.path.exists(line_partial_path):
        os.remove(line_partial_path)

    running_total_lines = 0
    all_delivery_line_rows = []

    def on_line_page(rows, reported_count):
        nonlocal running_total_lines
        write_delivery_line_rows(line_partial_path, rows, append=True)
        all_delivery_line_rows.extend(rows)
        running_total_lines += len(rows)
        progress_bar.render(running_total_lines, reported_count, prefix + "(lignes) ")

    try:
        line_result = fetch_all_delivery_lines(shop, date_start, date_end, on_line_page)
    finally:
        progress_bar.finish()

    # --- Réconciliation (unique, couvre les deux appels) ---
    covers_now = (datetime.now(timezone.utc) - date_end) <= timedelta(minutes=NOW_SAFETY_MARGIN_MINUTES + 1)

    def _reconciliation_ok(reported, total):
        return reported is None or total == reported or (covers_now and total >= reported)

    delivery_reported = delivery_result.get("reported_count")
    delivery_total = delivery_result["total"]
    line_reported = line_result.get("reported_count")
    line_total = line_result["total"]

    if not _reconciliation_ok(delivery_reported, delivery_total):
        os.remove(partial_path)
        if os.path.exists(line_partial_path):
            os.remove(line_partial_path)
        raise RposError(
            f"Réconciliation échouée (réceptions) : RPOS annonçait {delivery_reported} ligne(s), {delivery_total} reçue(s) et écrite(s)."
        )
    if not _reconciliation_ok(line_reported, line_total):
        os.remove(partial_path)
        if os.path.exists(line_partial_path):
            os.remove(line_partial_path)
        raise RposError(
            f"Réconciliation échouée (lignes de réception) : RPOS annonçait {line_reported} ligne(s), {line_total} reçue(s) et écrite(s)."
        )

    # --- Insertion en base AVANT la promotion des CSV en fichiers finaux ---
    if delivery_db_writer.is_configured():
        db_inserted = delivery_db_writer.insert_delivery_rows(shop["shop_reference"], all_delivery_rows)
        db_skipped = len(all_delivery_rows) - db_inserted
        prefix_log = f"[{shop['shop_reference']}] tranche {chunk_index}" if chunk_index is not None else f"[{shop['shop_reference']}]"
        print(f"{prefix_log} {db_inserted} réception(s) insérée(s) en base ({db_skipped} doublon(s) ignoré(s))")

        line_inserted = delivery_db_writer.insert_delivery_line_rows(shop["shop_reference"], all_delivery_line_rows)
        line_skipped = len(all_delivery_line_rows) - line_inserted
        print(f"{prefix_log} {line_inserted} ligne(s) de réception insérée(s) en base ({line_skipped} doublon(s) ignoré(s))")

        # Accumulé au niveau du magasin (plusieurs tranches possibles) — lu ensuite par
        # _process_shop pour le récap final (demande du 2026-11-30 : nombre inséré en base par
        # magasin, en plus du nombre récupéré depuis RPOS).
        if counters is not None:
            counters["db_delivery_inserted"] = counters.get("db_delivery_inserted", 0) + db_inserted
            counters["db_line_inserted"] = counters.get("db_line_inserted", 0) + line_inserted

    # --- Promotion atomique des deux fichiers de tranche ---
    if delivery_total > 0:
        os.replace(partial_path, final_path)
    elif os.path.exists(partial_path):
        os.remove(partial_path)

    # line_final_path n'existe pas ici — les fichiers de tranche "lignes" restent accumulés sous
    # leur nom temporaire jusqu'à la fusion finale faite par _sync_or_backfill (cf. plus bas),
    # exactement comme chunked_sync.merge_chunk_files le fait pour l'en-tête, mais piloté par ce
    # module puisque chunked_sync.py ne connaît qu'un seul fichier par tranche.
    if line_total == 0 and os.path.exists(line_partial_path):
        os.remove(line_partial_path)

    return delivery_result


def _line_chunk_path(shop: dict, run_key: str, chunk_index: int) -> str:
    return chunked_sync.chunk_file_name(OUTPUT_DIR, f"{shop['shop_reference']}__lines", run_key, chunk_index)


def _sync_or_backfill(shop: dict, date_start: datetime, date_end: datetime, label: str, advance_state: bool = True) -> dict:
    """Retourne un dict récap pour CE magasin (demande du 2026-11-30 : récap final par magasin
    avec période interrogée, nombre récupéré, nombre inséré/mis à jour en base) — pas seulement
    un int comme avant, pour transporter ces infos jusqu'à _process_shop sans état partagé entre
    threads (counters est un dict local à CET appel, jamais réutilisé par un autre magasin)."""
    line_run_key = _line_run_key(shop["shop_reference"], label, date_start, date_end)
    chunks = chunked_sync.build_chunks(date_start, date_end, CHUNK_DAYS)
    counters = {}

    # functools.partial lie label/period_start/period_end/counters à cet appel précis plutôt
    # qu'un état partagé sur _fetch_and_write — important car plusieurs magasins sont traités en
    # parallèle (ThreadPoolExecutor) : un attribut de fonction partagé entre threads aurait été
    # écrasé par le magasin suivant avant la fin du précédent. period_start/period_end (bornes de
    # la période GLOBALE, pas de la tranche courante) sont nécessaires pour que line_run_key soit
    # identique à travers toutes les tranches de cette période (cf. _fetch_and_write).
    fetch_fn = functools.partial(
        _fetch_and_write, label=label, period_start=date_start, period_end=date_end, counters=counters
    )

    total = chunked_sync.sync_or_backfill(
        shop, date_start, date_end, label, OUTPUT_DIR, fetch_fn, _delivery_file_name,
        CHUNK_DAYS, advance_state=advance_state,
    )

    # Fusionne les fichiers de tranche "lignes" en un seul fichier final, miroir de ce que
    # chunked_sync.merge_chunk_files vient de faire pour l'en-tête — jamais avant que la période
    # entière (toutes les tranches) ait réussi, donc appelé seulement après que
    # sync_or_backfill ci-dessus soit revenu SANS lever.
    line_chunk_paths = [_line_chunk_path(shop, line_run_key, i) for i in range(len(chunks))]
    line_final_path = _delivery_line_file_name(shop, date_end)
    line_total = chunked_sync.merge_chunk_files(line_chunk_paths, line_final_path)

    return {
        "total": total,
        "line_total": line_total,
        "period_start": date_start,
        "period_end": date_end,
        "db_delivery_inserted": counters.get("db_delivery_inserted"),
        "db_line_inserted": counters.get("db_line_inserted"),
    }


def sync_shop(shop: dict, forced_date: date = None, forced_range: tuple = None) -> dict:
    """Même logique que run.py/run_stock.py::sync_shop — voir ces fichiers pour le détail des
    règles de reprise (overlap, premier lancement = hier complet + aujourd'hui, --date/--from/
    --to n'avancent jamais last_synced_until)."""
    now = datetime.now(timezone.utc)
    safe_now = now - timedelta(minutes=NOW_SAFETY_MARGIN_MINUTES)

    if forced_date is not None:
        date_start, date_end = chunked_sync.day_bounds(forced_date)
        print(f"[{shop['shop_reference']}] synchro réceptions (jour forcé {forced_date.isoformat()}) {date_start.isoformat()} -> {date_end.isoformat()}")
        return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=False)

    if forced_range is not None:
        date_start, date_end = forced_range
        print(f"[{shop['shop_reference']}] synchro réceptions (période forcée) {date_start.isoformat()} -> {date_end.isoformat()}")
        return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=False)

    # Demande explicite du 2026-12-03 : "quand je fair sync il recupere les donner d'hier 00h a
    # auj 23h59" — TOUJOURS hier (00h00) -> maintenant à chaque lancement, peu importe
    # last_synced_until (qui continue d'avancer, utile pour reconcile.py/diagnostic, mais n'est
    # plus utilisé ici pour calculer la fenêtre). Remplace l'ancienne fenêtre glissante
    # (last_synced_until - OVERLAP_MINUTES), plus étroite après le premier lancement — demande
    # explicite : systématiquement 2 jours calendaires complets à chaque passage, pas juste le
    # delta récent. Plus coûteux en appels RPOS à chaque lancement (accepté explicitement par
    # l'utilisateur), mais sûr grâce à l'upsert déjà en place (MERGE/anti-doublon) : aucun risque
    # de doublon à retélécharger la même fenêtre à chaque passage.
    yesterday_start, _ = chunked_sync.day_bounds((now - timedelta(days=1)).date())
    date_start = yesterday_start
    date_end = safe_now

    print(f"[{shop['shop_reference']}] synchro réceptions {date_start.isoformat()} -> {date_end.isoformat()}")
    return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=True)


def backfill_shop(shop: dict, days: int) -> dict:
    now = datetime.now(timezone.utc)
    date_start = now - timedelta(days=days)
    print(f"[{shop['shop_reference']}] backfill réceptions {days}j : {date_start.isoformat()} -> {now.isoformat()}")
    return _sync_or_backfill(shop, date_start, now, "backfill")


def _process_shop(shop: dict, logger: RunLogger, mode: str, forced_date: date = None,
                   forced_range: tuple = None, days: int = None) -> None:
    """Même pattern que run.py/run_stock.py::_process_shop — verrou prefix="delivery", distinct
    de "sales"/"stock" sur le même magasin (trois flux indépendants)."""
    shop_reference = shop["shop_reference"]
    if not shop_lock.acquire(shop_reference, prefix="delivery"):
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
        db_inserted = result["db_delivery_inserted"]
        logger.record_shop_ok(
            shop_reference, result["total"],
            period_start=result["period_start"], period_end=result["period_end"],
            shop_started_at=shop_started_at, shop_ended_at=shop_ended_at,
            db_inserted=db_inserted, detail=detail,
        )
    except Exception as err:
        # Message trompeur avant correction : "après MAX_SHOP_ATTEMPTS tentative(s)" laissait
        # croire que CETTE erreur venait du retry par tranche RPOS (chunked_sync.py, 3 essais),
        # alors que la même exception générique remonte ici depuis n'importe quel échec, y
        # compris celui de sync_state._write_state() (10 tentatives, cause distincte).
        msg = f"ÉCHEC définitif : {err}"
        print(f"[{shop_reference}] {msg}", file=sys.stderr)
        logger.record_shop_failed(shop_reference, msg)
    finally:
        shop_lock.release(shop_reference, prefix="delivery")


def main() -> None:
    if len(sys.argv) < 2 or sys.argv[1] not in ("sync", "backfill"):
        print(
            "Usage : python src/run_delivery.py sync [--date JJ-MM-AAAA | --from JJ-MM-AAAA --to JJ-MM-AAAA] [--shops 035,110]"
            " | backfill [jours] [--shops 035,110]",
            file=sys.stderr,
        )
        sys.exit(1)

    mode = sys.argv[1]
    log_mode = f"delivery_{mode}"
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

        if delivery_db_writer.is_configured():
            try:
                delivery_db_writer.check_connection()
                print(
                    f"Base SQL Server configurée : les réceptions seront aussi insérées dans "
                    f"{os.environ.get('DB_NAME')}.{os.environ.get('DB_DELIVERY_TABLE', 'delivery_asten_2026')} "
                    f"et {os.environ.get('DB_NAME')}.{os.environ.get('DB_DELIVERY_LINE_TABLE', 'delivery_line_asten_2026')}"
                )
            except Exception as db_err:
                print(f"⚠ Connexion à la base SQL Server impossible : {db_err}", file=sys.stderr)
                sys.exit(1)
        else:
            print("Aucune base SQL Server configurée (DB_ENABLED vide/false dans .env) — réceptions écrites en CSV uniquement.")

        if mode == "sync":
            try:
                forced_date = chunked_sync.parse_forced_date(sys.argv)
                forced_range = chunked_sync.parse_forced_range(sys.argv)
                if forced_date is not None and forced_range is not None:
                    raise ValueError("--date et --from/--to sont exclusifs : utilisez l'un ou l'autre, pas les deux.")
            except ValueError as err:
                print(str(err), file=sys.stderr)
                sys.exit(1)
            with ThreadPoolExecutor(max_workers=DELIVERY_SYNC_WORKERS) as executor:
                futures = [
                    executor.submit(_process_shop, shop, logger, "sync", forced_date=forced_date, forced_range=forced_range)
                    for shop in shops
                ]
                for future in as_completed(futures):
                    future.result()
        elif mode == "backfill":
            positional = chunked_sync.positional_args(sys.argv)
            days = int(positional[0]) if positional else 90
            with ThreadPoolExecutor(max_workers=DELIVERY_SYNC_WORKERS) as executor:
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
                    subject = f"[rpos-delivery-extractor] ÉCHEC — {len(logger.failed_shops)} magasin(s) en échec ({mode})"
                else:
                    subject = f"[rpos-delivery-extractor] OK — {len(logger.ok_shops)} magasin(s) synchronisé(s) ({mode})"
                mailer.send_alert(subject, logger.render_email_body())
                print("Email envoyé.")
            except Exception as mail_err:
                print(f"⚠ Échec de l'envoi de l'email : {mail_err}", file=sys.stderr)


if __name__ == "__main__":
    main()
