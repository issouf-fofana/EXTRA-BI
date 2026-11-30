#!/usr/bin/env python3
"""Point d'entrée :
  python src/run.py sync                  — incrémental (à relancer périodiquement, ex: cron) :
                                             repart de la dernière synchro réussie si elle existe,
                                             sinon récupère la journée calendaire d'hier complète
                                             (00:00:00 à 23:59:59), jamais une fenêtre glissante.
  python src/run.py sync --date JJ-MM-AAAA — force la récupération d'UNE journée calendaire
                                             précise et complète (00:00:00 à 23:59:59), quel que
                                             soit l'historique déjà connu — utile pour rejouer un
                                             jour précis sans toucher à l'état de synchro normal.
  python src/run.py backfill [jours]       — historique (défaut 90 jours) : N derniers jours
                                             jusqu'à l'instant du lancement.
  --shops 035,110,220                      — (sur sync ET backfill) limite le traitement à ces
                                             magasins précis (par shop_reference, séparés par des
                                             virgules), au lieu des 51 magasins de shops.json —
                                             utile pour tester un magasin précis ou rejouer
                                             seulement quelques magasins après un incident.

Lit la liste des magasins dans shops.json (voir shops.example.json — juste pos_id/base_url/
shop_reference, pas d'identifiants) et les identifiants RPOS dans .env (RPOS_USER/RPOS_PASSWORD,
un seul couple valide sur tous les serveurs, même principe que REASSORT_AUTO : backend/.env.example).
Récupère les ventes RPOS et écrit un fichier CSV par magasin dans OUTPUT_DIR (défaut:
./data/output), au format déjà attendu par REASSORT_AUTO (salesFileService.js) pour un import
direct, sans aucune modification du projet REASSORT_AUTO lui-même.
"""
import functools
import os
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone

from dotenv import load_dotenv

sys.path.insert(0, os.path.dirname(__file__))

from rpos_client import fetch_all_product_lines, fetch_receipt_info, RposError
from csv_writer import write_rows
from shops import load_shops as _load_shops, ensure_shop_id
import chunked_sync
import sync_state
import export_dest
import progress_bar
from run_logger import RunLogger
import mailer
import db_writer
import shop_lock

BASE_DIR = os.path.join(os.path.dirname(__file__), "..")
load_dotenv(os.path.join(BASE_DIR, ".env"))
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", os.path.join(BASE_DIR, "data", "output"))
OVERLAP_MINUTES = 30  # même marge de sécurité que REASSORT_AUTO, pour ne jamais perdre de ventes à la frontière de fenêtre

# Marge de sécurité retirée à "maintenant" pour la borne de fin de la synchro incrémentale (pas
# pour --date/--from/--to/backfill, qui portent sur des périodes déjà passées et stables). Sans
# ça, date_end=now() pointe sur un instant où RPOS peut encore être en train d'indexer les toutes
# dernières ventes : observé en conditions réelles le 2026-11-19 sur un magasin à fort volume, le
# "count" annoncé par RPOS augmentait entre deux appels identiques sur la même fenêtre de dates
# (6915 -> 6924 -> 6936 -> 6951), faisant échouer la réconciliation 3 fois de suite sans jamais
# converger. Les ventes des quelques dernières minutes sont rattrapées au passage suivant grâce à
# OVERLAP_MINUTES, donc cette marge ne perd jamais de données, elle évite juste d'interroger RPOS
# sur une fenêtre encore "chaude".
NOW_SAFETY_MARGIN_MINUTES = 2

MAX_SHOP_ATTEMPTS = chunked_sync.MAX_SHOP_ATTEMPTS

# Nombre d'appels /api/receipt/ simultanés (un par ticket unique, cf. _fetch_and_write) — sans
# parallélisme, un magasin à volume moyen peut prendre plusieurs minutes PAR PAGE rien que pour
# ces appels (rencontré en conditions réelles le 2026-11-20, magasin 414 : 7 minutes sans
# progression visible). RPOS n'a pas documenté de limite de connexions simultanées par compte —
# valeur prudente plutôt qu'agressive, à ajuster si RPOS se montre instable avec ce niveau de
# charge concurrente.
RECEIPT_FETCH_WORKERS = 8

# Taille d'une tranche temporelle (en jours). La période totale à récupérer (24h en synchro, ou
# plusieurs mois en backfill) est découpée en tranches de cette taille, chacune traitée et
# validée indépendamment — si une tranche échoue après MAX_SHOP_ATTEMPTS tentatives, les tranches
# déjà réussies avant elle restent acquises (fichiers déjà écrits) et la reprise, au prochain
# lancement, repart de la tranche en échec, PAS de la toute première. Évite de retélécharger des
# centaines de milliers de lignes déjà obtenues à cause d'une erreur survenue tard dans une très
# grosse période (cf. demande explicite du 2026-11-17 : "si mon api me donne 500k ligne pour un
# mag comment il gere ?" — avant ce découpage, toute la période était retéléchargée à chaque
# tentative, ce qui pouvait ne jamais réussir sur un gros volume).
CHUNK_DAYS = 1

# Traite plusieurs magasins en parallèle plutôt qu'un par un — chaque magasin peut viser un
# serveur RPOS physiquement différent (pos1-prod, pos4-prod, pos16-prod, ...), donc un seul
# magasin lent ou en panne ne doit pas retarder tous les suivants (même décision/paramètre que
# run_stock.py, confirmée explicitement par l'utilisateur le 2026-11-22).
SHOP_SYNC_WORKERS = 10


def load_shops() -> list:
    return _load_shops(BASE_DIR)


def output_file_name(shop: dict, date_end: datetime) -> str:
    """Nom du fichier CSV FINAL pour une exécution (un seul par magasin, même si plusieurs
    tranches internes ont été nécessaires pour l'obtenir — demande explicite du 2026-11-17 :
    "a la fin je dois avoir un seul fichier pour chaque mag pas plusieur"). `date_end` est la
    fin de la période GLOBALE demandée (pas la fin d'une tranche individuelle)."""
    stamp = date_end.strftime("%Y-%m-%dT%H-%M-%S")
    return os.path.join(OUTPUT_DIR, f"{shop['shop_reference']}_statvente-lignes_articles_{stamp}.csv")


def _fetch_and_write(shop: dict, date_start: datetime, date_end: datetime, final_path: str,
                      chunk_index: int = None, counters: dict = None) -> dict:
    """Récupère les ventes et les écrit, sans jamais laisser de fichier PARTIEL au nom final —
    écrit dans un .part puis renomme seulement en cas de succès complet (rename atomique sur un
    même système de fichiers). Un échec en cours de pagination laisse juste un .part orphelin,
    jamais un fichier qui ressemble à un résultat complet et valide. Équivalent, côté
    REASSORT_AUTO, de la purge+réinsertion atomique par fenêtre dans salesSyncJob.js — ici on ne
    peut pas faire de transaction DB (pas de base), donc on obtient la même garantie via le nom
    de fichier : le fichier final n'existe QUE si l'écriture s'est terminée avec succès.

    Affiche une vraie barre de progression (lignes reçues / total annoncé par RPOS dès la 1ère
    page) sur un terminal interactif, mise à jour à chaque page reçue — sur un magasin à gros
    volume, la pagination peut prendre plusieurs dizaines de secondes, et un simple silence
    donne l'impression que le script est bloqué (demande explicite du 2026-11-17 : "je veux un
    truc ou je vois la barre de progression"). Aucun affichage en mode non-interactif (cron,
    sortie redirigée vers un fichier) — cf. progress_bar.is_interactive().
    """
    partial_path = final_path + ".part"
    if os.path.exists(partial_path):
        os.remove(partial_path)  # résidu d'une tentative précédente interrompue, jamais réutilisé tel quel

    prefix = f"[{shop['shop_reference']}] tranche {chunk_index} " if chunk_index is not None else f"[{shop['shop_reference']}] "
    running_total = 0
    all_rows = []  # accumulé en plus du CSV, pour l'insertion DB groupée par tranche (cf. db_writer)
    receipt_info_by_id = {}  # cache par ticket (receipt.id) : plusieurs lignes produit partagent
    # le même ticket, caisse/caissier/carte de fidélité ne viennent pas de /api/product_line/
    # (confirmé par inspection réelle le 2026-11-19, cf. rpos_client.fetch_receipt_info) — un seul
    # appel /api/receipt/ par ticket, jamais par ligne.

    def on_page(rows, reported_count):
        nonlocal running_total
        # Appels /api/receipt/ en parallèle (RECEIPT_FETCH_WORKERS threads) — un par ticket
        # unique de cette page, jamais répété pour un ticket déjà vu (cache receipt_info_by_id
        # partagé sur toute la tranche). Sans parallélisme, un magasin à volume moyen peut
        # prendre plusieurs minutes PAR PAGE rien que pour ces appels (rencontré en conditions
        # réelles le 2026-11-20, magasin 414 : 7 minutes sans progression visible).
        new_ticket_ids = []
        for row in rows:
            receipt = row.get("receipt")
            ticket_id = receipt.get("id") if isinstance(receipt, dict) else None
            if ticket_id and ticket_id not in receipt_info_by_id and ticket_id not in new_ticket_ids:
                new_ticket_ids.append(ticket_id)

        if new_ticket_ids:
            with ThreadPoolExecutor(max_workers=RECEIPT_FETCH_WORKERS) as executor:
                future_to_id = {
                    executor.submit(fetch_receipt_info, shop, ticket_id): ticket_id
                    for ticket_id in new_ticket_ids
                }
                for future in as_completed(future_to_id):
                    ticket_id = future_to_id[future]
                    try:
                        receipt_info_by_id[ticket_id] = future.result()
                    except RposError:
                        # caisse/caissier non critiques pour la vente elle-même — une colonne
                        # vide plutôt que de faire échouer toute la tranche pour cette seule info.
                        receipt_info_by_id[ticket_id] = {}
                    progress_bar.render(running_total, reported_count, prefix + "(détails tickets) ")

        write_rows(partial_path, rows, shop_reference=shop["shop_reference"], receipt_info_by_id=receipt_info_by_id, append=True)
        all_rows.extend(rows)
        running_total += len(rows)
        progress_bar.render(running_total, reported_count, prefix)

    try:
        result = fetch_all_product_lines(shop, date_start, date_end, on_page)
    finally:
        progress_bar.finish()

    reported = result.get("reported_count")
    total = result["total"]
    # Période couvrant (quasiment) l'instant présent (jour en cours, pas encore terminé) : le
    # count RPOS peut légitimement augmenter PENDANT la pagination sur un magasin actif (ventes
    # en temps réel), ce qui ferait échouer en boucle une réconciliation stricte "total ==
    # reported" sans qu'il y ait de vraie perte de données (rencontré en conditions réelles le
    # 2026-11-20, magasin 414 : RPOS annonçait 1689, 1725 lignes reçues — toutes les lignes
    # annoncées au départ ont bien été reçues, plus quelques-unes arrivées entre-temps). date_end
    # est toujours borné à NOW_SAFETY_MARGIN_MINUTES dans le passé pour une synchro incrémentale
    # (cf. safe_now plus haut dans ce fichier), jamais littéralement >= now — on compare donc à
    # une fenêtre récente plutôt qu'à l'instant exact. On tolère total >= reported dans ce cas
    # précis ; total < reported reste une vraie anomalie de pagination (page manquée), jamais
    # toléré, période récente ou non.
    covers_now = (datetime.now(timezone.utc) - date_end) <= timedelta(minutes=NOW_SAFETY_MARGIN_MINUTES + 1)
    reconciliation_ok = reported is None or total == reported or (covers_now and total >= reported)
    if not reconciliation_ok:
        # Réconciliation (même esprit que salesSyncJob.js côté REASSORT_AUTO, qui recompare le
        # count RPOS vs le count local sur une fenêtre de 48h) : si RPOS a annoncé un count
        # différent de ce qu'on a effectivement reçu et écrit, on ne valide PAS le fichier — un
        # écart ici indique un souci de pagination (page manquée, doublon RPOS) à ne jamais
        # faire passer pour une synchro réussie.
        os.remove(partial_path)
        raise RposError(
            f"Réconciliation échouée : RPOS annonçait {reported} ligne(s), {total} reçue(s) et écrite(s)."
        )

    # Insertion en base AVANT la promotion du CSV en fichier final — si ça échoue, le .part
    # reste un .part (jamais promu), et chunked_sync.run_chunk_with_retry retente toute la
    # tranche (RPOS + CSV + DB) depuis le début, exactement comme un échec de réconciliation.
    # Idempotent (anti-doublon receipt+ean+shop_reference côté SQL), donc un retry ne duplique
    # jamais les lignes déjà insérées lors d'une tentative précédente.
    if db_writer.is_configured():
        db_inserted = db_writer.insert_rows(shop["shop_reference"], all_rows, receipt_info_by_id=receipt_info_by_id)
        db_skipped = len(all_rows) - db_inserted
        prefix_log = f"[{shop['shop_reference']}] tranche {chunk_index}" if chunk_index is not None else f"[{shop['shop_reference']}]"
        print(f"{prefix_log} {db_inserted} ligne(s) insérée(s) en base ({db_skipped} doublon(s) ignoré(s))")

        # Accumulé au niveau du magasin (plusieurs tranches possibles) — lu ensuite par
        # _process_shop pour le récap final (demande du 2026-11-30 : nombre inséré en base par
        # magasin, en plus du nombre récupéré depuis RPOS).
        if counters is not None:
            counters["db_inserted"] = counters.get("db_inserted", 0) + db_inserted

    if total > 0:
        os.replace(partial_path, final_path)  # rename atomique : le fichier final n'apparaît qu'ici
    elif os.path.exists(partial_path):
        os.remove(partial_path)  # aucune vente sur la période : pas de fichier vide à transférer

    return result


def _sync_or_backfill(shop: dict, date_start: datetime, date_end: datetime, label: str, advance_state: bool = True) -> dict:
    """Retourne un dict récap pour CE magasin (demande du 2026-11-30 : récap final par magasin
    avec période interrogée, nombre récupéré, nombre inséré/mis à jour en base) — counters est un
    dict local à CET appel, jamais partagé entre magasins traités en parallèle."""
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
    """forced_date (depuis --date) ou forced_range (depuis --from/--to) : ignore
    last_synced_until et récupère UNIQUEMENT cette période précise, sans toucher à l'état de
    synchro normal (set_last_synced_until n'est jamais appelé dans ce cas — cf.
    _sync_or_backfill, paramètre advance_state) : rejouer une période passée ne doit jamais
    désynchroniser la synchro incrémentale habituelle du magasin. Au plus l'un des deux est
    fourni (validé en amont par main()). Retourne le nombre total de lignes récupérées.
    """
    now = datetime.now(timezone.utc)
    # Jamais interroger RPOS jusqu'à l'instant présent exact — cf. NOW_SAFETY_MARGIN_MINUTES :
    # la synchro incrémentale rattrape toujours ces quelques dernières minutes au passage
    # suivant (OVERLAP_MINUTES), donc rien n'est jamais perdu.
    safe_now = now - timedelta(minutes=NOW_SAFETY_MARGIN_MINUTES)

    if forced_date is not None:
        date_start, date_end = chunked_sync.day_bounds(forced_date)
        print(f"[{shop['shop_reference']}] synchro (jour forcé {forced_date.isoformat()}) {date_start.isoformat()} -> {date_end.isoformat()}")
        return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=False)

    if forced_range is not None:
        date_start, date_end = forced_range
        print(f"[{shop['shop_reference']}] synchro (période forcée) {date_start.isoformat()} -> {date_end.isoformat()}")
        return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=False)

    last = sync_state.get_last_synced_until(shop["shop_reference"])
    if last:
        date_start = last - timedelta(minutes=OVERLAP_MINUTES)
        date_end = safe_now
    else:
        # Premier lancement, aucun historique connu pour ce magasin : hier COMPLET (00:00:00)
        # jusqu'à MAINTENANT (pas jusqu'à hier 23:59:59) — demande explicite du 2026-11-17 :
        # "le dernier 24H doit etre hier 00h a hier 23h59:59" puis, en pensant au démarrage d'un
        # cron en prod, "si je veux prendre les donner du jour chaque 30min... comment je dois le
        # faire ?" -> le 1er lancement doit couvrir hier ENTIER + les heures déjà écoulées
        # aujourd'hui avant ce démarrage, sinon ces heures ne seraient rattrapées qu'au 2e passage
        # du cron (30min/1h plus tard) — pas un vrai trou à terme, mais un lancement initial
        # volontairement complet évite ce décalage. Les lancements suivants repartent de
        # last_synced_until, jamais recalés sur minuit.
        yesterday_start, _ = chunked_sync.day_bounds((now - timedelta(days=1)).date())
        date_start = yesterday_start
        date_end = safe_now

    print(f"[{shop['shop_reference']}] synchro {date_start.isoformat()} -> {date_end.isoformat()}")
    return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=True)


def backfill_shop(shop: dict, days: int) -> dict:
    now = datetime.now(timezone.utc)
    date_start = now - timedelta(days=days)
    print(f"[{shop['shop_reference']}] backfill {days}j : {date_start.isoformat()} -> {now.isoformat()}")
    return _sync_or_backfill(shop, date_start, now, "backfill")


def _process_shop(shop: dict, logger: RunLogger, mode: str, forced_date: date = None,
                   forced_range: tuple = None, days: int = None) -> None:
    """Traite UN magasin (sync ou backfill), destiné à être soumis à un ThreadPoolExecutor —
    même pattern que run_stock.py::_process_shop (voir ce fichier pour le détail). Verrou
    prefix="sales" pour ne jamais entrer en conflit avec les locks "stock" de run_stock.py sur
    le même magasin (deux flux indépendants, même principe que leurs sync_state.json séparés).
    Jamais une erreur de CE magasin ne doit remonter jusqu'à l'appelant."""
    shop_reference = shop["shop_reference"]
    if not shop_lock.acquire(shop_reference, prefix="sales"):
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
        shop_lock.release(shop_reference, prefix="sales")


def main() -> None:
    if len(sys.argv) < 2 or sys.argv[1] not in ("sync", "backfill"):
        print(
            "Usage : python src/run.py sync [--date JJ-MM-AAAA | --from JJ-MM-AAAA --to JJ-MM-AAAA] [--shops 035,110]"
            " | backfill [jours] [--shops 035,110]",
            file=sys.stderr,
        )
        sys.exit(1)

    mode = sys.argv[1]
    try:
        shop_filter = chunked_sync.parse_shop_filter(sys.argv)
        shops = chunked_sync.filter_shops(load_shops(), shop_filter)
    except ValueError as err:
        print(str(err), file=sys.stderr)
        sys.exit(1)
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    with RunLogger(mode) as logger:
        print(f"Log complet de cette exécution : {logger.file_path}")

        # Annonce clairement AU DÉMARRAGE si les CSV seront copiés quelque part en plus de
        # OUTPUT_DIR, ou pas du tout — pour qu'il n'y ait jamais d'ambiguïté sur "est-ce que ça
        # va être envoyé où je pense ?" (demande explicite du 2026-11-17).
        if export_dest.is_configured():
            print(f"Destination externe configurée : les CSV seront aussi copiés vers {os.environ.get('EXPORT_DEST_DIR')}")
        else:
            print("Aucune destination externe configurée (EXPORT_DEST_DIR vide dans .env) — les CSV resteront uniquement dans " + OUTPUT_DIR)

        # Valide la config DB (connexion réelle) UNE SEULE FOIS ici, au tout début — plutôt que
        # de le découvrir au milieu de la première tranche de synchro, après avoir déjà interrogé
        # RPOS et écrit un CSV pour rien. Un échec ici (driver ODBC manquant, mauvais mot de
        # passe, serveur injoignable) arrête tout de suite avec un message clair, pas noyé dans
        # les erreurs RPOS des tranches.
        if db_writer.is_configured():
            try:
                db_writer.check_connection()
                print(f"Base SQL Server configurée : les ventes seront aussi insérées dans {os.environ.get('DB_NAME')}.{os.environ.get('DB_TABLE', 'ventes_asten_2026')}")
            except Exception as db_err:
                print(f"⚠ Connexion à la base SQL Server impossible : {db_err}", file=sys.stderr)
                sys.exit(1)
        else:
            print("Aucune base SQL Server configurée (DB_ENABLED vide/false dans .env) — ventes écrites en CSV uniquement.")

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
                    future.result()  # propage une éventuelle exception inattendue (bug, pas un échec RPOS normal déjà géré dans _process_shop)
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

        # Email envoyé à CHAQUE exécution, succès ou échec — demande explicite du 2026-11-17 :
        # "le mail etre en cas de success et echec le but est de voir si l'execution est passer
        # ou pas" (confirmation que le cron tourne bien, pas seulement une alerte d'erreur).
        if mailer.is_configured():
            try:
                if logger.has_errors():
                    subject = f"[rpos-sales-extractor] ÉCHEC — {len(logger.failed_shops)} magasin(s) en échec ({mode})"
                else:
                    subject = f"[rpos-sales-extractor] OK — {len(logger.ok_shops)} magasin(s) synchronisé(s) ({mode})"
                mailer.send_alert(subject, logger.render_email_body())
                print("Email envoyé.")
            except Exception as mail_err:
                # Un échec d'envoi d'email ne doit JAMAIS masquer les vraies erreurs de synchro
                # déjà loggées ci-dessus — juste un avertissement de plus, jamais fatal.
                print(f"⚠ Échec de l'envoi de l'email : {mail_err}", file=sys.stderr)


if __name__ == "__main__":
    main()
