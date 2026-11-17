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
import hashlib
import json
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone

from dotenv import load_dotenv

sys.path.insert(0, os.path.dirname(__file__))

from rpos_client import fetch_all_product_lines, resolve_shop_id, RposError
from csv_writer import write_rows
import sync_state
import shop_id_cache
import export_dest
import progress_bar
from run_logger import RunLogger
import mailer

BASE_DIR = os.path.join(os.path.dirname(__file__), "..")
OUTPUT_DIR = os.environ.get("OUTPUT_DIR", os.path.join(BASE_DIR, "data", "output"))
OVERLAP_MINUTES = 30  # même marge de sécurité que REASSORT_AUTO, pour ne jamais perdre de ventes à la frontière de fenêtre

# Retry au niveau d'UNE TRANCHE (en plus du retry réseau bas niveau déjà dans rpos_client.py) —
# même esprit que salesBackfillService.js côté REASSORT_AUTO (3 tentatives par tranche). Un échec
# qui survient en cours de pagination relance seulement LA TRANCHE EN COURS depuis son début,
# jamais toute la période globale (cf. CHUNK_DAYS ci-dessous).
MAX_SHOP_ATTEMPTS = 3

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

load_dotenv(os.path.join(BASE_DIR, ".env"))


def load_shops() -> list:
    file_path = os.path.join(BASE_DIR, "shops.json")
    if not os.path.exists(file_path):
        raise FileNotFoundError(
            f"Fichier de config introuvable : {file_path} — copiez shops.example.json vers "
            "shops.json (il peut être utilisé tel quel, il contient déjà les 51 magasins Prosuma)."
        )
    with open(file_path, "r", encoding="utf-8") as f:
        shops = json.load(f)

    user = os.environ.get("RPOS_USER")
    password = os.environ.get("RPOS_PASSWORD")
    if not user or not password:
        raise RuntimeError(
            "RPOS_USER / RPOS_PASSWORD manquants — copiez .env.example vers .env et renseignez "
            "les identifiants RPOS."
        )
    return [{**shop, "user": user, "password": password} for shop in shops]


def ensure_shop_id(shop: dict) -> dict:
    """Complète `shop` avec son UUID RPOS ("shop_id"), requis par /api/product_line/?shop=<UUID>
    — shops.json ne contient que le code magasin humain (shop_reference), jamais cet UUID (il
    n'est connu que de RPOS lui-même, via /api/shop/, cf. rpos_client.resolve_shop_id). Mis en
    cache localement pour ne pas rappeler /api/shop/ à chaque exécution."""
    cached = shop_id_cache.get_cached_shop_id(shop["pos_id"], shop["shop_reference"])
    if cached:
        return {**shop, "shop_id": cached}
    shop_id = resolve_shop_id(shop)
    shop_id_cache.set_cached_shop_id(shop["pos_id"], shop["shop_reference"], shop_id)
    return {**shop, "shop_id": shop_id}


def output_file_name(shop: dict, date_end: datetime) -> str:
    """Nom du fichier CSV FINAL pour une exécution (un seul par magasin, même si plusieurs
    tranches internes ont été nécessaires pour l'obtenir — demande explicite du 2026-11-17 :
    "a la fin je dois avoir un seul fichier pour chaque mag pas plusieur"). `date_end` est la
    fin de la période GLOBALE demandée (pas la fin d'une tranche individuelle)."""
    stamp = date_end.strftime("%Y-%m-%dT%H-%M-%S")
    return os.path.join(OUTPUT_DIR, f"{shop['shop_reference']}_statvente-lignes_articles_{stamp}.csv")


def _chunk_file_name(shop: dict, run_key: str, chunk_index: int) -> str:
    """Fichier TEMPORAIRE propre à une tranche — jamais exposé tel quel côté OUTPUT_DIR final ;
    fusionné avec les autres tranches par _merge_chunk_files() une fois toute la période réussie.
    Nommé à partir d'un hash de run_key (pas directement la période, trop longue/avec caractères
    invalides pour un nom de fichier) pour rester unique par exécution et par magasin."""
    run_hash = hashlib.sha1(run_key.encode()).hexdigest()[:12]
    return os.path.join(OUTPUT_DIR, f".chunk_{shop['shop_reference']}_{run_hash}_{chunk_index}.csv")


def _merge_chunk_files(chunk_paths: list, final_path: str) -> int:
    """Fusionne plusieurs fichiers CSV de tranches (chacun avec son propre header) en UN SEUL
    fichier final avec un header unique — demande explicite du 2026-11-17. Ignore les tranches
    qui n'ont produit aucun fichier (0 vente sur cette tranche). Retourne le nombre de lignes de
    données écrites dans le fichier final (header exclu). Supprime les fichiers de tranches une
    fois la fusion terminée — ils ne doivent jamais traîner dans OUTPUT_DIR."""
    existing = [p for p in chunk_paths if os.path.exists(p)]
    total_data_lines = 0
    if not existing:
        return 0

    with open(final_path, "w", encoding="utf-8", newline="") as out:
        header_written = False
        for path in existing:
            with open(path, "r", encoding="utf-8", newline="") as f:
                lines = f.read().split("\r\n")
                # split sur \r\n laisse un dernier élément vide si le fichier se termine par \r\n
                if lines and lines[-1] == "":
                    lines.pop()
                if not lines:
                    continue
                if not header_written:
                    out.write(lines[0] + "\r\n")
                    header_written = True
                for line in lines[1:]:
                    out.write(line + "\r\n")
                    total_data_lines += 1
            os.remove(path)
    return total_data_lines


def _build_chunks(date_start: datetime, date_end: datetime) -> list:
    """Découpe [date_start, date_end) en tranches de CHUNK_DAYS jours. Retourne une liste de
    (chunk_start, chunk_end). La dernière tranche peut être plus courte que CHUNK_DAYS."""
    chunks = []
    cursor = date_start
    step = timedelta(days=CHUNK_DAYS)
    while cursor < date_end:
        chunk_end = min(cursor + step, date_end)
        chunks.append((cursor, chunk_end))
        cursor = chunk_end
    return chunks


def _fetch_and_write(shop: dict, date_start: datetime, date_end: datetime, final_path: str, chunk_index: int = None) -> dict:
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

    def on_page(rows, reported_count):
        nonlocal running_total
        write_rows(partial_path, rows, append=True)
        running_total += len(rows)
        progress_bar.render(running_total, reported_count, prefix)

    try:
        result = fetch_all_product_lines(shop, date_start, date_end, on_page)
    finally:
        progress_bar.finish()

    reported = result.get("reported_count")
    total = result["total"]
    if reported is not None and total != reported:
        # Réconciliation (même esprit que salesSyncJob.js côté REASSORT_AUTO, qui recompare le
        # count RPOS vs le count local sur une fenêtre de 48h) : si RPOS a annoncé un count
        # différent de ce qu'on a effectivement reçu et écrit, on ne valide PAS le fichier — un
        # écart ici indique un souci de pagination (page manquée, doublon RPOS) à ne jamais
        # faire passer pour une synchro réussie.
        os.remove(partial_path)
        raise RposError(
            f"Réconciliation échouée : RPOS annonçait {reported} ligne(s), {total} reçue(s) et écrite(s)."
        )

    if total > 0:
        os.replace(partial_path, final_path)  # rename atomique : le fichier final n'apparaît qu'ici
    elif os.path.exists(partial_path):
        os.remove(partial_path)  # aucune vente sur la période : pas de fichier vide à transférer

    return result


def _run_chunk_with_retry(shop: dict, chunk_start: datetime, chunk_end: datetime, chunk_index: int, label: str, chunk_file_path: str) -> int:
    """Traite UNE tranche avec jusqu'à MAX_SHOP_ATTEMPTS tentatives (fichier atomique +
    réconciliation déjà gérés par _fetch_and_write). Écrit dans chunk_file_path, un fichier
    TEMPORAIRE propre à cette tranche — jamais le fichier final du magasin, qui n'apparaît
    qu'une fois TOUTES les tranches fusionnées par _sync_or_backfill (demande explicite du
    2026-11-17 : "a la fin je dois avoir un seul fichier pour chaque mag pas plusieur"). Lève la
    dernière erreur si toutes les tentatives échouent."""
    last_err = None
    for attempt in range(1, MAX_SHOP_ATTEMPTS + 1):
        try:
            result = _fetch_and_write(shop, chunk_start, chunk_end, chunk_file_path, chunk_index=chunk_index)
            where = chunk_file_path if result["total"] > 0 else "(aucune vente sur cette tranche)"
            print(f"[{shop['shop_reference']}] tranche {chunk_index} OK ({label}) : {result['total']} ligne(s) -> {where}")
            return result["total"]
        except Exception as err:
            last_err = err
            if attempt < MAX_SHOP_ATTEMPTS:
                print(f"[{shop['shop_reference']}] tranche {chunk_index}, tentative {attempt}/{MAX_SHOP_ATTEMPTS} échouée : {err} — nouvelle tentative", file=sys.stderr)
                time.sleep(2 * attempt)
    raise last_err


def _sync_or_backfill(shop: dict, date_start: datetime, date_end: datetime, label: str, advance_state: bool = True) -> None:
    """Découpe [date_start, date_end) en tranches de CHUNK_DAYS jours et les traite dans l'ordre.

    Reprise : run_key identifie cette période globale précise pour ce magasin. Si une exécution
    précédente avait déjà réussi les tranches 0 à N (progression persistée dans
    sync_state.set_chunk_progress), on reprend à la tranche N+1 — les tranches déjà réussies ne
    sont JAMAIS retéléchargées, même si une tranche plus loin dans la période a fini par échouer
    définitivement.

    advance_state=False (utilisé par `sync --date`, rejeu d'un jour précis) : ne touche JAMAIS
    "last_synced_until" — rejouer une journée passée ne doit pas désynchroniser la synchro
    incrémentale normale du magasin, qui continue de suivre sa propre progression.
    """
    run_key = f"{shop['shop_reference']}:{label}:{date_start.isoformat()}:{date_end.isoformat()}"
    chunks = _build_chunks(date_start, date_end)
    resume_from = sync_state.get_chunk_progress(run_key)
    start_index = (resume_from + 1) if resume_from is not None else 0
    all_chunk_paths = [_chunk_file_name(shop, run_key, i) for i in range(len(chunks))]

    if start_index > 0:
        print(f"[{shop['shop_reference']}] reprise de la tranche {start_index}/{len(chunks)} (tranches précédentes déjà acquises)")

    for i in range(start_index, len(chunks)):
        chunk_start, chunk_end = chunks[i]
        try:
            _run_chunk_with_retry(shop, chunk_start, chunk_end, i, label, all_chunk_paths[i])
            sync_state.set_chunk_progress(run_key, i)
        except Exception as err:
            # Cette tranche a définitivement échoué (toutes les tentatives épuisées) : on arrête
            # ICI plutôt que de continuer sur les tranches suivantes — la progression des
            # tranches déjà réussies reste persistée (et leurs fichiers de tranche restent sur
            # disque, PAS encore fusionnés), donc rien n'est reperdu ; la prochaine exécution
            # reprendra exactement à cette tranche.
            sync_state.set_sync_status(shop["shop_reference"], "error", str(err))
            raise

    # Toutes les tranches ont réussi : fusionne tous les fichiers de tranches en UN SEUL fichier
    # final pour ce magasin (demande explicite du 2026-11-17 : "a la fin je dois avoir un seul
    # fichier pour chaque mag pas plusieur") — jamais avant que la période entière soit acquise.
    final_path = output_file_name(shop, date_end)
    total_lines = _merge_chunk_files(all_chunk_paths, final_path)

    sync_state.clear_chunk_progress(run_key)
    if advance_state:
        sync_state.set_last_synced_until(shop["shop_reference"], date_end)
    sync_state.set_sync_status(shop["shop_reference"], "ok")

    where = final_path if total_lines > 0 else "(aucune vente sur la période)"
    print(f"[{shop['shop_reference']}] OK ({label}) : {total_lines} ligne(s) au total sur {len(chunks)} tranche(s) -> {where}")

    # Copie vers la destination externe UNE SEULE FOIS, sur le fichier final fusionné (pas par
    # tranche) — une erreur ICI (destination non accessible) ne doit JAMAIS faire retélécharger
    # quoi que ce soit : le CSV local est déjà acquis, seul le transfert a échoué.
    if total_lines > 0 and export_dest.is_configured():
        try:
            dest_path = export_dest.copy_to_destination(final_path)
            print(f"[{shop['shop_reference']}] copié vers {dest_path}")
        except Exception as copy_err:
            print(f"[{shop['shop_reference']}] ⚠ copie vers EXPORT_DEST_DIR échouée pour {final_path} : {copy_err}", file=sys.stderr)

    return total_lines


def _day_bounds(d: date) -> tuple:
    """Bornes d'une journée calendaire complète en UTC : [00:00:00, 23:59:59.999999]."""
    start = datetime(d.year, d.month, d.day, 0, 0, 0, tzinfo=timezone.utc)
    end = start + timedelta(days=1) - timedelta(microseconds=1)
    return start, end


def sync_shop(shop: dict, forced_date: date = None, forced_range: tuple = None) -> int:
    """forced_date (depuis --date) ou forced_range (depuis --from/--to) : ignore
    last_synced_until et récupère UNIQUEMENT cette période précise, sans toucher à l'état de
    synchro normal (set_last_synced_until n'est jamais appelé dans ce cas — cf.
    _sync_or_backfill, paramètre advance_state) : rejouer une période passée ne doit jamais
    désynchroniser la synchro incrémentale habituelle du magasin. Au plus l'un des deux est
    fourni (validé en amont par main()). Retourne le nombre total de lignes récupérées.
    """
    now = datetime.now(timezone.utc)

    if forced_date is not None:
        date_start, date_end = _day_bounds(forced_date)
        print(f"[{shop['shop_reference']}] synchro (jour forcé {forced_date.isoformat()}) {date_start.isoformat()} -> {date_end.isoformat()}")
        return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=False)

    if forced_range is not None:
        date_start, date_end = forced_range
        print(f"[{shop['shop_reference']}] synchro (période forcée) {date_start.isoformat()} -> {date_end.isoformat()}")
        return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=False)

    last = sync_state.get_last_synced_until(shop["shop_reference"])
    if last:
        date_start = last - timedelta(minutes=OVERLAP_MINUTES)
        date_end = now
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
        yesterday_start, _ = _day_bounds((now - timedelta(days=1)).date())
        date_start = yesterday_start
        date_end = now

    print(f"[{shop['shop_reference']}] synchro {date_start.isoformat()} -> {date_end.isoformat()}")
    return _sync_or_backfill(shop, date_start, date_end, "synchro", advance_state=True)


def backfill_shop(shop: dict, days: int) -> int:
    now = datetime.now(timezone.utc)
    date_start = now - timedelta(days=days)
    print(f"[{shop['shop_reference']}] backfill {days}j : {date_start.isoformat()} -> {now.isoformat()}")
    return _sync_or_backfill(shop, date_start, now, "backfill")


def _parse_forced_date(argv: list):
    """Lit --date JJ-MM-AAAA dans argv, si présent. Retourne un datetime.date ou None."""
    if "--date" not in argv:
        return None
    idx = argv.index("--date")
    if idx + 1 >= len(argv):
        raise ValueError("--date requiert une valeur, ex: --date 16-11-2026")
    raw = argv[idx + 1]
    try:
        return datetime.strptime(raw, "%d-%m-%Y").date()
    except ValueError:
        raise ValueError(f"Format de date invalide pour --date : {raw!r} — attendu JJ-MM-AAAA (ex: 16-11-2026)")


def _parse_single_date_or_datetime(raw: str) -> datetime:
    """Accepte JJ-MM-AAAA (-> 00:00:00 ce jour-là) ou "JJ-MM-AAAA HH:MM" (heure précise), les
    deux en UTC. Utilisé par --from/--to pour autoriser une plage exacte à la minute si besoin,
    tout en restant simple (juste le jour) dans le cas courant."""
    for fmt in ("%d-%m-%Y %H:%M", "%d-%m-%Y"):
        try:
            return datetime.strptime(raw, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    raise ValueError(f"Date/heure invalide : {raw!r} — attendu JJ-MM-AAAA ou \"JJ-MM-AAAA HH:MM\"")


def _parse_forced_range(argv: list):
    """Lit --from JJ-MM-AAAA --to JJ-MM-AAAA dans argv (période exacte, par opposition à --date
    qui ne prend qu'un seul jour complet). Les deux doivent être fournis ensemble. Retourne un
    tuple (start, end) ou None si ni --from ni --to n'est présent. --to seul vaut la fin de ce
    jour-là (23:59:59) si donné en JJ-MM-AAAA sans heure — pour que "--from 01-11-2026 --to
    05-11-2026" couvre bien le 5 novembre en entier, pas seulement jusqu'à son 00:00:00."""
    has_from = "--from" in argv
    has_to = "--to" in argv
    if not has_from and not has_to:
        return None
    if has_from != has_to:
        raise ValueError("--from et --to doivent être fournis ensemble, ex: --from 01-11-2026 --to 05-11-2026")

    idx_from = argv.index("--from")
    idx_to = argv.index("--to")
    if idx_from + 1 >= len(argv) or idx_to + 1 >= len(argv):
        raise ValueError("--from et --to requièrent chacun une valeur, ex: --from 01-11-2026 --to 05-11-2026")

    raw_from = argv[idx_from + 1]
    raw_to = argv[idx_to + 1]
    date_start = _parse_single_date_or_datetime(raw_from)
    date_end = _parse_single_date_or_datetime(raw_to)

    # "--to" donné sans heure (JJ-MM-AAAA seul) -> fin de CE jour-là (23:59:59), pas son début,
    # sinon "--from 01-11-2026 --to 05-11-2026" exclurait toute la journée du 5.
    if " " not in raw_to:
        date_end = date_end + timedelta(days=1) - timedelta(microseconds=1)

    if date_start >= date_end:
        raise ValueError(f"--from ({raw_from}) doit être strictement avant --to ({raw_to})")

    return date_start, date_end


def _parse_shop_filter(argv: list):
    """Lit --shops 035,110,220 dans argv, si présent. Retourne un set de shop_reference (str),
    ou None si l'option n'est pas fournie (= tous les magasins de shops.json, comportement
    inchangé). Les espaces autour des virgules sont tolérés ("035, 110, 220")."""
    if "--shops" not in argv:
        return None
    idx = argv.index("--shops")
    if idx + 1 >= len(argv):
        raise ValueError("--shops requiert une valeur, ex: --shops 035,110,220")
    raw = argv[idx + 1]
    refs = {r.strip() for r in raw.split(",") if r.strip()}
    if not refs:
        raise ValueError("--shops requiert au moins un code magasin, ex: --shops 035,110")
    return refs


def _filter_shops(shops: list, wanted_refs) -> list:
    """Filtre `shops` (chargés depuis shops.json) sur `wanted_refs` (set de shop_reference, ou
    None = aucun filtre). Lève une erreur explicite si un code demandé n'existe pas dans
    shops.json — mieux qu'un silence qui ferait croire à une synchro réussie sur un magasin qui
    n'a en réalité jamais été traité (faute de frappe sur le code, par exemple)."""
    if wanted_refs is None:
        return shops
    known_refs = {s["shop_reference"] for s in shops}
    unknown = wanted_refs - known_refs
    if unknown:
        raise ValueError(
            f"Code(s) magasin inconnu(s) dans shops.json : {', '.join(sorted(unknown))} "
            f"— vérifiez l'orthographe (codes disponibles : {', '.join(sorted(known_refs))})."
        )
    return [s for s in shops if s["shop_reference"] in wanted_refs]


def _positional_args(argv: list) -> list:
    """argv sans le mode (sync/backfill) ni les options --flag valeur — pour retrouver le
    "jours" positionnel de backfill quel que soit l'ordre dans lequel --date/--shops/--from/--to
    ont été passés (ex: "backfill --shops 035 30" ou "backfill 30 --shops 035" doivent marcher
    pareil)."""
    result = []
    skip_next = False
    for arg in argv[2:]:
        if skip_next:
            skip_next = False
            continue
        if arg in ("--date", "--shops", "--from", "--to"):
            skip_next = True
            continue
        result.append(arg)
    return result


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
        shop_filter = _parse_shop_filter(sys.argv)
        shops = _filter_shops(load_shops(), shop_filter)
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

        if mode == "sync":
            try:
                forced_date = _parse_forced_date(sys.argv)
                forced_range = _parse_forced_range(sys.argv)
                if forced_date is not None and forced_range is not None:
                    raise ValueError("--date et --from/--to sont exclusifs : utilisez l'un ou l'autre, pas les deux.")
            except ValueError as err:
                print(str(err), file=sys.stderr)
                sys.exit(1)
            for shop in shops:
                try:
                    total = sync_shop(ensure_shop_id(shop), forced_date=forced_date, forced_range=forced_range)
                    logger.record_shop_ok(shop["shop_reference"], total)
                except Exception as err:
                    msg = f"ÉCHEC définitif après {MAX_SHOP_ATTEMPTS} tentative(s) : {err}"
                    print(f"[{shop['shop_reference']}] {msg}", file=sys.stderr)
                    logger.record_shop_failed(shop["shop_reference"], msg)
        elif mode == "backfill":
            positional = _positional_args(sys.argv)
            days = int(positional[0]) if positional else 90
            for shop in shops:
                try:
                    total = backfill_shop(ensure_shop_id(shop), days)
                    logger.record_shop_ok(shop["shop_reference"], total)
                except Exception as err:
                    msg = f"ÉCHEC définitif après {MAX_SHOP_ATTEMPTS} tentative(s) : {err}"
                    print(f"[{shop['shop_reference']}] {msg}", file=sys.stderr)
                    logger.record_shop_failed(shop["shop_reference"], msg)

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
