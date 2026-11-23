"""Logique de synchro générique par tranches : découpage en tranches temporelles, retry par
tranche, fusion en un seul fichier final, parsing des arguments CLI (--date/--from/--to/--shops).

Extrait de run.py (où tout ceci vivait mélangé avec la logique spécifique à /api/product_line/)
pour être partagé avec tout nouvel entrypoint RPOS (run_stock.py, ...) sans dupliquer ~200
lignes identiques. Rien ici ne connaît le format des lignes récupérées ni l'endpoint RPOS
interrogé — le fetch et le nommage du fichier final sont injectés par l'appelant.
"""
import hashlib
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone

import sync_state
import export_dest

MAX_SHOP_ATTEMPTS = 3  # retry par tranche, même principe que salesBackfillService.js côté REASSORT_AUTO


def build_chunks(date_start: datetime, date_end: datetime, chunk_days: int) -> list:
    """Découpe [date_start, date_end) en tranches de `chunk_days` jours. Retourne une liste de
    (chunk_start, chunk_end). La dernière tranche peut être plus courte que `chunk_days`."""
    chunks = []
    cursor = date_start
    step = timedelta(days=chunk_days)
    while cursor < date_end:
        chunk_end = min(cursor + step, date_end)
        chunks.append((cursor, chunk_end))
        cursor = chunk_end
    return chunks


def chunk_file_name(output_dir: str, shop_reference: str, run_key: str, chunk_index: int) -> str:
    """Fichier TEMPORAIRE propre à une tranche — jamais exposé tel quel côté output_dir final ;
    fusionné avec les autres tranches par merge_chunk_files() une fois toute la période réussie.
    Nommé à partir d'un hash de run_key (pas directement la période, trop longue/avec caractères
    invalides pour un nom de fichier) pour rester unique par exécution et par magasin."""
    run_hash = hashlib.sha1(run_key.encode()).hexdigest()[:12]
    return os.path.join(output_dir, f".chunk_{shop_reference}_{run_hash}_{chunk_index}.csv")


def merge_chunk_files(chunk_paths: list, final_path: str) -> int:
    """Fusionne plusieurs fichiers CSV de tranches (chacun avec son propre header) en UN SEUL
    fichier final avec un header unique. Ignore les tranches qui n'ont produit aucun fichier (0
    ligne sur cette tranche). Retourne le nombre de lignes de données écrites dans le fichier
    final (header exclu). Supprime les fichiers de tranches une fois la fusion terminée — ils ne
    doivent jamais traîner dans output_dir."""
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


def day_bounds(d: date) -> tuple:
    """Bornes d'une journée calendaire complète en UTC : [00:00:00, 23:59:59.999999]."""
    start = datetime(d.year, d.month, d.day, 0, 0, 0, tzinfo=timezone.utc)
    end = start + timedelta(days=1) - timedelta(microseconds=1)
    return start, end


def run_chunk_with_retry(fetch_and_write_fn, shop: dict, chunk_start: datetime, chunk_end: datetime,
                          chunk_index: int, label: str, chunk_file_path: str,
                          max_attempts: int = MAX_SHOP_ATTEMPTS) -> int:
    """Traite UNE tranche avec jusqu'à max_attempts tentatives. `fetch_and_write_fn(shop,
    date_start, date_end, final_path, chunk_index)` fait le travail spécifique à l'endpoint
    (fichier atomique + réconciliation gérés à l'intérieur) et retourne un dict avec au moins la
    clé "total". Écrit dans chunk_file_path, un fichier TEMPORAIRE propre à cette tranche —
    jamais le fichier final du magasin, qui n'apparaît qu'une fois TOUTES les tranches fusionnées
    par sync_or_backfill(). Lève la dernière erreur si toutes les tentatives échouent."""
    last_err = None
    for attempt in range(1, max_attempts + 1):
        try:
            result = fetch_and_write_fn(shop, chunk_start, chunk_end, chunk_file_path, chunk_index=chunk_index)
            where = chunk_file_path if result["total"] > 0 else "(aucune ligne sur cette tranche)"
            print(f"[{shop['shop_reference']}] tranche {chunk_index} OK ({label}) : {result['total']} ligne(s) -> {where}")
            return result["total"]
        except Exception as err:
            last_err = err
            if attempt < max_attempts:
                print(f"[{shop['shop_reference']}] tranche {chunk_index}, tentative {attempt}/{max_attempts} échouée : {err} — nouvelle tentative", file=sys.stderr)
                time.sleep(2 * attempt)
            else:
                # Diagnostic temporaire (2026-11-23) : affiche la trace complète sur l'échec
                # définitif pour localiser précisément la ligne fautive derrière
                # "'str' object has no attribute 'get'" sur le flux delivery, non reproduit
                # avec le message tronqué seul malgré deux correctifs successifs.
                import traceback
                print(f"[{shop['shop_reference']}] tranche {chunk_index} ÉCHEC — trace complète :", file=sys.stderr)
                traceback.print_exc()
    raise last_err


def sync_or_backfill(shop: dict, date_start: datetime, date_end: datetime, label: str,
                      output_dir: str, fetch_and_write_fn, output_file_name_fn,
                      chunk_days: int, advance_state: bool = True) -> int:
    """Découpe [date_start, date_end) en tranches de chunk_days jours et les traite dans l'ordre.

    `fetch_and_write_fn(shop, date_start, date_end, final_path, chunk_index)` et
    `output_file_name_fn(shop, date_end)` sont spécifiques à l'endpoint RPOS interrogé (product
    line, stock move, ...) et injectés par l'appelant — tout le reste (découpage, reprise, retry,
    fusion, état de synchro, export) est générique.

    Reprise : run_key identifie cette période globale précise pour ce magasin. Si une exécution
    précédente avait déjà réussi les tranches 0 à N (progression persistée dans
    sync_state.set_chunk_progress), on reprend à la tranche N+1 — les tranches déjà réussies ne
    sont JAMAIS retéléchargées, même si une tranche plus loin dans la période a fini par échouer
    définitivement.

    advance_state=False (utilisé par un rejeu de période précise) : ne touche JAMAIS
    "last_synced_until" — rejouer une période passée ne doit pas désynchroniser la synchro
    incrémentale normale du magasin, qui continue de suivre sa propre progression.
    """
    run_key = f"{shop['shop_reference']}:{label}:{date_start.isoformat()}:{date_end.isoformat()}"
    chunks = build_chunks(date_start, date_end, chunk_days)
    resume_from = sync_state.get_chunk_progress(run_key)
    start_index = (resume_from + 1) if resume_from is not None else 0
    all_chunk_paths = [chunk_file_name(output_dir, shop["shop_reference"], run_key, i) for i in range(len(chunks))]

    if start_index > 0:
        print(f"[{shop['shop_reference']}] reprise de la tranche {start_index}/{len(chunks)} (tranches précédentes déjà acquises)")

    for i in range(start_index, len(chunks)):
        chunk_start, chunk_end = chunks[i]
        try:
            run_chunk_with_retry(fetch_and_write_fn, shop, chunk_start, chunk_end, i, label, all_chunk_paths[i])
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
    # final pour ce magasin — jamais avant que la période entière soit acquise.
    final_path = output_file_name_fn(shop, date_end)
    total_lines = merge_chunk_files(all_chunk_paths, final_path)

    sync_state.clear_chunk_progress(run_key)
    if advance_state:
        sync_state.set_last_synced_until(shop["shop_reference"], date_end)
    sync_state.set_sync_status(shop["shop_reference"], "ok")

    where = final_path if total_lines > 0 else "(aucune ligne sur la période)"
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


def parse_forced_date(argv: list):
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


def parse_single_date_or_datetime(raw: str) -> datetime:
    """Accepte JJ-MM-AAAA (-> 00:00:00 ce jour-là) ou "JJ-MM-AAAA HH:MM" (heure précise), les
    deux en UTC. Utilisé par --from/--to pour autoriser une plage exacte à la minute si besoin,
    tout en restant simple (juste le jour) dans le cas courant."""
    for fmt in ("%d-%m-%Y %H:%M", "%d-%m-%Y"):
        try:
            return datetime.strptime(raw, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
    raise ValueError(f"Date/heure invalide : {raw!r} — attendu JJ-MM-AAAA ou \"JJ-MM-AAAA HH:MM\"")


def parse_forced_range(argv: list):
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
    date_start = parse_single_date_or_datetime(raw_from)
    date_end = parse_single_date_or_datetime(raw_to)

    # "--to" donné sans heure (JJ-MM-AAAA seul) -> fin de CE jour-là (23:59:59), pas son début,
    # sinon "--from 01-11-2026 --to 05-11-2026" exclurait toute la journée du 5.
    if " " not in raw_to:
        date_end = date_end + timedelta(days=1) - timedelta(microseconds=1)

    if date_start >= date_end:
        raise ValueError(f"--from ({raw_from}) doit être strictement avant --to ({raw_to})")

    return date_start, date_end


def parse_shop_filter(argv: list):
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


def filter_shops(shops: list, wanted_refs) -> list:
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


def positional_args(argv: list) -> list:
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
