"""État de synchro persisté en fichier JSON local (pas de base de données dans ce projet
autonome) — une entrée par magasin, "last_synced_until" = borne haute de la dernière période
déjà récupérée, "last_sync_status"/"last_sync_error" = équivalent du modèle Prisma
SalesSyncState côté REASSORT_AUTO (lastSyncStatus/lastSyncError), pour qu'un échec soit visible
sans fouiller les logs.
"""
import json
import os
import threading
import time
from datetime import datetime, timezone

STATE_FILE = os.environ.get(
    "SYNC_STATE_FILE",
    os.path.join(os.path.dirname(__file__), "..", "data", "sync_state.json"),
)

# Protège lecture+écriture du fichier d'état : plusieurs magasins sont traités en parallèle
# (ThreadPoolExecutor dans run.py/run_stock.py/run_delivery.py) et chaque fonction ci-dessous
# fait un cycle read-modify-write non atomique. threading.Lock() ne protège que les threads DU
# MÊME processus — pas suffisant ici : un cron qui se chevauche (deux lancements de
# run_delivery.py en même temps) donne deux processus Python séparés, chacun avec son propre
# Lock, qui peuvent quand même entrelacer leurs écritures (confirmé en production : JSON corrompu
# contenant deux objets collés, malgré le Lock). Il faut donc aussi un verrou INTER-PROCESSUS
# basé sur un fichier, comme shop_lock.py (O_CREAT | O_EXCL, atomique sur Windows et Linux).
_LOCK = threading.Lock()
_FILE_LOCK_MAX_AGE_S = 30  # bien plus qu'un cycle read-modify-write normal (quelques ms)


def _file_lock_path() -> str:
    return STATE_FILE + ".lock"


def _acquire_file_lock() -> None:
    path = _file_lock_path()
    while True:
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            os.write(fd, f"{os.getpid()}\n".encode())
            os.close(fd)
            return
        except FileExistsError:
            try:
                age = time.time() - os.path.getmtime(path)
            except OSError:
                continue  # le lock a disparu entre-temps, on retente l'acquisition
            if age > _FILE_LOCK_MAX_AGE_S:
                # Lock orphelin (process précédent planté/tué sans release) : on le supprime et
                # on retente, sans boucle infinie si un autre process gagne la course au même
                # instant (il recréera simplement un FileExistsError normal juste après).
                try:
                    os.remove(path)
                except OSError:
                    pass
                continue
            time.sleep(0.05)


def _release_file_lock() -> None:
    try:
        os.remove(_file_lock_path())
    except OSError:
        pass


def _read_state() -> dict:
    if not os.path.exists(STATE_FILE):
        return {}
    with open(STATE_FILE, "r", encoding="utf-8") as f:
        return json.load(f)


_REPLACE_MAX_ATTEMPTS = 10
_REPLACE_RETRY_DELAY_S = 0.5  # x2 à chaque tentative (backoff) — voir boucle ci-dessous


def _write_state(state: dict) -> None:
    os.makedirs(os.path.dirname(STATE_FILE), exist_ok=True)
    # Écriture atomique : on écrit dans un fichier temporaire puis on le renomme à la place du
    # fichier final (os.replace est atomique sur Linux et Windows). Évite qu'une écriture
    # interrompue (crash, kill) laisse le fichier final tronqué/invalide.
    tmp_path = STATE_FILE + f".tmp{os.getpid()}_{threading.get_ident()}"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)
    # Observé en production (2026-12-04, Windows) : os.replace() peut échouer avec
    # [WinError 5] Accès refusé même protégé par _acquire_file_lock() — un antivirus/EDR
    # scannant le fichier juste après sa création verrouille brièvement le rename. Quelques
    # tentatives avec un court délai suffisent, le fichier source/destination n'étant jamais
    # corrompu entre deux essais (os.replace n'a pas commencé à écrire la destination en cas
    # d'échec, cf. doc Python : opération atomique, échoue ou réussit entièrement).
    last_err = None
    for attempt in range(1, _REPLACE_MAX_ATTEMPTS + 1):
        try:
            os.replace(tmp_path, STATE_FILE)
            return
        except OSError as err:
            last_err = err
            if attempt < _REPLACE_MAX_ATTEMPTS:
                time.sleep(_REPLACE_RETRY_DELAY_S * (2 ** (attempt - 1)))
    raise last_err


def get_last_synced_until(shop_reference: str):
    with _LOCK:
        _acquire_file_lock()
        try:
            state = _read_state()
        finally:
            _release_file_lock()
    iso = state.get(shop_reference, {}).get("last_synced_until")
    return datetime.fromisoformat(iso) if iso else None


def set_last_synced_until(shop_reference: str, date: datetime) -> None:
    with _LOCK:
        _acquire_file_lock()
        try:
            state = _read_state()
            state.setdefault(shop_reference, {})["last_synced_until"] = date.isoformat()
            _write_state(state)
        finally:
            _release_file_lock()


def set_sync_status(shop_reference: str, status: str, error: str = None) -> None:
    """status: "ok" | "error". Appelé à la fin de CHAQUE tentative (succès ou échec), jamais
    seulement en cas de succès — sinon un magasin qui échoue en boucle garderait pour toujours
    le statut "ok" de sa dernière réussite, masquant le problème."""
    with _LOCK:
        _acquire_file_lock()
        try:
            state = _read_state()
            entry = state.setdefault(shop_reference, {})
            entry["last_sync_status"] = status
            entry["last_sync_error"] = error
            entry["last_attempt_at"] = datetime.now(timezone.utc).isoformat()
            _write_state(state)
        finally:
            _release_file_lock()


def get_failing_shops() -> list:
    """Liste des références de magasins dont la dernière tentative a échoué — pour une alerte
    ou un check de supervision externe (cron qui grep la sortie, etc.)."""
    with _LOCK:
        _acquire_file_lock()
        try:
            state = _read_state()
        finally:
            _release_file_lock()
    return [ref for ref, entry in state.items() if entry.get("last_sync_status") == "error"]


def get_chunk_progress(run_key: str):
    """run_key identifie UNE période globale à récupérer pour un magasin (ex: "035:backfill:90j"
    ou "035:sync:2026-11-17T10:00:00") — retourne l'index de la dernière tranche déjà terminée
    avec succès, ou None si cette période n'a jamais été commencée. Équivalent minimal de
    SalesBackfillChunk côté REASSORT_AUTO : permet de reprendre une grosse période interrompue
    sans tout retélécharger depuis le début (cf. run.py, fetch_chunked)."""
    with _LOCK:
        _acquire_file_lock()
        try:
            state = _read_state()
        finally:
            _release_file_lock()
    return state.get("_chunks", {}).get(run_key)


def set_chunk_progress(run_key: str, chunk_index: int) -> None:
    with _LOCK:
        _acquire_file_lock()
        try:
            state = _read_state()
            state.setdefault("_chunks", {})[run_key] = chunk_index
            _write_state(state)
        finally:
            _release_file_lock()


def clear_chunk_progress(run_key: str) -> None:
    """Appelé une fois la période ENTIÈRE terminée avec succès — la progression ne doit jamais
    s'accumuler indéfiniment pour des périodes déjà closes."""
    with _LOCK:
        _acquire_file_lock()
        try:
            state = _read_state()
            state.get("_chunks", {}).pop(run_key, None)
            _write_state(state)
        finally:
            _release_file_lock()
