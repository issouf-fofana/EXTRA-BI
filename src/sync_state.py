"""État de synchro persisté en fichier JSON local (pas de base de données dans ce projet
autonome) — une entrée par magasin, "last_synced_until" = borne haute de la dernière période
déjà récupérée, "last_sync_status"/"last_sync_error" = équivalent du modèle Prisma
SalesSyncState côté REASSORT_AUTO (lastSyncStatus/lastSyncError), pour qu'un échec soit visible
sans fouiller les logs.
"""
import json
import os
import threading
from datetime import datetime, timezone

STATE_FILE = os.environ.get(
    "SYNC_STATE_FILE",
    os.path.join(os.path.dirname(__file__), "..", "data", "sync_state.json"),
)

# Protège lecture+écriture du fichier d'état : plusieurs magasins sont traités en parallèle
# (ThreadPoolExecutor dans run.py/run_stock.py/run_delivery.py) et chaque fonction ci-dessous
# fait un cycle read-modify-write non atomique. Sans ce verrou, deux threads qui écrivent en
# même temps peuvent entrelacer leurs écritures et produire un JSON corrompu (déjà observé en
# production : "Extra data: line 25 column 2").
_LOCK = threading.Lock()


def _read_state() -> dict:
    if not os.path.exists(STATE_FILE):
        return {}
    with open(STATE_FILE, "r", encoding="utf-8") as f:
        return json.load(f)


def _write_state(state: dict) -> None:
    os.makedirs(os.path.dirname(STATE_FILE), exist_ok=True)
    # Écriture atomique : on écrit dans un fichier temporaire puis on le renomme à la place du
    # fichier final (os.replace est atomique sur Linux et Windows). Évite qu'une écriture
    # interrompue (crash, kill) laisse le fichier final tronqué/invalide.
    tmp_path = STATE_FILE + f".tmp{os.getpid()}"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)
    os.replace(tmp_path, STATE_FILE)


def get_last_synced_until(shop_reference: str):
    with _LOCK:
        state = _read_state()
    iso = state.get(shop_reference, {}).get("last_synced_until")
    return datetime.fromisoformat(iso) if iso else None


def set_last_synced_until(shop_reference: str, date: datetime) -> None:
    with _LOCK:
        state = _read_state()
        state.setdefault(shop_reference, {})["last_synced_until"] = date.isoformat()
        _write_state(state)


def set_sync_status(shop_reference: str, status: str, error: str = None) -> None:
    """status: "ok" | "error". Appelé à la fin de CHAQUE tentative (succès ou échec), jamais
    seulement en cas de succès — sinon un magasin qui échoue en boucle garderait pour toujours
    le statut "ok" de sa dernière réussite, masquant le problème."""
    with _LOCK:
        state = _read_state()
        entry = state.setdefault(shop_reference, {})
        entry["last_sync_status"] = status
        entry["last_sync_error"] = error
        entry["last_attempt_at"] = datetime.now(timezone.utc).isoformat()
        _write_state(state)


def get_failing_shops() -> list:
    """Liste des références de magasins dont la dernière tentative a échoué — pour une alerte
    ou un check de supervision externe (cron qui grep la sortie, etc.)."""
    with _LOCK:
        state = _read_state()
    return [ref for ref, entry in state.items() if entry.get("last_sync_status") == "error"]


def get_chunk_progress(run_key: str):
    """run_key identifie UNE période globale à récupérer pour un magasin (ex: "035:backfill:90j"
    ou "035:sync:2026-11-17T10:00:00") — retourne l'index de la dernière tranche déjà terminée
    avec succès, ou None si cette période n'a jamais été commencée. Équivalent minimal de
    SalesBackfillChunk côté REASSORT_AUTO : permet de reprendre une grosse période interrompue
    sans tout retélécharger depuis le début (cf. run.py, fetch_chunked)."""
    with _LOCK:
        state = _read_state()
    return state.get("_chunks", {}).get(run_key)


def set_chunk_progress(run_key: str, chunk_index: int) -> None:
    with _LOCK:
        state = _read_state()
        state.setdefault("_chunks", {})[run_key] = chunk_index
        _write_state(state)


def clear_chunk_progress(run_key: str) -> None:
    """Appelé une fois la période ENTIÈRE terminée avec succès — la progression ne doit jamais
    s'accumuler indéfiniment pour des périodes déjà closes."""
    with _LOCK:
        state = _read_state()
        state.get("_chunks", {}).pop(run_key, None)
        _write_state(state)
