"""Verrou par magasin basé sur des fichiers, pour éviter qu'une exécution de run.py/run_stock.py
ne retraite un magasin déjà en cours de traitement par une exécution précédente qui tourne
encore (cron pouvant se chevaucher — confirmé explicitement par l'utilisateur le 2026-11-22).

Partagé entre run.py (ventes) et run_stock.py (mouvements de stock) — le paramètre `prefix`
distingue leurs locks respectifs (ex: "sales_035.lock" vs "stock_035.lock") pour qu'une synchro
ventes en cours sur un magasin n'empêche jamais sa synchro stock (deux flux indépendants, même
principe que leurs fichiers sync_state.json déjà séparés).

O_CREAT | O_EXCL est atomique sur Windows comme sur Linux via Python standard : pas besoin de
fcntl/msvcrt, on ne protège pas un accès concurrent à un fichier partagé, juste une exclusion
"un magasin = un worker à la fois".

Un lock plus vieux que LOCK_MAX_AGE_MINUTES est considéré orphelin (process précédent
planté/tué sans passer par release()) et automatiquement supprimé puis réacquis — sinon un
magasin resterait ignoré indéfiniment après un crash.
"""
import os
import time

LOCK_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "locks")
LOCK_MAX_AGE_MINUTES = 120  # largement plus qu'une synchro normale d'un seul magasin


def _lock_path(shop_reference: str, prefix: str = "stock") -> str:
    return os.path.join(LOCK_DIR, f"{prefix}_{shop_reference}.lock")


def _is_stale(path: str) -> bool:
    try:
        age_seconds = time.time() - os.path.getmtime(path)
    except OSError:
        # Le fichier a disparu entre-temps (release() concurrent) — plus la peine de le traiter
        # comme périmé, l'acquisition normale va simplement réussir juste après.
        return False
    return age_seconds > LOCK_MAX_AGE_MINUTES * 60


def acquire(shop_reference: str, prefix: str = "stock") -> bool:
    """Tente de verrouiller ce magasin pour le process courant. Retourne True si acquis, False
    si un autre process le détient déjà (et n'est pas périmé). `prefix` distingue le flux
    (ventes/stock) : deux appelants avec des prefix différents ne s'empêchent jamais mutuellement
    de traiter le même magasin."""
    os.makedirs(LOCK_DIR, exist_ok=True)
    path = _lock_path(shop_reference, prefix)

    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        os.write(fd, f"{os.getpid()}\n".encode())
        os.close(fd)
        return True
    except FileExistsError:
        pass

    if not _is_stale(path):
        return False

    # Lock périmé (process précédent probablement planté/tué sans release()) : supprimé puis
    # une seule nouvelle tentative — si un autre process gagne la course au même instant, cette
    # tentative échoue normalement sur un nouvel EEXIST, pas de boucle infinie.
    try:
        os.remove(path)
    except OSError:
        pass
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        os.write(fd, f"{os.getpid()}\n".encode())
        os.close(fd)
        return True
    except FileExistsError:
        return False


def release(shop_reference: str, prefix: str = "stock") -> None:
    """Supprime le lock de ce magasin — à appeler dans un `finally`, toujours exécuté même en
    cas d'exception pendant le traitement du magasin."""
    try:
        os.remove(_lock_path(shop_reference, prefix))
    except OSError:
        pass
