"""Copie les fichiers CSV produits vers une destination externe (ex: partage SMB déjà monté sur
le serveur, comme smb://10.0.70.169/share/FOFANA monté manuellement sur /mnt/fofana — montage
fait côté système, pas par ce projet, même principe que REASSORT_AUTO : demande explicite du
2026-11-17 "non laisse le monte va etre fait sur server direct on va mette jsute le chemain sur
le .env"). La destination est configurable via EXPORT_DEST_DIR dans .env, et peut être changée à
tout moment sans toucher au code — si elle est absente/vide, aucune copie n'est faite (les CSV
restent uniquement dans OUTPUT_DIR, comme avant).
"""
import os
import shutil


def _dest_dir() -> str:
    # Lu à CHAQUE appel, jamais figé à l'import du module — ce fichier est importé avant que
    # run.py n'ait appelé load_dotenv() (.env), et la valeur doit aussi pouvoir changer "à tout
    # moment" sans redémarrer de processus long-vivant (demande explicite du 2026-11-17 : "je
    # peux change a tout moment").
    return os.environ.get("EXPORT_DEST_DIR", "").strip()


def is_configured() -> bool:
    return bool(_dest_dir())


def copy_to_destination(file_path: str) -> str:
    """Copie file_path vers EXPORT_DEST_DIR (même nom de fichier). Ne fait rien si
    EXPORT_DEST_DIR n'est pas configuré. Lève une exception si la destination n'est pas
    accessible (ex: partage SMB pas monté) — un échec de copie ne doit jamais être silencieux,
    sinon un fichier croirait avoir été transféré alors qu'il n'a jamais quitté OUTPUT_DIR.
    Retourne le chemin de destination si une copie a eu lieu, sinon None.
    """
    dest_dir = _dest_dir()
    if not dest_dir:
        return None
    if not os.path.isdir(dest_dir):
        raise RuntimeError(
            f"EXPORT_DEST_DIR={dest_dir!r} n'est pas un dossier accessible — vérifiez que le "
            "partage est bien monté sur le serveur avant de relancer."
        )
    dest_path = os.path.join(dest_dir, os.path.basename(file_path))
    shutil.copy2(file_path, dest_path)
    return dest_path
