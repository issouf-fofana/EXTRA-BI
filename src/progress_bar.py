"""Barre de progression textuelle en ligne (écrase la ligne précédente avec \\r, pas de
nouvelle ligne à chaque mise à jour) — demande explicite du 2026-11-17 : "je veux un truc ou je
vois la barre de progression". Affichée uniquement si stdout est un vrai terminal (isatty) :
redirigée vers un fichier de log (cron), elle produirait des milliers de lignes \\r illisibles,
donc désactivée automatiquement dans ce cas — cf. is_interactive().
"""
import sys

BAR_WIDTH = 30


def is_interactive() -> bool:
    try:
        return sys.stdout.isatty()
    except Exception:
        return False


def render(current: int, total: int, prefix: str = "") -> None:
    """Affiche/actualise une barre de progression sur la ligne courante du terminal.
    Ne fait rien si stdout n'est pas un terminal (cron, pipe vers un fichier) — cf. module docstring.
    total<=0 affiche juste le compteur brut, sans barre ni pourcentage (total inconnu)."""
    if not is_interactive():
        return

    if total and total > 0:
        ratio = min(current / total, 1.0)
        filled = int(BAR_WIDTH * ratio)
        bar = "█" * filled + "░" * (BAR_WIDTH - filled)
        pct = int(ratio * 100)
        line = f"\r{prefix}[{bar}] {pct:3d}% ({current}/{total})"
    else:
        line = f"\r{prefix}{current} ligne(s) récupérée(s)..."

    sys.stdout.write(line.ljust(100))
    sys.stdout.flush()


def finish() -> None:
    """Termine la barre en cours : passe à la ligne suivante pour que le prochain print()
    n'écrase pas la barre finale. Ne fait rien si stdout n'est pas un terminal."""
    if is_interactive():
        sys.stdout.write("\n")
        sys.stdout.flush()
