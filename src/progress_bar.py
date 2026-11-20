"""Barre de progression textuelle en ligne (écrase la ligne précédente avec \\r, pas de
nouvelle ligne à chaque mise à jour) — demande explicite du 2026-11-17 : "je veux un truc ou je
vois la barre de progression".

Toujours affichée, même si stdout n'est pas détecté comme un vrai terminal (isatty()) : Git
Bash/MSYS2 sur Windows peut renvoyer isatty()=False même en usage interactif normal (rencontré en
conditions réelles le 2026-11-20, PROBIDEVETL02 — aucune barre jamais affichée malgré un terminal
Git Bash bien interactif), ce qui masquait toute progression, y compris l'absence de blocage
réel. En cron/sortie redirigée vers un fichier, ça produit des lignes \\r dans le fichier de log
— accepté comme compromis pour ne jamais masquer silencieusement la progression ailleurs.
"""
import sys

BAR_WIDTH = 30


def is_interactive() -> bool:
    """Conservée pour compatibilité (tests, éventuel futur usage) — n'est plus utilisée pour
    décider d'afficher ou non la barre, cf. docstring du module."""
    try:
        return sys.stdout.isatty()
    except Exception:
        return False


def render(current: int, total: int, prefix: str = "") -> None:
    """Affiche/actualise une barre de progression sur la ligne courante du terminal.
    total<=0 affiche juste le compteur brut, sans barre ni pourcentage (total inconnu)."""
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
    n'écrase pas la barre finale."""
    sys.stdout.write("\n")
    sys.stdout.flush()
