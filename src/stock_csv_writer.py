"""Écrit les mouvements de stock RPOS (/api/stock_move/) en CSV, un fichier par magasin et par
exécution, TOUS types de mouvement confondus (le type est une colonne, pas un filtre).

Même format d'écriture que csv_writer.py (séparateur ';', \\r\\n, QUOTE_MINIMAL) mais colonnes
différentes — schéma confirmé via rpos_api-v3.0.16-6.pdf (p.571-574, section 3.271 api/stock_move/).
"""
import csv
import os

# Codes de mouvement RPOS -> libellé humain (identique à MOUV_STOCK/api_ventes_article.py:34-56,
# dupliqué ici volontairement pour ne pas faire dépendre src/ de MOUV_STOCK/).
STOCK_MOVE_TYPES = {
    1: 'Vente',
    2: 'Arrivage',
    0: 'Défaut',
    3: 'Déstockage',
    5: 'Annulation',
    6: 'Dégustation gratuite',
    7: 'Dégustation payante',
    8: 'Cadeau client',
    9: 'Remplacement article défectueux',
    10: 'Casse',
    11: 'Article abîmé',
    12: 'Article volé',
    13: 'Casse livraison',
    14: 'Démonstration',
    16: 'Retour entrepôt',
    17: 'S.A.V.',
    21: 'Régularisation',
    25: 'Frais généraux',
    26: 'Inventaire manuel',
    27: 'Arrivage manuel',
    28: 'Cession inter-rayon',
}

HEADER = [
    "EAN", "Libellé produit", "Type de mouvement (code)", "Type de mouvement",
    "quantité", "quantité avant mouvement", "date", "commentaire",
]


def _format_date(iso_date) -> str:
    # RPOS renvoie "2026-11-17T10:23:00" -> format export natif attendu "2026-11-17 10:23:00"
    return str(iso_date).replace("T", " ") if iso_date is not None else ""


def _row_to_cells(row: dict) -> list:
    move_type = row.get("stock_move_type")
    return [
        row.get("product_ean"),
        row.get("product_label_1"),
        move_type,
        STOCK_MOVE_TYPES.get(move_type, "Inconnu"),
        row.get("quantity"),
        row.get("previous_quantity"),
        _format_date(row.get("date")),
        row.get("comment"),
    ]


def write_rows(file_path: str, rows: list, append: bool = False) -> None:
    """Écrit (ou ajoute à) un fichier CSV pour un magasin donné.

    append=True pour cumuler plusieurs pages dans le même fichier sans tout garder en mémoire
    côté appelant.
    """
    needs_header = not append or not os.path.exists(file_path)
    mode = "a" if append else "w"
    os.makedirs(os.path.dirname(file_path), exist_ok=True)
    with open(file_path, mode, newline="", encoding="utf-8") as f:
        writer = csv.writer(f, delimiter=";", quoting=csv.QUOTE_MINIMAL, lineterminator="\r\n")
        if needs_header:
            writer.writerow(HEADER)
        for row in rows:
            writer.writerow(_row_to_cells(row))
