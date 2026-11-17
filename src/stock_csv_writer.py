"""Écrit les mouvements de stock RPOS (/api/stock_move/) en CSV, un fichier par magasin et par
exécution, TOUS types de mouvement confondus (le type est une colonne, pas un filtre).

Même format d'écriture que csv_writer.py (séparateur ';', \\r\\n, QUOTE_MINIMAL) mais colonnes
différentes. Champs confirmés par un appel réel à /api/stock_move/ (serveur pos4, 2026-11-17) :
l'API renvoie déjà stock_move_type_label (ex: "Vente"), pas besoin de dupliquer le dictionnaire
STOCK_MOVE_TYPES côté client. Champs réels : id, date, stock_move_type, stock_move_type_label,
quantity, previous_quantity, product_id, product_ean, product_label_1, selling_price,
buying_price_excl_tax, product_variant_ean, production_batch_number, end_of_life_product_ean,
receipt_gs1_128 (le champ "comment" documenté dans le PDF API n'apparaissait pas dans
l'échantillon observé — probablement vide/absent selon le type de mouvement, géré via .get()).
"""
import csv
import os

HEADER = [
    "EAN", "Libellé produit", "Type de mouvement (code)", "Type de mouvement",
    "quantité", "quantité avant mouvement", "date", "prix de vente", "commentaire",
]


def _format_date(iso_date) -> str:
    # RPOS renvoie "2026-11-17T10:23:00.278425" -> format export natif "2026-11-17 10:23:00"
    if iso_date is None:
        return ""
    return str(iso_date).split(".")[0].replace("T", " ")


def _row_to_cells(row: dict) -> list:
    return [
        row.get("product_ean"),
        row.get("product_label_1"),
        row.get("stock_move_type"),
        row.get("stock_move_type_label"),
        row.get("quantity"),
        row.get("previous_quantity"),
        _format_date(row.get("date")),
        row.get("selling_price"),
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
