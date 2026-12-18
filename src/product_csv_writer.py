"""Écrit le référentiel articles (+ stock par magasin) RPOS en CSV — un seul fichier par magasin
et par exécution, miroir de product_asten_2026 (cf. product_db_writer.py).

Même format d'écriture que csv_writer.py/stock_csv_writer.py/delivery_csv_writer.py (séparateur
';', \\r\\n, QUOTE_MINIMAL). Champs confirmés par appel réel le 2026-12-18 (magasin 035,
/api/product/) : department est un objet imbriqué complet (nom directement présent, pas besoin
d'appel API supplémentaire).
"""
import csv
import os

PRODUCT_HEADER = [
    "numéro magasin", "nom magasin", "code article", "désignation", "stock",
    "prix enseigne", "prix magasin", "classification", "bloqué", "id article",
]


def _product_row_to_cells(row: dict, shop_reference: str, shop_name: str) -> list:
    department = row.get("department") or {}
    return [
        shop_reference,
        shop_name,
        row.get("ean"),
        row.get("label_1"),
        row.get("stock"),
        row.get("global_price"),
        row.get("shop_price"),
        department.get("name"),
        row.get("blocked"),
        row.get("id"),
    ]


def _write(file_path: str, rows: list, header: list, row_to_cells, append: bool) -> None:
    needs_header = not append or not os.path.exists(file_path)
    mode = "a" if append else "w"
    os.makedirs(os.path.dirname(file_path), exist_ok=True)
    with open(file_path, mode, newline="", encoding="utf-8") as f:
        writer = csv.writer(f, delimiter=";", quoting=csv.QUOTE_MINIMAL, lineterminator="\r\n")
        if needs_header:
            writer.writerow(header)
        for row in rows:
            writer.writerow(row_to_cells(row))


def write_product_rows(file_path: str, rows: list, shop_reference: str, shop_name: str, append: bool = False) -> None:
    """Écrit (ou ajoute à) le fichier CSV des articles pour un magasin donné."""
    _write(file_path, rows, PRODUCT_HEADER, lambda r: _product_row_to_cells(r, shop_reference, shop_name), append)
