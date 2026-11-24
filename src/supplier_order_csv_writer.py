"""Écrit les commandes fournisseur RPOS en CSV — DEUX fichiers séparés par magasin et par
exécution, miroir exact des deux tables SQL (supplier_order_asten_2026/
supplier_order_line_asten_2026, cf. supplier_order_db_writer.py) : un pour les en-têtes de
commande (/api/supplier_order/), un pour les lignes d'article commandées
(/api/supplier_order_line/) — jamais fusionnés (même décision que pour delivery/delivery_line
le 2026-11-23).

Même format d'écriture que csv_writer.py/stock_csv_writer.py/delivery_csv_writer.py (séparateur
';', \\r\\n, QUOTE_MINIMAL). Champs confirmés par un appel réel le 2026-11-24 (magasin 035,
src/diag_supplier_order_fields.py) : ni supplier_order ni supplier_order_line n'ont de champ
shop dans la réponse RPOS (contrairement à delivery.shop) — le numéro magasin vient de la
requête elle-même (shop_reference connu de l'appelant), même situation que stock_move.
"""
import csv
import os

SUPPLIER_ORDER_HEADER = [
    "numéro magasin", "n° commande", "référence externe", "date", "date validation",
    "date livraison prévue", "statut", "créé par", "validé par", "fournisseur",
    "code fournisseur", "id commande",
]

SUPPLIER_ORDER_LINE_HEADER = [
    "id commande", "n° commande", "EAN", "libellé produit", "livré",
    "quantité commandée", "quantité livrée", "quantité restant à livrer", "prix vente",
    "prix achat T.T.C.", "prix achat produit", "prix achat H.T.",
    "valorisation H.T.", "valorisation T.T.C.", "id ligne",
]


def _format_date(iso_date) -> str:
    if iso_date is None or iso_date == "":
        return ""
    return str(iso_date).split(".")[0].replace("T", " ")


def _supplier_order_row_to_cells(row: dict, shop_reference: str) -> list:
    supplier = row.get("supplier") or {}
    return [
        shop_reference,
        row.get("reference"),
        row.get("external_reference"),
        _format_date(row.get("date")),
        _format_date(row.get("validation_date")),
        _format_date(row.get("delivery_date")),
        row.get("status_display"),
        row.get("created_by"),
        row.get("validated_by"),
        supplier.get("name"),
        supplier.get("code"),
        row.get("id"),
    ]


def _supplier_order_line_row_to_cells(row: dict) -> list:
    order = row.get("order") or {}
    return [
        order.get("id"),
        order.get("reference"),
        row.get("ean"),
        row.get("label_1"),
        row.get("is_delivered"),
        row.get("quantity"),
        row.get("delivered_quantity"),
        row.get("quantity_to_be_delivered"),
        row.get("selling_price"),
        row.get("buying_price_incl_tax"),
        row.get("product_buying_price"),
        row.get("buying_price_excl_tax"),
        row.get("valorisation"),
        row.get("valorisation_incl_tax"),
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


def write_supplier_order_rows(file_path: str, rows: list, shop_reference: str, append: bool = False) -> None:
    """Écrit (ou ajoute à) le fichier CSV des en-têtes de commande fournisseur pour un magasin."""
    _write(file_path, rows, SUPPLIER_ORDER_HEADER, lambda r: _supplier_order_row_to_cells(r, shop_reference), append)


def write_supplier_order_line_rows(file_path: str, rows: list, append: bool = False) -> None:
    """Écrit (ou ajoute à) le fichier CSV des lignes d'article commandées."""
    _write(file_path, rows, SUPPLIER_ORDER_LINE_HEADER, _supplier_order_line_row_to_cells, append)
