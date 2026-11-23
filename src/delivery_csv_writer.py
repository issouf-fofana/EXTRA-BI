"""Écrit les réceptions de commande fournisseur RPOS en CSV — DEUX fichiers séparés par magasin
et par exécution, miroir exact des deux tables SQL (delivery_asten_2026/delivery_line_asten_2026,
cf. delivery_db_writer.py) : un pour les en-têtes de réception (/api/delivery/), un pour les
lignes d'article reçues (/api/delivery_line/) — jamais fusionnés (décision explicite de
l'utilisateur le 2026-11-23).

Même format d'écriture que csv_writer.py/stock_csv_writer.py (séparateur ';', \\r\\n,
QUOTE_MINIMAL). Champs confirmés par un appel réel le 2026-11-23 (magasin 035,
src/diag_delivery_fields.py) : delivery.shop/supplier/order sont des objets imbriqués complets
(pas besoin d'appel API supplémentaire), delivery_line.delivery contient déjà l'id du parent.
"""
import csv
import os
import re

DELIVERY_HEADER = [
    "numéro magasin", "nom magasin", "n° bon livraison", "nom réception", "date",
    "date validation", "validé", "créé par", "validé par", "statut commande",
    "quantité totale", "montant total H.T.", "fournisseur", "code fournisseur",
    "n° commande", "nom commande", "date commande", "id réception",
]

DELIVERY_LINE_HEADER = [
    "id réception", "n° bon livraison", "EAN", "libellé produit", "département produit",
    "quantité commandée", "quantité livrée", "quantité retournée", "prix vente",
    "prix achat T.T.C.", "prix achat produit", "prix achat H.T.",
    "valorisation H.T.", "valorisation T.T.C.", "id ligne",
]

# delivery_line.delivery ne contient que {id, name, date} (confirmé par appel réel le
# 2026-11-23) — PAS de delivery_number séparé comme sur /api/delivery/. Le numéro de BL est
# noyé dans name (ex: "Réception (B.L. : 1200124158)"), format constant observé sur plusieurs
# magasins/réceptions. Extrait pour affichage lisible dans delivery_line_asten_2026, demandé par
# l'utilisateur le 2026-11-23 (l'UUID [id réception] seul n'est pas exploitable visuellement).
_BL_NUMBER_RE = re.compile(r"B\.L\.\s*:\s*(\S+)\)?")


def _bl_number_from_delivery_name(name) -> str:
    if not name:
        return None
    match = _BL_NUMBER_RE.search(name)
    return match.group(1).rstrip(")") if match else None


def _format_date(iso_date) -> str:
    if iso_date is None or iso_date == "":
        return ""
    return str(iso_date).split(".")[0].replace("T", " ")


def _order_status_label(order_status) -> str:
    """order_status est normalement un objet {value, display_name} (ex: {"value": 5,
    "display_name": "complète"}), mais RPOS le renvoie parfois comme une simple chaîne (le
    libellé directement, ex: "complète") — confirmé en production le 2026-11-23, cause de
    "'str' object has no attribute 'get'" sur TOUS les magasins dès la première page, donc pas
    un symptôme de surcharge RPOS comme supposé précédemment, mais une variation de format
    toujours possible pour ce champ précis."""
    if isinstance(order_status, dict):
        return order_status.get("display_name")
    return order_status


def _delivery_row_to_cells(row: dict, shop_reference: str) -> list:
    shop = row.get("shop") or {}
    supplier = row.get("supplier") or {}
    order = row.get("order") or {}
    return [
        shop_reference,
        shop.get("name"),
        row.get("delivery_number"),
        row.get("name"),
        _format_date(row.get("date")),
        _format_date(row.get("validation_date")),
        row.get("validated"),
        row.get("created_by"),
        row.get("validated_by"),
        _order_status_label(row.get("order_status")),
        row.get("total_quantity"),
        row.get("total_buying_price_excl_tax_perf"),
        supplier.get("name"),
        supplier.get("code"),
        order.get("reference"),
        order.get("name"),
        _format_date(order.get("date")),
        row.get("id"),
    ]


def _delivery_line_row_to_cells(row: dict) -> list:
    product = row.get("product") or {}
    delivery = row.get("delivery") or {}
    return [
        delivery.get("id"),
        _bl_number_from_delivery_name(delivery.get("name")),
        row.get("ean"),
        row.get("label_1"),
        product.get("department"),
        row.get("ordered_quantity"),
        row.get("quantity"),
        row.get("returned_quantity"),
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


def write_delivery_rows(file_path: str, rows: list, shop_reference: str, append: bool = False) -> None:
    """Écrit (ou ajoute à) le fichier CSV des en-têtes de réception pour un magasin donné."""
    _write(file_path, rows, DELIVERY_HEADER, lambda r: _delivery_row_to_cells(r, shop_reference), append)


def write_delivery_line_rows(file_path: str, rows: list, append: bool = False) -> None:
    """Écrit (ou ajoute à) le fichier CSV des lignes d'article reçues pour un magasin donné."""
    _write(file_path, rows, DELIVERY_LINE_HEADER, _delivery_line_row_to_cells, append)
