"""Écrit les lignes de vente RPOS en CSV, format complet (toutes les colonnes demandées par
l'utilisateur le 2026-11-19 : numéro magasin, caisse, ticket, département, caissier, vendeur,
EAN, prix, TVA, remises, motif, carte de fidélité...).

Remplace l'ancien format à 6 colonnes (compatible export natif RPOS réimporté tel quel par
REASSORT_AUTO) — changement de format assumé par l'utilisateur, qui gère séparément la
compatibilité avec cet autre système si besoin.
"""
import csv
import os

HEADER = [
    "numéro magasin", "caisse", "n° ticket", "série ticket", "id ticket", "date",
    "code département", "nom département", "caissier", "code caissier",
    "vendeur", "code vendeur", "EAN", "EAN D.L.V. / variante / N° de lot", "EAN saisi",
    "prix d'origine", "prix forcé", "quantité vendue", "CA T.T.C.", "CA H.T.",
    "total T.V.A.", "taux T.V.A.", "remises", "Libellé produit", "carte de fidélité", "motif",
]


def _format_date(iso_date) -> str:
    if not iso_date:
        return ""
    # RPOS renvoie "2026-11-17T10:23:00" -> format export natif attendu "2026-11-17 10:23:00"
    return str(iso_date).replace("T", " ")


def _receipt_fields(row: dict) -> tuple:
    receipt = row.get("receipt")
    if isinstance(receipt, dict):
        return receipt.get("nb"), receipt.get("series"), receipt.get("id")
    return receipt, None, None


def _department_fields(row: dict) -> tuple:
    department = row.get("department")
    if isinstance(department, dict):
        return department.get("code"), department.get("name")
    return None, None


def _row_to_cells(row: dict, shop_reference: str, receipt_info: dict = None) -> list:
    """`receipt_info`, si fourni, vient de /api/receipt/ (caisse/caissier/carte de fidélité —
    absents de /api/product_line/, cf. rpos_client.fetch_receipt_info) ; None si non récupéré
    (ces colonnes restent vides plutôt que de faire planter l'export)."""
    receipt_info = receipt_info or {}
    ticket_number, ticket_series, ticket_id = _receipt_fields(row)
    dept_code, dept_name = _department_fields(row)

    pos = receipt_info.get("pos") or {}
    cashier = receipt_info.get("cashier") or {}
    caisse = pos.get("code")
    cashier_name = cashier.get("name")
    cashier_code = cashier.get("code")
    loyalty_card = receipt_info.get("loyalty_card_number")

    return [
        shop_reference,
        caisse,
        ticket_number,
        ticket_series,
        ticket_id,
        _format_date(row.get("date")),
        dept_code,
        dept_name,
        cashier_name,
        cashier_code,
        cashier_name,   # vendeur : RPOS n'expose pas de champ "seller" distinct peuplé,
        cashier_code,   # on duplique le caissier faute de mieux (décision utilisateur 2026-11-19)
        row.get("ean"),
        row.get("serial_number"),
        row.get("input_ean"),
        row.get("original_price"),
        row.get("forced_price"),
        row.get("quantity"),
        row.get("total_incl_tax"),
        row.get("total_excl_tax"),
        row.get("total_vat"),
        row.get("vat_rate"),
        row.get("discount"),
        row.get("label_1"),
        loyalty_card,
        row.get("motive_text"),
    ]


def write_rows(file_path: str, rows: list, shop_reference: str = "", receipt_info_by_id: dict = None, append: bool = False) -> None:
    """Écrit (ou ajoute à) un fichier CSV pour un magasin donné.

    receipt_info_by_id : dict optionnel {ticket_id: receipt_info} (cf. rpos_client.fetch_receipt_info)
    pour remplir caisse/caissier/carte de fidélité — absent ou ticket manquant -> colonnes vides.
    append=True pour cumuler plusieurs pages dans le même fichier sans tout garder en mémoire
    côté appelant.
    """
    receipt_info_by_id = receipt_info_by_id or {}
    needs_header = not append or not os.path.exists(file_path)
    mode = "a" if append else "w"
    os.makedirs(os.path.dirname(file_path), exist_ok=True)
    with open(file_path, mode, newline="", encoding="utf-8") as f:
        writer = csv.writer(f, delimiter=";", quoting=csv.QUOTE_MINIMAL, lineterminator="\r\n")
        if needs_header:
            writer.writerow(HEADER)
        for row in rows:
            _nb, _series, ticket_id = _receipt_fields(row)
            receipt_info = receipt_info_by_id.get(ticket_id)
            writer.writerow(_row_to_cells(row, shop_reference, receipt_info))
