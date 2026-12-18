"""Écrit le référentiel magasins RPOS (/api/shop/) en CSV — un seul fichier par magasin et par
exécution, miroir de shop_asten_2026 (cf. shop_db_writer.py).

Même format d'écriture que csv_writer.py/stock_csv_writer.py/delivery_csv_writer.py (séparateur
';', \\r\\n, QUOTE_MINIMAL). Champs confirmés par appel réel le 2026-12-18 (magasin 035,
/api/shop/) : country/preferred_supplier sont des objets imbriqués complets (pas besoin d'appel
API supplémentaire).
"""
import csv
import os

SHOP_HEADER = [
    "numéro magasin", "nom magasin", "nom affiché", "formation", "entrepôt",
    "réception entrepôt", "adresse 1", "adresse 2", "adresse 3", "code postal", "ville",
    "code pays", "nom pays", "indicatif téléphone", "téléphone 1", "téléphone 2", "fax",
    "email", "email expéditeur", "url", "raison sociale", "société", "n° TVA", "n° SIRET",
    "n° SIREN", "code APE", "capital", "code fournisseur préféré", "nom fournisseur préféré",
    "heure début journée", "créé le", "modifié le", "id magasin",
]


def _format_date(iso_date) -> str:
    if iso_date is None or iso_date == "":
        return ""
    return str(iso_date).split(".")[0].replace("T", " ")


def _shop_row_to_cells(row: dict, shop_reference: str) -> list:
    country = row.get("country") or {}
    preferred_supplier = row.get("preferred_supplier") or {}
    return [
        shop_reference,
        row.get("name"),
        row.get("displayed_name"),
        row.get("training"),
        row.get("is_warehouse"),
        row.get("warehouse_reception"),
        row.get("address_1"),
        row.get("address_2"),
        row.get("address_3"),
        row.get("postal_code"),
        row.get("city"),
        country.get("value"),
        country.get("display_name"),
        row.get("phone_prefix"),
        row.get("phone_1"),
        row.get("phone_2"),
        row.get("fax"),
        row.get("email"),
        row.get("from_email"),
        row.get("url"),
        row.get("company_name"),
        row.get("company"),
        row.get("vat_number"),
        row.get("siret_number"),
        row.get("siren_number"),
        row.get("ape_code"),
        row.get("capital"),
        preferred_supplier.get("code"),
        preferred_supplier.get("name"),
        row.get("day_start_time"),
        _format_date(row.get("created_at")),
        _format_date(row.get("updated_at")),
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


def write_shop_rows(file_path: str, rows: list, shop_reference: str, append: bool = False) -> None:
    """Écrit (ou ajoute à) le fichier CSV de la fiche magasin pour un magasin donné."""
    _write(file_path, rows, SHOP_HEADER, lambda r: _shop_row_to_cells(r, shop_reference), append)
