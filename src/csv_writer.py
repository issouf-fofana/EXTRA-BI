"""Écrit les lignes de vente RPOS au même format CSV que l'export natif RPOS, pour être
directement réimportable dans REASSORT_AUTO sans adaptation (voir salesFileService.js côté
REASSORT_AUTO : séparateur ';', colonnes EAN/Libellé/quantité/CA HT/CA TTC/date avec espace).
"""
import csv
import os

HEADER = ["EAN", "Libellé produit", "quantité vendue", "CA H.T.", "CA T.T.C.", "date"]


def _format_date(iso_date: str) -> str:
    # RPOS renvoie "2026-11-17T10:23:00" -> format export natif attendu "2026-11-17 10:23:00"
    return str(iso_date).replace("T", " ")


def _row_to_cells(row: dict) -> list:
    return [
        row.get("ean"),
        row.get("label_1"),
        row.get("quantity"),
        row.get("total_excl_tax"),
        row.get("total_incl_tax"),
        _format_date(row.get("date")),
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
