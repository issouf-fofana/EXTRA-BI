#!/usr/bin/env python3
"""Outil de diagnostic ponctuel : affiche le JSON BRUT renvoyé par RPOS pour /api/stock_move/
(un magasin, une petite fenêtre de temps), afin de découvrir tous les champs réellement
disponibles — stock_csv_writer.py n'utilise qu'une liste de champs confirmée une seule fois le
2026-11-17, jamais vérifiée exhaustivement comme pour /api/product_line/ (ventes).

Lecture seule, n'écrit aucun fichier ni n'insère rien en base. À supprimer une fois le
diagnostic terminé (même principe que src/diag_fields.py, déjà supprimé après son usage).

Usage :
  python src/diag_stock_fields.py <shop_reference> [JJ-MM-AAAA]
"""
import json
import os
import sys
from datetime import datetime, timedelta, timezone

from dotenv import load_dotenv

sys.path.insert(0, os.path.dirname(__file__))
BASE_DIR = os.path.join(os.path.dirname(__file__), "..")
load_dotenv(os.path.join(BASE_DIR, ".env"))

from rpos_client import fetch_stock_move_page
from shops import load_shops, ensure_shop_id
import chunked_sync


def main():
    if len(sys.argv) < 2:
        print("Usage : python src/diag_stock_fields.py <shop_reference> [JJ-MM-AAAA]", file=sys.stderr)
        sys.exit(1)

    shop_reference = sys.argv[1]
    shops = load_shops(BASE_DIR)
    shop = next((s for s in shops if s["shop_reference"] == shop_reference), None)
    if shop is None:
        print(f"Magasin {shop_reference!r} introuvable dans shops.json", file=sys.stderr)
        sys.exit(1)
    shop = ensure_shop_id(shop)

    if len(sys.argv) >= 3:
        day = datetime.strptime(sys.argv[2], "%d-%m-%Y").date()
    else:
        day = (datetime.now(timezone.utc) - timedelta(days=1)).date()
    date_start, date_end = chunked_sync.day_bounds(day)

    print(f"Appel RPOS /api/stock_move/ pour {shop_reference} du {date_start} au {date_end}...\n", file=sys.stderr)
    data = fetch_stock_move_page(shop, date_start, date_end, page=1, page_size=20)
    results = data.get("results", [])
    print(f"count annoncé par RPOS : {data.get('count')}", file=sys.stderr)
    print(f"{len(results)} ligne(s) reçue(s) sur cette page\n", file=sys.stderr)

    if not results:
        print("Aucune ligne sur cette période/magasin — essaie un autre jour ou magasin.", file=sys.stderr)
        sys.exit(0)

    print("--- Première ligne, JSON brut complet ---")
    print(json.dumps(results[0], indent=2, ensure_ascii=False))
    print("\n--- Clés présentes sur toutes les lignes de cette page ---")
    all_keys = set()
    for row in results:
        all_keys.update(row.keys())
    print(sorted(all_keys))


if __name__ == "__main__":
    main()
