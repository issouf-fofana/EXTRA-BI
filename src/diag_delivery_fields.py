#!/usr/bin/env python3
"""Outil de diagnostic ponctuel : affiche le JSON BRUT renvoyé par RPOS pour /api/delivery/ et
/api/delivery_line/ (réceptions de commande fournisseur), pour découvrir le format exact des
champs avant d'implémenter run_delivery.py — notamment si delivery.delivery_lines est un objet
nested complet ou juste une liste d'UUIDs, et si delivery.shop/supplier sont imbriqués ou de
simples UUIDs (comme receipt.cashier pour les ventes, cf. src/diag_fields.py déjà utilisé).

Lecture seule, n'écrit aucun fichier ni n'insère rien en base. À supprimer une fois le
diagnostic terminé (même principe que les autres outils diag_*.py déjà supprimés après usage).

Usage :
  python src/diag_delivery_fields.py <shop_reference>
"""
import json
import os
import sys

from dotenv import load_dotenv

sys.path.insert(0, os.path.dirname(__file__))
BASE_DIR = os.path.join(os.path.dirname(__file__), "..")
load_dotenv(os.path.join(BASE_DIR, ".env"))

from rpos_client import _rpos_get
from shops import load_shops, ensure_shop_id


def main():
    if len(sys.argv) < 2:
        print("Usage : python src/diag_delivery_fields.py <shop_reference>", file=sys.stderr)
        sys.exit(1)

    shop_reference = sys.argv[1]
    shops = load_shops(BASE_DIR)
    shop = next((s for s in shops if s["shop_reference"] == shop_reference), None)
    if shop is None:
        print(f"Magasin {shop_reference!r} introuvable dans shops.json", file=sys.stderr)
        sys.exit(1)
    shop = ensure_shop_id(shop)

    for path in ("/api/delivery/", "/api/delivery_line/"):
        print(f"\n=== {path} ===", file=sys.stderr)
        try:
            data = _rpos_get(shop, path, {"shop": shop["shop_id"], "page_size": 3})
        except Exception as err:
            print(f"ERREUR : {err}", file=sys.stderr)
            continue

        print(f"count annoncé : {data.get('count')}", file=sys.stderr)
        results = data.get("results", [])
        print(f"{len(results)} ligne(s) reçue(s)\n", file=sys.stderr)
        if not results:
            print("Aucune ligne — essaie un autre magasin.", file=sys.stderr)
            continue

        print(f"--- {path} : première ligne, JSON brut complet ---")
        print(json.dumps(results[0], indent=2, ensure_ascii=False))
        all_keys = set()
        for row in results:
            all_keys.update(row.keys())
        print(f"\n--- {path} : clés présentes sur toutes les lignes ---")
        print(sorted(all_keys))


if __name__ == "__main__":
    main()
