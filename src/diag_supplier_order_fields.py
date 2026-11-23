#!/usr/bin/env python3
"""Outil de diagnostic ponctuel : affiche le JSON BRUT renvoyé par RPOS pour /api/supplier_order/
et /api/supplier_order_line/ (un magasin, quelques lignes), pour découvrir la vraie forme des
champs avant d'écrire run_supplier_order.py (même principe que diag_delivery_fields.py, déjà
supprimé après son usage pour delivery/delivery_line).

Vérifie aussi, pour supplier_order_line, si le filtre date_0/date_1 fonctionne réellement
(comme fait pour delivery_line, où il a fallu utiliser created_at_0/created_at_1 à la place).

Lecture seule, n'écrit aucun fichier ni n'insère rien en base. À supprimer une fois le
diagnostic terminé.

Usage :
  python src/diag_supplier_order_fields.py <shop_reference> [JJ-MM-AAAA]
"""
import json
import os
import sys
from datetime import datetime, timedelta, timezone

from dotenv import load_dotenv

sys.path.insert(0, os.path.dirname(__file__))
BASE_DIR = os.path.join(os.path.dirname(__file__), "..")
load_dotenv(os.path.join(BASE_DIR, ".env"))

from rpos_client import _rpos_get
from shops import load_shops, ensure_shop_id
import chunked_sync


def main():
    if len(sys.argv) < 2:
        print("Usage : python src/diag_supplier_order_fields.py <shop_reference> [JJ-MM-AAAA]", file=sys.stderr)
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
        day = (datetime.now(timezone.utc) - timedelta(days=30)).date()
    date_start, date_end = chunked_sync.day_bounds(day)

    # --- /api/supplier_order/ (en-tête de commande fournisseur) ---
    print(f"=== /api/supplier_order/ pour {shop_reference} du {date_start} au {date_end} ===", file=sys.stderr)
    data = _rpos_get(shop, "/api/supplier_order/", {
        "shop": shop["shop_id"], "date_0": date_start.isoformat(), "date_1": date_end.isoformat(),
        "page": 1, "page_size": 5,
    })
    print(f"Clés top-level de la réponse : {sorted(data.keys())}", file=sys.stderr)
    print(f"count annoncé (avec filtre date) : {data.get('count')}", file=sys.stderr)
    results = data.get("results", [])
    print(f"{len(results)} ligne(s) reçue(s)\n", file=sys.stderr)

    # Compte sans aucun filtre de date, pour vérifier si date_0/date_1 est bien pris en compte
    # (même piège que delivery_line où le filtre était silencieusement ignoré).
    data_nofilter = _rpos_get(shop, "/api/supplier_order/", {"shop": shop["shop_id"], "page": 1, "page_size": 1})
    print(f"count SANS filtre de date : {data_nofilter.get('count')}", file=sys.stderr)
    print(
        "ATTENTION filtre date_0/date_1 probablement ignoré sur supplier_order (count identique) !\n"
        if data.get("count") == data_nofilter.get("count") and data.get("count", 0) > 0
        else "OK : filtre date_0/date_1 semble pris en compte sur supplier_order.\n",
        file=sys.stderr,
    )

    if results:
        print("--- supplier_order : première ligne, JSON brut complet ---")
        print(json.dumps(results[0], indent=2, ensure_ascii=False))
        print("\n--- supplier_order : clés présentes sur toutes les lignes de cette page ---")
        all_keys = set()
        for row in results:
            all_keys.update(row.keys())
        print(sorted(all_keys))
        order_id = results[0].get("id")
    else:
        print("Aucune ligne supplier_order sur cette période/magasin.", file=sys.stderr)
        order_id = None

    # --- /api/supplier_order_line/ (lignes d'article commandées) ---
    print(f"\n\n=== /api/supplier_order_line/ pour {shop_reference} ===", file=sys.stderr)
    data_line = _rpos_get(shop, "/api/supplier_order_line/", {
        "shop": shop["shop_id"], "date_0": date_start.isoformat(), "date_1": date_end.isoformat(),
        "page": 1, "page_size": 5,
    })
    print(f"Clés top-level de la réponse : {sorted(data_line.keys())}", file=sys.stderr)
    print(f"count annoncé (avec filtre date_0/date_1) : {data_line.get('count')}", file=sys.stderr)

    data_line_created = _rpos_get(shop, "/api/supplier_order_line/", {
        "shop": shop["shop_id"], "created_at_0": date_start.isoformat(), "created_at_1": date_end.isoformat(),
        "page": 1, "page_size": 5,
    })
    print(f"count annoncé (avec filtre created_at_0/created_at_1) : {data_line_created.get('count')}", file=sys.stderr)

    data_line_nofilter = _rpos_get(shop, "/api/supplier_order_line/", {"shop": shop["shop_id"], "page": 1, "page_size": 1})
    print(f"count SANS aucun filtre de date : {data_line_nofilter.get('count')}\n", file=sys.stderr)

    results_line = data_line.get("results", []) or data_line_created.get("results", [])
    if results_line:
        print("--- supplier_order_line : première ligne, JSON brut complet ---")
        print(json.dumps(results_line[0], indent=2, ensure_ascii=False))
        print("\n--- supplier_order_line : clés présentes sur toutes les lignes de cette page ---")
        all_keys = set()
        for row in results_line:
            all_keys.update(row.keys())
        print(sorted(all_keys))
    else:
        print("Aucune ligne supplier_order_line avec ces filtres — nouvel essai filtré sur l'order id ci-dessous si connu.", file=sys.stderr)
        if order_id:
            data_by_order = _rpos_get(shop, "/api/supplier_order_line/", {"order": order_id, "page": 1, "page_size": 5})
            results_by_order = data_by_order.get("results", [])
            print(f"Filtré par order={order_id} : {len(results_by_order)} ligne(s), count={data_by_order.get('count')}", file=sys.stderr)
            if results_by_order:
                print("--- supplier_order_line (filtré par order) : première ligne, JSON brut complet ---")
                print(json.dumps(results_by_order[0], indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
