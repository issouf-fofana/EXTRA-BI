"""Chargement des magasins (shops.json) et résolution de leur UUID RPOS interne.

Extrait de run.py pour être partagé entre tous les entrypoints (run.py pour les ventes,
run_stock.py pour les mouvements de stock, ...) — ni load_shops() ni ensure_shop_id() n'ont de
contenu spécifique à un endpoint RPOS particulier.
"""
import json
import os

from rpos_client import resolve_shop_id
import shop_id_cache


def load_shops(base_dir: str) -> list:
    file_path = os.path.join(base_dir, "shops.json")
    if not os.path.exists(file_path):
        raise FileNotFoundError(
            f"Fichier de config introuvable : {file_path} — copiez shops.example.json vers "
            "shops.json (il peut être utilisé tel quel, il contient déjà les 51 magasins Prosuma)."
        )
    with open(file_path, "r", encoding="utf-8") as f:
        shops = json.load(f)

    user = os.environ.get("RPOS_USER")
    password = os.environ.get("RPOS_PASSWORD")
    if not user or not password:
        raise RuntimeError(
            "RPOS_USER / RPOS_PASSWORD manquants — copiez .env.example vers .env et renseignez "
            "les identifiants RPOS."
        )
    return [{**shop, "user": user, "password": password} for shop in shops]


def ensure_shop_id(shop: dict) -> dict:
    """Complète `shop` avec son UUID RPOS ("shop_id"), requis par les endpoints RPOS qui prennent
    shop=<UUID> (product_line, stock_move, ...) — shops.json ne contient que le code magasin
    humain (shop_reference), jamais cet UUID (il n'est connu que de RPOS lui-même, via
    /api/shop/, cf. rpos_client.resolve_shop_id). Mis en cache localement (même cache, partagé
    entre tous les endpoints : l'UUID d'un magasin ne dépend pas de l'endpoint interrogé) pour ne
    pas rappeler /api/shop/ à chaque exécution."""
    cached = shop_id_cache.get_cached_shop_id(shop["pos_id"], shop["shop_reference"])
    if cached:
        return {**shop, "shop_id": cached}
    shop_id = resolve_shop_id(shop)
    shop_id_cache.set_cached_shop_id(shop["pos_id"], shop["shop_reference"], shop_id)
    return {**shop, "shop_id": shop_id}
