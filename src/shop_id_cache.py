"""Cache local des UUID RPOS résolus (shop_reference -> shop_id), pour ne pas rappeler
/api/shop/ à chaque exécution — l'UUID RPOS d'un magasin ne change jamais une fois attribué.
"""
import json
import os

CACHE_FILE = os.environ.get(
    "SHOP_ID_CACHE_FILE",
    os.path.join(os.path.dirname(__file__), "..", "data", "shop_id_cache.json"),
)


def _read_cache() -> dict:
    if not os.path.exists(CACHE_FILE):
        return {}
    with open(CACHE_FILE, "r", encoding="utf-8") as f:
        return json.load(f)


def _write_cache(cache: dict) -> None:
    os.makedirs(os.path.dirname(CACHE_FILE), exist_ok=True)
    with open(CACHE_FILE, "w", encoding="utf-8") as f:
        json.dump(cache, f, indent=2, ensure_ascii=False)


def _key(pos_id: str, shop_reference: str) -> str:
    return f"{pos_id}:{shop_reference}"


def get_cached_shop_id(pos_id: str, shop_reference: str):
    return _read_cache().get(_key(pos_id, shop_reference))


def set_cached_shop_id(pos_id: str, shop_reference: str, shop_id: str) -> None:
    cache = _read_cache()
    cache[_key(pos_id, shop_reference)] = shop_id
    _write_cache(cache)
