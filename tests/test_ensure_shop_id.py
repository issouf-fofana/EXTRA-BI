"""Vérifie run.ensure_shop_id() : résolution de l'UUID RPOS depuis shops.json (qui ne contient
que shop_reference, jamais l'UUID), avec mise en cache locale pour ne pas rappeler /api/shop/ à
chaque exécution.
"""
import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import run as run_module
import shop_id_cache
from fake_rpos_server import start_fake_server, FakeRposHandler, VALID_USER, VALID_PASSWORD


class TestEnsureShopId(unittest.TestCase):
    def test_resolves_and_caches(self):
        shops = [{"id": "uuid-xyz", "reference": "035", "name": "HYPER HAYAT"}]
        server, base_url = start_fake_server([], shops=shops)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                cache_file = os.path.join(tmp, "shop_id_cache.json")
                with mock.patch.object(shop_id_cache, "CACHE_FILE", cache_file):
                    shop = {
                        "pos_id": "pos4", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    resolved = run_module.ensure_shop_id(shop)
                    self.assertEqual(resolved["shop_id"], "uuid-xyz")
                    self.assertEqual(shop_id_cache.get_cached_shop_id("pos4", "035"), "uuid-xyz")

                    # Second appel : doit utiliser le cache, pas un nouvel appel à /api/shop/
                    FakeRposHandler.shops = []  # si le cache est ignoré, la résolution échouerait
                    resolved2 = run_module.ensure_shop_id(shop)
                    self.assertEqual(resolved2["shop_id"], "uuid-xyz")
        finally:
            server.shutdown()


if __name__ == "__main__":
    unittest.main()
