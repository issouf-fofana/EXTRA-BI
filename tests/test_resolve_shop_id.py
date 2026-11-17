"""Vérifie que resolve_shop_id() récupère bien l'UUID RPOS (pas le code magasin humain) via
/api/shop/, et que fetch_all_product_lines() envoie ensuite cet UUID (pas la reference) en
paramètre "shop" — c'est la distinction clé découverte en analysant REASSORT_AUTO
(rposServersService.js / schema.prisma Shop.rposShopId vs Shop.reference).
"""
import os
import sys
import unittest
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from rpos_client import resolve_shop_id, fetch_all_product_lines, RposError
from fake_rpos_server import start_fake_server, FakeRposHandler, VALID_USER, VALID_PASSWORD


class TestResolveShopId(unittest.TestCase):
    def test_resolves_uuid_from_reference(self):
        shops = [
            {"id": "uuid-110", "reference": "110", "name": "SUPER U VALLON"},
            {"id": "uuid-035", "reference": "035", "name": "HYPER HAYAT"},
        ]
        server, base_url = start_fake_server([], shops=shops)
        try:
            shop = {"shop_reference": "035", "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD}
            self.assertEqual(resolve_shop_id(shop), "uuid-035")
        finally:
            server.shutdown()

    def test_unknown_reference_raises(self):
        server, base_url = start_fake_server([], shops=[{"id": "uuid-110", "reference": "110", "name": "X"}])
        try:
            shop = {"shop_reference": "999", "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD}
            with self.assertRaises(RposError):
                resolve_shop_id(shop)
        finally:
            server.shutdown()

    def test_product_line_call_uses_uuid_not_reference(self):
        shops = [{"id": "uuid-abc-123", "reference": "110", "name": "SUPER U VALLON"}]
        rows = [{"ean": "1", "label_1": "A", "quantity": "1", "total_excl_tax": "10", "total_incl_tax": "11", "date": "2026-01-01T00:00:00"}]
        server, base_url = start_fake_server(rows, shops=shops)
        try:
            shop = {"shop_reference": "110", "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD}
            resolved_id = resolve_shop_id(shop)
            shop_with_id = {**shop, "shop_id": resolved_id}

            fetch_all_product_lines(
                shop_with_id,
                datetime(2026, 1, 1, tzinfo=timezone.utc),
                datetime(2026, 1, 2, tzinfo=timezone.utc),
                lambda rows, count: None,
            )
            # Le paramètre "shop" envoyé à /api/product_line/ doit être l'UUID, jamais "110"
            self.assertEqual(FakeRposHandler.last_shop_param, "uuid-abc-123")
        finally:
            server.shutdown()


if __name__ == "__main__":
    unittest.main()
