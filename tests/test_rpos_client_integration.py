"""Test d'intégration : fait tourner un vrai serveur HTTP local qui imite RPOS (pagination,
auth Basic), et vérifie que rpos_client.fetch_all_product_lines récupère bien toutes les pages.
"""
import os
import sys
import unittest
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from rpos_client import fetch_all_product_lines, RposError
from fake_rpos_server import start_fake_server, VALID_USER, VALID_PASSWORD


def make_rows(n: int) -> list:
    return [
        {
            "ean": f"10045{i:04d}",
            "label_1": f"ARTICLE {i}",
            "quantity": "1",
            "total_excl_tax": "100.00",
            "total_incl_tax": "118.00",
            "date": "2026-11-17T10:00:00",
        }
        for i in range(n)
    ]


class TestRposClientIntegration(unittest.TestCase):
    def setUp(self):
        self.date_start = datetime(2026, 11, 1, tzinfo=timezone.utc)
        self.date_end = datetime(2026, 11, 17, tzinfo=timezone.utc)

    def test_single_page(self):
        server, base_url = start_fake_server(make_rows(10))
        try:
            shop = {"shop_id": "1", "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD}
            collected = []
            result = fetch_all_product_lines(shop, self.date_start, self.date_end, lambda rows, count: collected.extend(rows))
            self.assertEqual(result["total"], 10)
            self.assertEqual(result["reported_count"], 10)
            self.assertEqual(len(collected), 10)
        finally:
            server.shutdown()

    def test_multi_page_pagination(self):
        # 600 lignes avec PAGE_SIZE=250 côté serveur de test -> 3 pages (250, 250, 100)
        server, base_url = start_fake_server(make_rows(600))
        try:
            shop = {"shop_id": "1", "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD}
            pages_seen = []
            collected = []

            def on_page(rows, count):
                pages_seen.append(len(rows))
                collected.extend(rows)

            result = fetch_all_product_lines(shop, self.date_start, self.date_end, on_page)
            self.assertEqual(result["total"], 600)
            self.assertEqual(len(collected), 600)
            self.assertEqual(pages_seen, [250, 250, 100])
            # Vérifie qu'on a bien le premier et le dernier article, pas de perte/doublon
            self.assertEqual(collected[0]["ean"], "100450000")
            self.assertEqual(collected[-1]["ean"], "100450599")
        finally:
            server.shutdown()

    def test_empty_period(self):
        server, base_url = start_fake_server([])
        try:
            shop = {"shop_id": "1", "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD}
            collected = []
            result = fetch_all_product_lines(shop, self.date_start, self.date_end, lambda rows, count: collected.extend(rows))
            self.assertEqual(result["total"], 0)
        finally:
            server.shutdown()

    def test_wrong_credentials_raises(self):
        server, base_url = start_fake_server(make_rows(5))
        try:
            shop = {"shop_id": "1", "base_url": base_url, "user": "wrong", "password": "wrong"}
            with self.assertRaises(Exception):
                fetch_all_product_lines(shop, self.date_start, self.date_end, lambda rows, count: None)
        finally:
            server.shutdown()


if __name__ == "__main__":
    unittest.main()
