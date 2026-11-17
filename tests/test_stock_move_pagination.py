"""Vérifie fetch_all_stock_moves (rpos_client.py) : /api/stock_move/ ne renvoie pas de champ
"next_page" (contrairement à /api/product_line/) — la pagination doit s'arrêter quand une page
renvoie moins de résultats que page_size, pas sur un champ absent de la réponse.
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import rpos_client
from rpos_client import fetch_all_stock_moves
from fake_rpos_server import start_fake_server, VALID_USER, VALID_PASSWORD
from datetime import datetime, timezone


def make_moves(n: int) -> list:
    return [
        {"id": f"move-{i}", "product_ean": f"EAN{i}", "product_label_1": "Article",
         "quantity": "1", "stock_move_type": 1, "date": "2026-11-17T10:00:00"}
        for i in range(n)
    ]


class TestStockMovePagination(unittest.TestCase):
    def _shop(self, base_url):
        return {"base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD, "shop_id": "uuid-test-shop"}

    def test_single_page_under_page_size(self):
        server, base_url = start_fake_server([], stock_moves=make_moves(5), stock_move_page_size=1000)
        try:
            pages = []
            result = fetch_all_stock_moves(
                self._shop(base_url),
                datetime(2026, 11, 16, tzinfo=timezone.utc),
                datetime(2026, 11, 17, tzinfo=timezone.utc),
                lambda rows, reported: pages.append(len(rows)),
            )
            self.assertEqual(result["total"], 5)
            self.assertEqual(pages, [5])  # une seule page, pas de requête supplémentaire
        finally:
            server.shutdown()

    def test_multi_page_stops_on_short_page_not_next_page_field(self):
        server, base_url = start_fake_server([], stock_moves=make_moves(25), stock_move_page_size=10)
        original_page_size = rpos_client.STOCK_MOVE_PAGE_SIZE
        rpos_client.STOCK_MOVE_PAGE_SIZE = 10
        try:
            pages = []
            result = fetch_all_stock_moves(
                self._shop(base_url),
                datetime(2026, 11, 16, tzinfo=timezone.utc),
                datetime(2026, 11, 17, tzinfo=timezone.utc),
                lambda rows, reported: pages.append(len(rows)),
            )
            self.assertEqual(result["total"], 25)
            self.assertEqual(pages, [10, 10, 5])  # 3 pages, la dernière plus courte que page_size
        finally:
            rpos_client.STOCK_MOVE_PAGE_SIZE = original_page_size
            server.shutdown()

    def test_empty_period_yields_zero_total(self):
        server, base_url = start_fake_server([], stock_moves=[], stock_move_page_size=1000)
        try:
            result = fetch_all_stock_moves(
                self._shop(base_url),
                datetime(2026, 11, 16, tzinfo=timezone.utc),
                datetime(2026, 11, 17, tzinfo=timezone.utc),
                lambda rows, reported: None,
            )
            self.assertEqual(result["total"], 0)
        finally:
            server.shutdown()

    def test_does_not_filter_by_stock_move_type(self):
        """Tous les types sont récupérés en un seul appel par page — pas de paramètre
        stock_move_type dans la requête (le type devient une colonne, pas un filtre)."""
        server, base_url = start_fake_server([], stock_moves=make_moves(3), stock_move_page_size=1000)
        try:
            fetch_all_stock_moves(
                self._shop(base_url),
                datetime(2026, 11, 16, tzinfo=timezone.utc),
                datetime(2026, 11, 17, tzinfo=timezone.utc),
                lambda rows, reported: None,
            )
            from fake_rpos_server import FakeRposHandler
            self.assertNotIn("stock_move_type", FakeRposHandler.last_stock_move_params or {})
        finally:
            server.shutdown()


if __name__ == "__main__":
    unittest.main()
