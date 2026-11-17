"""Test de bout en bout : fait tourner run_stock.sync_shop()/backfill_shop() contre le faux
serveur RPOS (/api/stock_move/), vérifie que le fichier CSV de sortie est bien écrit avec les
bonnes lignes et que l'état de synchro (fichier séparé de celui des ventes) avance.
"""
import os
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import run_stock as run_stock_module
import sync_state
from fake_rpos_server import start_fake_server, VALID_USER, VALID_PASSWORD


def make_moves(n: int) -> list:
    return [
        {
            "id": f"move-{i}",
            "product_ean": f"EAN{i}",
            "product_label_1": f"ARTICLE {i}",
            "stock_move_type": 10 if i % 2 == 0 else 1,
            "stock_move_type_label": "Casse" if i % 2 == 0 else "Vente",
            "quantity": "2",
            "previous_quantity": "10",
            "date": "2026-11-17T10:00:00",
            "selling_price": "500.00",
            "comment": "",
        }
        for i in range(n)
    ]


class TestStockRunEndToEnd(unittest.TestCase):
    def test_sync_shop_writes_csv_and_advances_state(self):
        server, base_url = start_fake_server([], stock_moves=make_moves(5))
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state_stock.json")
                output_dir = os.path.join(tmp, "output")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_stock_module, "OUTPUT_DIR", output_dir):
                    shop = {
                        "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    self.assertIsNone(sync_state.get_last_synced_until("035"))

                    run_stock_module.sync_shop(shop)

                    files = [f for f in os.listdir(output_dir) if not f.startswith(".")]
                    self.assertEqual(len(files), 1)
                    self.assertIn("mouvements-stock", files[0])
                    with open(os.path.join(output_dir, files[0]), newline="", encoding="utf-8") as f:
                        content = f.read()
                    self.assertGreaterEqual(content.count("EAN0"), 1)
                    self.assertGreaterEqual(content.count("EAN4"), 1)
                    self.assertIn("Casse", content)  # libellé du type 10
                    self.assertIn("Vente", content)  # libellé du type 1
                    self.assertEqual(content.count("EAN;Libellé produit"), 1)  # un seul header

                    self.assertIsNotNone(sync_state.get_last_synced_until("035"))
        finally:
            server.shutdown()

    def test_backfill_shop(self):
        server, base_url = start_fake_server([], stock_moves=make_moves(10))
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state_stock.json")
                output_dir = os.path.join(tmp, "output")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_stock_module, "OUTPUT_DIR", output_dir):
                    shop = {
                        "shop_id": "1", "shop_reference": "110",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    run_stock_module.backfill_shop(shop, days=3)
                    files = [f for f in os.listdir(output_dir) if not f.startswith(".")]
                    self.assertEqual(len(files), 1)
                    with open(os.path.join(output_dir, files[0]), newline="", encoding="utf-8") as f:
                        content = f.read()
                    # 3 tranches x 10 lignes + 1 header unique (faux serveur sert les mêmes
                    # lignes pour chaque tranche, il ne filtre pas par date)
                    self.assertEqual(content.count("EAN"), 31)
        finally:
            server.shutdown()

    def test_sales_and_stock_sync_state_do_not_collide(self):
        """La synchro ventes (run.py) et la synchro stock (run_stock.py) pour le MÊME magasin
        ne doivent jamais s'écraser mutuellement dans sync_state — fichiers d'état séparés."""
        server, base_url = start_fake_server([], stock_moves=make_moves(1))
        try:
            with tempfile.TemporaryDirectory() as tmp:
                sales_state_file = os.path.join(tmp, "sync_state_sales.json")
                stock_state_file = os.path.join(tmp, "sync_state_stock.json")
                output_dir = os.path.join(tmp, "output")

                with mock.patch.object(sync_state, "STATE_FILE", sales_state_file):
                    sync_state.set_last_synced_until("035", datetime.now(timezone.utc))
                    sales_value = sync_state.get_last_synced_until("035")

                with mock.patch.object(sync_state, "STATE_FILE", stock_state_file), \
                     mock.patch.object(run_stock_module, "OUTPUT_DIR", output_dir):
                    shop = {
                        "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    self.assertIsNone(sync_state.get_last_synced_until("035"))
                    run_stock_module.sync_shop(shop)
                    stock_value = sync_state.get_last_synced_until("035")

                with mock.patch.object(sync_state, "STATE_FILE", sales_state_file):
                    self.assertEqual(sync_state.get_last_synced_until("035"), sales_value)
                self.assertIsNotNone(stock_value)
        finally:
            server.shutdown()


if __name__ == "__main__":
    unittest.main()
