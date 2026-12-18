"""Test de bout en bout : fait tourner run_product.sync_shop()/backfill_shop() contre le faux
serveur RPOS (/api/product/), vérifie que le fichier CSV de sortie est bien écrit avec les
bonnes lignes et que l'état de synchro (fichier séparé des autres flux) avance.
"""
import os
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import run_product as run_product_module
import shop_lock
import sync_state
from run_logger import RunLogger
from fake_rpos_server import start_fake_server, VALID_USER, VALID_PASSWORD


def make_products(n: int) -> list:
    return [
        {
            "id": f"product-{i}",
            "ean": f"EAN{i}",
            "label_1": f"ARTICLE {i}",
            "stock": "10.0000",
            "global_price": "1000.00",
            "shop_price": None,
            "department": {"name": "ALIMENTAIRE"},
            "blocked": False,
        }
        for i in range(n)
    ]


class TestProductRunEndToEnd(unittest.TestCase):
    def test_sync_shop_writes_csv_and_advances_state(self):
        server, base_url = start_fake_server([], products=make_products(5))
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state_product.json")
                output_dir = os.path.join(tmp, "output")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_product_module, "OUTPUT_DIR", output_dir):
                    shop = {
                        "shop_id": "1", "shop_reference": "035", "shop_name": "HYPER HAYAT",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    self.assertIsNone(sync_state.get_last_synced_until("035"))

                    run_product_module.sync_shop(shop)

                    files = [f for f in os.listdir(output_dir) if not f.startswith(".")]
                    self.assertEqual(len(files), 1)
                    self.assertIn("articles", files[0])
                    with open(os.path.join(output_dir, files[0]), newline="", encoding="utf-8") as f:
                        content = f.read()
                    self.assertGreaterEqual(content.count("EAN0"), 1)
                    self.assertGreaterEqual(content.count("EAN4"), 1)
                    self.assertIn("ALIMENTAIRE", content)
                    self.assertEqual(content.count("code article"), 1)  # un seul header

                    self.assertIsNotNone(sync_state.get_last_synced_until("035"))
        finally:
            server.shutdown()

    def test_backfill_shop(self):
        server, base_url = start_fake_server([], products=make_products(10))
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state_product.json")
                output_dir = os.path.join(tmp, "output")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_product_module, "OUTPUT_DIR", output_dir):
                    shop = {
                        "shop_id": "1", "shop_reference": "110", "shop_name": "AUTRE MAGASIN",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    run_product_module.backfill_shop(shop, days=3)
                    files = [f for f in os.listdir(output_dir) if not f.startswith(".")]
                    self.assertEqual(len(files), 1)
                    with open(os.path.join(output_dir, files[0]), newline="", encoding="utf-8") as f:
                        content = f.read()
                    # 3 tranches x 10 lignes (faux serveur sert les mêmes lignes pour chaque
                    # tranche, il ne filtre pas par date) + 1 header unique (le header ne
                    # contient pas la sous-chaîne "EAN", contrairement à celui de stock)
                    self.assertEqual(content.count("EAN"), 30)
                    self.assertEqual(content.count("code article"), 1)
        finally:
            server.shutdown()

    def test_product_sync_state_does_not_collide_with_other_flows(self):
        """La synchro articles (run_product.py) pour un magasin ne doit jamais s'écraser avec
        celle des ventes/stock/réceptions — fichier d'état séparé."""
        server, base_url = start_fake_server([], products=make_products(1))
        try:
            with tempfile.TemporaryDirectory() as tmp:
                sales_state_file = os.path.join(tmp, "sync_state_sales.json")
                product_state_file = os.path.join(tmp, "sync_state_product.json")
                output_dir = os.path.join(tmp, "output")

                with mock.patch.object(sync_state, "STATE_FILE", sales_state_file):
                    sync_state.set_last_synced_until("035", datetime.now(timezone.utc))
                    sales_value = sync_state.get_last_synced_until("035")

                with mock.patch.object(sync_state, "STATE_FILE", product_state_file), \
                     mock.patch.object(run_product_module, "OUTPUT_DIR", output_dir):
                    shop = {
                        "shop_id": "1", "shop_reference": "035", "shop_name": "HYPER HAYAT",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    self.assertIsNone(sync_state.get_last_synced_until("035"))
                    run_product_module.sync_shop(shop)
                    product_value = sync_state.get_last_synced_until("035")

                with mock.patch.object(sync_state, "STATE_FILE", sales_state_file):
                    self.assertEqual(sync_state.get_last_synced_until("035"), sales_value)
                self.assertIsNotNone(product_value)
        finally:
            server.shutdown()


class TestProductParallelProcessing(unittest.TestCase):
    """Vérifie _process_shop() + le verrou par magasin (prefix="product", cf. shop_lock.py),
    même pattern que TestStockParallelProcessing/TestDeliveryParallelProcessing."""

    def test_multiple_shops_processed_via_executor_independently(self):
        server, base_url = start_fake_server(
            [], products=make_products(2),
            shops=[{"id": "uuid-035", "reference": "035", "name": "Magasin test"}],
        )
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state_product.json")
                output_dir = os.path.join(tmp, "output")
                lock_dir = os.path.join(tmp, "locks")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_product_module, "OUTPUT_DIR", output_dir), \
                     mock.patch.object(shop_lock, "LOCK_DIR", lock_dir):
                    good_shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "035",
                        "shop_name": "Magasin test",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    bad_shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "999",
                        "shop_name": "Magasin inconnu",
                        "base_url": "https://inconnu.invalid", "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    with RunLogger("product_sync") as logger:
                        with ThreadPoolExecutor(max_workers=2) as executor:
                            futures = [
                                executor.submit(run_product_module._process_shop, good_shop, logger, "sync"),
                                executor.submit(run_product_module._process_shop, bad_shop, logger, "sync"),
                            ]
                            for future in as_completed(futures):
                                future.result()

                    self.assertEqual([s["shop_reference"] for s in logger.ok_shops], ["035"])
                    self.assertEqual([ref for ref, _ in logger.failed_shops], ["999"])
        finally:
            server.shutdown()

    def test_shop_already_locked_is_skipped_not_reprocessed(self):
        server, base_url = start_fake_server(
            [], products=make_products(2),
            shops=[{"id": "uuid-035", "reference": "035", "name": "Magasin test"}],
        )
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state_product.json")
                output_dir = os.path.join(tmp, "output")
                lock_dir = os.path.join(tmp, "locks")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_product_module, "OUTPUT_DIR", output_dir), \
                     mock.patch.object(shop_lock, "LOCK_DIR", lock_dir):
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "035",
                        "shop_name": "Magasin test",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    self.assertTrue(shop_lock.acquire("035", prefix="product"))  # simule une exécution déjà en cours

                    with RunLogger("product_sync") as logger:
                        run_product_module._process_shop(shop, logger, "sync")

                    self.assertEqual(logger.ok_shops, [])
                    self.assertEqual(logger.failed_shops, [])
                    self.assertFalse(shop_lock.acquire("035", prefix="product"))
        finally:
            server.shutdown()

    def test_lock_released_after_processing_so_next_run_can_proceed(self):
        server, base_url = start_fake_server(
            [], products=make_products(2),
            shops=[{"id": "uuid-035", "reference": "035", "name": "Magasin test"}],
        )
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state_product.json")
                output_dir = os.path.join(tmp, "output")
                lock_dir = os.path.join(tmp, "locks")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_product_module, "OUTPUT_DIR", output_dir), \
                     mock.patch.object(shop_lock, "LOCK_DIR", lock_dir):
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "035",
                        "shop_name": "Magasin test",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    with RunLogger("product_sync") as logger:
                        run_product_module._process_shop(shop, logger, "sync")

                    self.assertEqual([s["shop_reference"] for s in logger.ok_shops], ["035"])
                    self.assertTrue(shop_lock.acquire("035", prefix="product"))  # le lock a bien été relâché
        finally:
            server.shutdown()


if __name__ == "__main__":
    unittest.main()
