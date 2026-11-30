"""Test de bout en bout : fait tourner run_supplier_order.sync_shop()/backfill_shop() contre le
faux serveur RPOS (/api/supplier_order/ + /api/supplier_order_line/), vérifie que les DEUX
fichiers CSV de sortie sont bien écrits avec les bonnes lignes, que l'état de synchro (fichier
séparé des ventes/stock/réceptions) avance, et que la parallélisation/verrou par magasin
fonctionnent comme pour run.py/run_stock.py/run_delivery.py.
"""
import os
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor, as_completed
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import run_supplier_order as run_supplier_order_module
import shop_lock
import sync_state
from run_logger import RunLogger
from fake_rpos_server import start_fake_server, VALID_USER, VALID_PASSWORD


def make_supplier_orders(n: int) -> list:
    return [
        {
            "id": f"order-{i}", "reference": f"CMD{i}", "external_reference": f"EXT{i}",
            "date": "2026-11-24T08:58:20", "validation_date": "2026-11-24T08:59:13.462793",
            "delivery_date": "2026-11-25", "status_display": "en attente de livraison",
            "created_by": "nekouakou", "validated_by": "nekouakou",
            "supplier": {"name": "FOURNISSEUR CENTRALE", "code": "000000"},
        }
        for i in range(n)
    ]


def make_supplier_order_lines(n: int, order_id: str = "order-0") -> list:
    return [
        {
            "id": f"line-{i}", "ean": f"EAN{i}", "label_1": f"ARTICLE {i}", "is_delivered": False,
            "quantity": "64.000", "delivered_quantity": 0.0, "quantity_to_be_delivered": "64.000",
            "selling_price": "1000.00", "buying_price_incl_tax": "675.00",
            "product_buying_price": "572.00", "buying_price_excl_tax": "572.00",
            "valorisation": "36608", "valorisation_incl_tax": "43200",
            "order": {"id": order_id, "reference": "CMD0"},
        }
        for i in range(n)
    ]


class TestSupplierOrderRunEndToEnd(unittest.TestCase):
    def test_sync_shop_writes_two_csv_and_advances_state(self):
        server, base_url = start_fake_server(
            [], supplier_orders=make_supplier_orders(2), supplier_order_lines=make_supplier_order_lines(5),
        )
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state_supplier_order.json")
                output_dir = os.path.join(tmp, "output")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_supplier_order_module, "OUTPUT_DIR", output_dir):
                    shop = {
                        "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    self.assertIsNone(sync_state.get_last_synced_until("035"))

                    run_supplier_order_module.sync_shop(shop)

                    files = sorted(f for f in os.listdir(output_dir) if not f.startswith("."))
                    self.assertEqual(len(files), 2)
                    order_file = next(f for f in files if "commandes-fournisseur-lignes" not in f and "commandes-fournisseur" in f)
                    line_file = next(f for f in files if "commandes-fournisseur-lignes" in f)

                    with open(os.path.join(output_dir, order_file), newline="", encoding="utf-8") as f:
                        order_content = f.read()
                    self.assertIn("CMD0", order_content)
                    self.assertIn("CMD1", order_content)
                    self.assertIn("FOURNISSEUR CENTRALE", order_content)
                    self.assertEqual(order_content.count("numéro magasin;n° commande"), 1)

                    with open(os.path.join(output_dir, line_file), newline="", encoding="utf-8") as f:
                        line_content = f.read()
                    self.assertGreaterEqual(line_content.count("EAN0"), 1)
                    self.assertGreaterEqual(line_content.count("EAN4"), 1)
                    self.assertEqual(line_content.count("id commande;n° commande;EAN"), 1)

                    self.assertIsNotNone(sync_state.get_last_synced_until("035"))
        finally:
            server.shutdown()

    def test_backfill_shop(self):
        server, base_url = start_fake_server(
            [], supplier_orders=make_supplier_orders(1), supplier_order_lines=make_supplier_order_lines(3),
        )
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state_supplier_order.json")
                output_dir = os.path.join(tmp, "output")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_supplier_order_module, "OUTPUT_DIR", output_dir):
                    shop = {
                        "shop_id": "1", "shop_reference": "110",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    run_supplier_order_module.backfill_shop(shop, days=3)
                    files = [f for f in os.listdir(output_dir) if not f.startswith(".")]
                    self.assertEqual(len(files), 2)
        finally:
            server.shutdown()

    def test_sales_stock_delivery_and_supplier_order_sync_state_do_not_collide(self):
        """La synchro commandes fournisseur ne doit jamais s'écraser avec celle des
        ventes/stock/réceptions pour le MÊME magasin — fichiers d'état séparés (même principe
        déjà validé pour stock/delivery vs ventes)."""
        server, base_url = start_fake_server(
            [], supplier_orders=make_supplier_orders(1), supplier_order_lines=make_supplier_order_lines(1),
        )
        try:
            with tempfile.TemporaryDirectory() as tmp:
                sales_state_file = os.path.join(tmp, "sync_state_sales.json")
                supplier_order_state_file = os.path.join(tmp, "sync_state_supplier_order.json")
                output_dir = os.path.join(tmp, "output")

                import datetime as dt
                with mock.patch.object(sync_state, "STATE_FILE", sales_state_file):
                    sync_state.set_last_synced_until("035", dt.datetime.now(dt.timezone.utc))
                    sales_value = sync_state.get_last_synced_until("035")

                with mock.patch.object(sync_state, "STATE_FILE", supplier_order_state_file), \
                     mock.patch.object(run_supplier_order_module, "OUTPUT_DIR", output_dir):
                    shop = {
                        "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    self.assertIsNone(sync_state.get_last_synced_until("035"))
                    run_supplier_order_module.sync_shop(shop)
                    supplier_order_value = sync_state.get_last_synced_until("035")

                with mock.patch.object(sync_state, "STATE_FILE", sales_state_file):
                    self.assertEqual(sync_state.get_last_synced_until("035"), sales_value)
                self.assertIsNotNone(supplier_order_value)
        finally:
            server.shutdown()


class TestSupplierOrderParallelProcessing(unittest.TestCase):
    """Même principe que TestDeliveryParallelProcessing — verrou prefix="supplier_order",
    distinct de "sales"/"stock"/"delivery" sur le même magasin."""

    def test_multiple_shops_processed_via_executor_independently(self):
        server, base_url = start_fake_server(
            [], supplier_orders=make_supplier_orders(1), supplier_order_lines=make_supplier_order_lines(1),
            shops=[{"id": "uuid-035", "reference": "035", "name": "Magasin test"}],
        )
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state_supplier_order.json")
                output_dir = os.path.join(tmp, "output")
                lock_dir = os.path.join(tmp, "locks")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_supplier_order_module, "OUTPUT_DIR", output_dir), \
                     mock.patch.object(shop_lock, "LOCK_DIR", lock_dir):
                    good_shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    bad_shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "999",
                        "base_url": "https://inconnu.invalid", "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    with RunLogger("supplier_order_sync") as logger:
                        with ThreadPoolExecutor(max_workers=2) as executor:
                            futures = [
                                executor.submit(run_supplier_order_module._process_shop, good_shop, logger, "sync"),
                                executor.submit(run_supplier_order_module._process_shop, bad_shop, logger, "sync"),
                            ]
                            for future in as_completed(futures):
                                future.result()

                    self.assertEqual([s["shop_reference"] for s in logger.ok_shops], ["035"])
                    self.assertEqual([ref for ref, _ in logger.failed_shops], ["999"])
        finally:
            server.shutdown()

    def test_shop_already_locked_is_skipped_not_reprocessed(self):
        server, base_url = start_fake_server(
            [], supplier_orders=make_supplier_orders(1), supplier_order_lines=make_supplier_order_lines(1),
            shops=[{"id": "uuid-035", "reference": "035", "name": "Magasin test"}],
        )
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state_supplier_order.json")
                output_dir = os.path.join(tmp, "output")
                lock_dir = os.path.join(tmp, "locks")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_supplier_order_module, "OUTPUT_DIR", output_dir), \
                     mock.patch.object(shop_lock, "LOCK_DIR", lock_dir):
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    self.assertTrue(shop_lock.acquire("035", prefix="supplier_order"))

                    with RunLogger("supplier_order_sync") as logger:
                        run_supplier_order_module._process_shop(shop, logger, "sync")

                    self.assertEqual(logger.ok_shops, [])
                    self.assertEqual(logger.failed_shops, [])
        finally:
            server.shutdown()

    def test_supplier_order_lock_does_not_block_other_locks_for_same_shop(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(shop_lock, "LOCK_DIR", tmp):
                self.assertTrue(shop_lock.acquire("035", prefix="supplier_order"))
                self.assertTrue(shop_lock.acquire("035", prefix="sales"))
                self.assertTrue(shop_lock.acquire("035", prefix="stock"))
                self.assertTrue(shop_lock.acquire("035", prefix="delivery"))


if __name__ == "__main__":
    unittest.main()
