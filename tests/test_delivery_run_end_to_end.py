"""Test de bout en bout : fait tourner run_delivery.sync_shop()/backfill_shop() contre le faux
serveur RPOS (/api/delivery/ + /api/delivery_line/), vérifie que les DEUX fichiers CSV de
sortie sont bien écrits avec les bonnes lignes, que l'état de synchro (fichier séparé des
ventes/stock) avance, et que la parallélisation/verrou par magasin fonctionnent comme pour
run.py/run_stock.py.
"""
import os
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor, as_completed
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import run_delivery as run_delivery_module
import shop_lock
import sync_state
from run_logger import RunLogger
from fake_rpos_server import start_fake_server, VALID_USER, VALID_PASSWORD


def make_deliveries(n: int) -> list:
    return [
        {
            "id": f"delivery-{i}", "delivery_number": f"BL{i}",
            "name": f"Réception commande {i}", "date": "2026-11-23T08:58:20",
            "validation_date": "2026-11-23T08:59:13.462793",
            "validated": True, "created_by": "jckouadio", "validated_by": "jckouadio",
            "order_status": {"value": 5, "display_name": "complète"},
            "total_quantity": "149.000", "total_buying_price_excl_tax_perf": "12665.00",
            "shop": {"name": "HYPER HAYAT", "reference": "035"},
            "supplier": {"name": "TERRA-CONSULTING", "code": "123196"},
            "order": {"reference": f"CMD{i}", "name": f"commande {i}", "date": "2026-11-23T08:56:48"},
        }
        for i in range(n)
    ]


def make_delivery_lines(n: int, delivery_id: str = "delivery-0") -> list:
    return [
        {
            "id": f"line-{i}", "ean": f"EAN{i}", "label_1": f"ARTICLE {i}",
            "product": {"department": "DECO ET ACCESS DIVERS"},
            "ordered_quantity": 0.0, "quantity": "64.000", "returned_quantity": -64.0,
            "selling_price": "1000.00", "buying_price_incl_tax": "675.00",
            "product_buying_price": "572.00", "buying_price_excl_tax": "572.00",
            "valorisation": "36608", "valorisation_incl_tax": "43200",
            "delivery": {"id": delivery_id, "name": "Réception", "date": "2026-11-05T00:00:00"},
        }
        for i in range(n)
    ]


class TestDeliveryRunEndToEnd(unittest.TestCase):
    def test_sync_shop_writes_two_csv_and_advances_state(self):
        server, base_url = start_fake_server(
            [], deliveries=make_deliveries(2), delivery_lines=make_delivery_lines(5),
        )
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state_delivery.json")
                output_dir = os.path.join(tmp, "output")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_delivery_module, "OUTPUT_DIR", output_dir):
                    shop = {
                        "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    self.assertIsNone(sync_state.get_last_synced_until("035"))

                    run_delivery_module.sync_shop(shop)

                    files = sorted(f for f in os.listdir(output_dir) if not f.startswith("."))
                    self.assertEqual(len(files), 2)
                    delivery_file = next(f for f in files if "receptions-commande" in f)
                    line_file = next(f for f in files if "receptions-lignes" in f)

                    with open(os.path.join(output_dir, delivery_file), newline="", encoding="utf-8") as f:
                        delivery_content = f.read()
                    self.assertIn("BL0", delivery_content)
                    self.assertIn("BL1", delivery_content)
                    self.assertIn("TERRA-CONSULTING", delivery_content)
                    self.assertEqual(delivery_content.count("numéro magasin;nom magasin"), 1)

                    with open(os.path.join(output_dir, line_file), newline="", encoding="utf-8") as f:
                        line_content = f.read()
                    self.assertGreaterEqual(line_content.count("EAN0"), 1)
                    self.assertGreaterEqual(line_content.count("EAN4"), 1)
                    self.assertEqual(line_content.count("id réception;n° bon livraison;EAN"), 1)

                    self.assertIsNotNone(sync_state.get_last_synced_until("035"))
        finally:
            server.shutdown()

    def test_backfill_shop(self):
        server, base_url = start_fake_server(
            [], deliveries=make_deliveries(1), delivery_lines=make_delivery_lines(3),
        )
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state_delivery.json")
                output_dir = os.path.join(tmp, "output")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_delivery_module, "OUTPUT_DIR", output_dir):
                    shop = {
                        "shop_id": "1", "shop_reference": "110",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    run_delivery_module.backfill_shop(shop, days=3)
                    files = [f for f in os.listdir(output_dir) if not f.startswith(".")]
                    self.assertEqual(len(files), 2)
        finally:
            server.shutdown()

    def test_sales_stock_and_delivery_sync_state_do_not_collide(self):
        """La synchro réceptions ne doit jamais s'écraser avec celle des ventes/stock pour le
        MÊME magasin — fichiers d'état séparés (même principe déjà validé pour stock vs ventes)."""
        server, base_url = start_fake_server(
            [], deliveries=make_deliveries(1), delivery_lines=make_delivery_lines(1),
        )
        try:
            with tempfile.TemporaryDirectory() as tmp:
                sales_state_file = os.path.join(tmp, "sync_state_sales.json")
                delivery_state_file = os.path.join(tmp, "sync_state_delivery.json")
                output_dir = os.path.join(tmp, "output")

                import datetime as dt
                with mock.patch.object(sync_state, "STATE_FILE", sales_state_file):
                    sync_state.set_last_synced_until("035", dt.datetime.now(dt.timezone.utc))
                    sales_value = sync_state.get_last_synced_until("035")

                with mock.patch.object(sync_state, "STATE_FILE", delivery_state_file), \
                     mock.patch.object(run_delivery_module, "OUTPUT_DIR", output_dir):
                    shop = {
                        "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    self.assertIsNone(sync_state.get_last_synced_until("035"))
                    run_delivery_module.sync_shop(shop)
                    delivery_value = sync_state.get_last_synced_until("035")

                with mock.patch.object(sync_state, "STATE_FILE", sales_state_file):
                    self.assertEqual(sync_state.get_last_synced_until("035"), sales_value)
                self.assertIsNotNone(delivery_value)
        finally:
            server.shutdown()


class TestDeliveryParallelProcessing(unittest.TestCase):
    """Même principe que TestStockParallelProcessing/TestSalesParallelProcessing — verrou
    prefix="delivery", distinct de "sales"/"stock" sur le même magasin."""

    def test_multiple_shops_processed_via_executor_independently(self):
        server, base_url = start_fake_server(
            [], deliveries=make_deliveries(1), delivery_lines=make_delivery_lines(1),
            shops=[{"id": "uuid-035", "reference": "035", "name": "Magasin test"}],
        )
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state_delivery.json")
                output_dir = os.path.join(tmp, "output")
                lock_dir = os.path.join(tmp, "locks")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_delivery_module, "OUTPUT_DIR", output_dir), \
                     mock.patch.object(shop_lock, "LOCK_DIR", lock_dir):
                    good_shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    bad_shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "999",
                        "base_url": "https://inconnu.invalid", "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    with RunLogger("delivery_sync") as logger:
                        with ThreadPoolExecutor(max_workers=2) as executor:
                            futures = [
                                executor.submit(run_delivery_module._process_shop, good_shop, logger, "sync"),
                                executor.submit(run_delivery_module._process_shop, bad_shop, logger, "sync"),
                            ]
                            for future in as_completed(futures):
                                future.result()

                    self.assertEqual([s["shop_reference"] for s in logger.ok_shops], ["035"])
                    self.assertEqual([ref for ref, _ in logger.failed_shops], ["999"])
        finally:
            server.shutdown()

    def test_shop_already_locked_is_skipped_not_reprocessed(self):
        server, base_url = start_fake_server(
            [], deliveries=make_deliveries(1), delivery_lines=make_delivery_lines(1),
            shops=[{"id": "uuid-035", "reference": "035", "name": "Magasin test"}],
        )
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state_delivery.json")
                output_dir = os.path.join(tmp, "output")
                lock_dir = os.path.join(tmp, "locks")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_delivery_module, "OUTPUT_DIR", output_dir), \
                     mock.patch.object(shop_lock, "LOCK_DIR", lock_dir):
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    self.assertTrue(shop_lock.acquire("035", prefix="delivery"))

                    with RunLogger("delivery_sync") as logger:
                        run_delivery_module._process_shop(shop, logger, "sync")

                    self.assertEqual(logger.ok_shops, [])
                    self.assertEqual(logger.failed_shops, [])
        finally:
            server.shutdown()

    def test_delivery_lock_does_not_block_sales_or_stock_lock_for_same_shop(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(shop_lock, "LOCK_DIR", tmp):
                self.assertTrue(shop_lock.acquire("035", prefix="delivery"))
                self.assertTrue(shop_lock.acquire("035", prefix="sales"))
                self.assertTrue(shop_lock.acquire("035", prefix="stock"))


if __name__ == "__main__":
    unittest.main()
