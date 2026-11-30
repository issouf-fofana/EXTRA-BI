"""Test de bout en bout : fait tourner run.sync_shop() contre le faux serveur RPOS, vérifie que
le fichier CSV de sortie est bien écrit avec les bonnes lignes et que l'état de synchro avance.
"""
import os
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import run as run_module
import shop_lock
import sync_state
import db_writer
from run_logger import RunLogger
from fake_rpos_server import start_fake_server, VALID_USER, VALID_PASSWORD


def make_rows(n: int) -> list:
    return [
        {
            "ean": f"EAN{i}",
            "label_1": f"ARTICLE {i}",
            "quantity": "1",
            "total_excl_tax": "100.00",
            "total_incl_tax": "118.00",
            "date": "2026-11-17T10:00:00",
        }
        for i in range(n)
    ]


class TestRunEndToEnd(unittest.TestCase):
    def test_sync_shop_writes_csv_and_advances_state(self):
        server, base_url = start_fake_server(make_rows(5))
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state.json")
                output_dir = os.path.join(tmp, "output")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_module, "OUTPUT_DIR", output_dir):
                    shop = {
                        "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    self.assertIsNone(sync_state.get_last_synced_until("035"))

                    run_module.sync_shop(shop)

                    # Le 1er lancement couvre hier COMPLET + aujourd'hui jusqu'à maintenant,
                    # possiblement plusieurs tranches internes (1 ou 2, selon l'heure du test),
                    # mais fusionnées en UN SEUL fichier final (demande explicite du 2026-11-17).
                    files = [f for f in os.listdir(output_dir) if not f.startswith(".")]
                    self.assertEqual(len(files), 1)
                    with open(os.path.join(output_dir, files[0]), newline="", encoding="utf-8") as f:
                        content = f.read()
                    self.assertGreaterEqual(content.count("EAN0"), 1)
                    self.assertGreaterEqual(content.count("EAN4"), 1)
                    self.assertEqual(content.count("numéro magasin;caisse;n° ticket"), 1)  # un seul header, pas un par tranche

                    # L'état de synchro a bien avancé pour ce magasin
                    self.assertIsNotNone(sync_state.get_last_synced_until("035"))

                    # Un second passage repart de l'état précédent (incrémental), pas de crash.
                    # Même seconde que le premier passage dans ce test -> même nom de fichier
                    # (horodatage à la seconde), donc on vérifie juste l'absence de crash et que
                    # l'état de synchro a bien avancé, plutôt que le nombre de fichiers distincts.
                    previous_state = sync_state.get_last_synced_until("035")
                    run_module.sync_shop(shop)
                    self.assertGreaterEqual(sync_state.get_last_synced_until("035"), previous_state)
                    self.assertGreaterEqual(len(os.listdir(output_dir)), 1)
        finally:
            server.shutdown()

    def test_backfill_shop(self):
        server, base_url = start_fake_server(make_rows(10))
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state.json")
                output_dir = os.path.join(tmp, "output")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_module, "OUTPUT_DIR", output_dir):
                    shop = {
                        "shop_id": "1", "shop_reference": "110",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    run_module.backfill_shop(shop, days=30)
                    # Avec CHUNK_DAYS=1, un backfill de 30 jours produit 30 tranches internes,
                    # mais fusionnées en UN SEUL fichier final (demande explicite du 2026-11-17 :
                    # "a la fin je dois avoir un seul fichier pour chaque mag pas plusieur") — le
                    # faux serveur de test renvoie les mêmes 10 lignes pour chaque tranche
                    # puisqu'il ne filtre pas par date, donc 300 lignes de données au total.
                    files = [f for f in os.listdir(output_dir) if not f.startswith(".")]
                    self.assertEqual(len(files), 1)
                    with open(os.path.join(output_dir, files[0]), newline="", encoding="utf-8") as f:
                        content = f.read()
                    # 1 header unique (jamais répété par tranche) + 300 lignes de données
                    # (30 tranches x 10 lignes, le faux serveur renvoie les mêmes lignes à chaque
                    # tranche puisqu'il ne filtre pas par date).
                    self.assertEqual(content.count("numéro magasin;caisse;n° ticket"), 1)
                    self.assertEqual(len(content.strip().split("\r\n")), 301)  # 1 header + 300 lignes
        finally:
            server.shutdown()


class TestRunDbWrite(unittest.TestCase):
    def test_db_writer_called_once_per_chunk_when_configured(self):
        """DB_ENABLED désactivé (défaut) : zéro appel, comportement CSV inchangé (régression
        couverte par les deux autres classes de ce fichier, qui ne configurent jamais la DB).
        Ici : DB_ENABLED actif (mocké) -> insert_rows appelé une fois par tranche réussie."""
        server, base_url = start_fake_server(make_rows(3))
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state.json")
                output_dir = os.path.join(tmp, "output")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_module, "OUTPUT_DIR", output_dir), \
                     mock.patch.object(db_writer, "is_configured", return_value=True), \
                     mock.patch.object(db_writer, "insert_rows", return_value=3) as mock_insert:
                    shop = {
                        "shop_id": "1", "shop_reference": "035", "pos_id": "pos4",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    run_module.sync_shop(shop, forced_date=__import__("datetime").date(2026, 11, 10))

                    self.assertTrue(mock_insert.called)
                    args, _ = mock_insert.call_args
                    self.assertEqual(args[0], "035")  # shop_reference
                    self.assertEqual(len(args[1]), 3)  # les 3 lignes de cette tranche

                    # Le CSV est quand même produit normalement, en plus de la DB
                    files = [f for f in os.listdir(output_dir) if not f.startswith(".")]
                    self.assertEqual(len(files), 1)
        finally:
            server.shutdown()

    def test_db_failure_prevents_csv_promotion_and_retries(self):
        """Si l'insertion DB échoue, le CSV de cette tranche ne doit jamais être promu en
        fichier final (même garantie que l'échec de réconciliation RPOS) — et chunked_sync
        retente (MAX_SHOP_ATTEMPTS), donc l'exception finit par remonter après épuisement."""
        server, base_url = start_fake_server(make_rows(2))
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state.json")
                output_dir = os.path.join(tmp, "output")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_module, "OUTPUT_DIR", output_dir), \
                     mock.patch.object(run_module, "MAX_SHOP_ATTEMPTS", 1), \
                     mock.patch.object(run_module.chunked_sync, "MAX_SHOP_ATTEMPTS", 1), \
                     mock.patch.object(db_writer, "is_configured", return_value=True), \
                     mock.patch.object(db_writer, "insert_rows", side_effect=RuntimeError("DB indisponible")):
                    shop = {
                        "shop_id": "1", "shop_reference": "035", "pos_id": "pos4",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    with self.assertRaises(RuntimeError):
                        run_module.sync_shop(shop, forced_date=__import__("datetime").date(2026, 11, 10))

                    files = [f for f in os.listdir(output_dir) if not f.startswith(".")]
                    self.assertEqual(files, [])  # aucun fichier final promu
        finally:
            server.shutdown()


class TestSalesParallelProcessing(unittest.TestCase):
    """Vérifie _process_shop() + le verrou par magasin (prefix="sales") pour run.py — même
    principe que tests.test_stock_run_end_to_end.TestStockParallelProcessing, confirmé
    explicitement par l'utilisateur le 2026-11-22 pour les ventes aussi."""

    def test_multiple_shops_processed_via_executor_independently(self):
        server, base_url = start_fake_server(
            make_rows(2),
            shops=[{"id": "uuid-035", "reference": "035", "name": "Magasin test"}],
        )
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state.json")
                output_dir = os.path.join(tmp, "output")
                lock_dir = os.path.join(tmp, "locks")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_module, "OUTPUT_DIR", output_dir), \
                     mock.patch.object(shop_lock, "LOCK_DIR", lock_dir):
                    good_shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    bad_shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "999",
                        "base_url": "https://inconnu.invalid", "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    with RunLogger("sync") as logger:
                        with ThreadPoolExecutor(max_workers=2) as executor:
                            futures = [
                                executor.submit(run_module._process_shop, good_shop, logger, "sync"),
                                executor.submit(run_module._process_shop, bad_shop, logger, "sync"),
                            ]
                            for future in as_completed(futures):
                                future.result()

                    self.assertEqual([s["shop_reference"] for s in logger.ok_shops], ["035"])
                    self.assertEqual([ref for ref, _ in logger.failed_shops], ["999"])
        finally:
            server.shutdown()

    def test_shop_already_locked_is_skipped_not_reprocessed(self):
        server, base_url = start_fake_server(
            make_rows(2),
            shops=[{"id": "uuid-035", "reference": "035", "name": "Magasin test"}],
        )
        try:
            with tempfile.TemporaryDirectory() as tmp:
                state_file = os.path.join(tmp, "sync_state.json")
                output_dir = os.path.join(tmp, "output")
                lock_dir = os.path.join(tmp, "locks")
                with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                     mock.patch.object(run_module, "OUTPUT_DIR", output_dir), \
                     mock.patch.object(shop_lock, "LOCK_DIR", lock_dir):
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    self.assertTrue(shop_lock.acquire("035", prefix="sales"))  # simule une exécution déjà en cours

                    with RunLogger("sync") as logger:
                        run_module._process_shop(shop, logger, "sync")

                    self.assertEqual(logger.ok_shops, [])
                    self.assertEqual(logger.failed_shops, [])
        finally:
            server.shutdown()

    def test_sales_lock_does_not_block_stock_lock_for_same_shop(self):
        """Le lock "sales" ne doit jamais empêcher le lock "stock" sur le même magasin (deux
        flux indépendants, cf. run_stock.py)."""
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(shop_lock, "LOCK_DIR", tmp):
                self.assertTrue(shop_lock.acquire("035", prefix="sales"))
                self.assertTrue(shop_lock.acquire("035", prefix="stock"))


if __name__ == "__main__":
    unittest.main()
