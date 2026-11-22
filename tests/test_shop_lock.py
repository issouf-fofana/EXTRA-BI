"""Vérifie shop_lock.py : acquire()/release() par magasin, et expiration automatique d'un lock
orphelin (process précédent planté/tué sans release()) — jamais de vraie synchro lancée ici."""
import os
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import shop_lock


class TestShopLock(unittest.TestCase):
    def test_acquire_succeeds_when_no_lock(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(shop_lock, "LOCK_DIR", tmp):
                self.assertTrue(shop_lock.acquire("035"))

    def test_acquire_fails_when_already_locked_by_someone_else(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(shop_lock, "LOCK_DIR", tmp):
                self.assertTrue(shop_lock.acquire("035"))
                self.assertFalse(shop_lock.acquire("035"))

    def test_release_allows_a_new_acquire(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(shop_lock, "LOCK_DIR", tmp):
                shop_lock.acquire("035")
                shop_lock.release("035")
                self.assertTrue(shop_lock.acquire("035"))

    def test_release_on_unlocked_shop_does_not_raise(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(shop_lock, "LOCK_DIR", tmp):
                shop_lock.release("999")  # jamais acquis — ne doit jamais lever

    def test_different_shops_do_not_interfere(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(shop_lock, "LOCK_DIR", tmp):
                self.assertTrue(shop_lock.acquire("035"))
                self.assertTrue(shop_lock.acquire("110"))  # magasin différent, pas bloqué

    def test_different_prefixes_do_not_interfere(self):
        """run.py (ventes, prefix="sales") et run_stock.py (stock, prefix="stock" par défaut) ne
        doivent jamais s'empêcher mutuellement de traiter le même magasin — deux flux
        indépendants, même principe que leurs fichiers sync_state.json déjà séparés."""
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(shop_lock, "LOCK_DIR", tmp):
                self.assertTrue(shop_lock.acquire("035", prefix="stock"))
                self.assertTrue(shop_lock.acquire("035", prefix="sales"))

    def test_stale_lock_is_treated_as_orphaned_and_reacquired(self):
        """Rencontré en conception le 2026-11-22 : un process précédent qui plante/est tué sans
        passer par release() laisserait sinon ce magasin ignoré indéfiniment."""
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(shop_lock, "LOCK_DIR", tmp), \
                 mock.patch.object(shop_lock, "LOCK_MAX_AGE_MINUTES", 0):
                shop_lock.acquire("035")
                time.sleep(0.05)  # dépasse largement LOCK_MAX_AGE_MINUTES=0
                self.assertTrue(shop_lock.acquire("035"))


if __name__ == "__main__":
    unittest.main()
