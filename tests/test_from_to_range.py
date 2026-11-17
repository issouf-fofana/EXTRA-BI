"""Vérifie --from/--to (plage de dates exacte, par opposition à --date qui ne prend qu'un seul
jour) — demande explicite du 2026-11-17 : "pour les date je mets date de debut et fin comment ?"
"""
import os
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import run as run_module
import chunked_sync
import sync_state
from fake_rpos_server import start_fake_server, VALID_USER, VALID_PASSWORD


def make_rows(n: int) -> list:
    return [
        {"ean": f"EAN{i}", "label_1": "A", "quantity": "1", "total_excl_tax": "10",
         "total_incl_tax": "11", "date": "2026-01-01T00:00:00"}
        for i in range(n)
    ]


class TestParseForcedRange(unittest.TestCase):
    def test_no_flags_returns_none(self):
        self.assertIsNone(chunked_sync.parse_forced_range(["run.py", "sync"]))

    def test_from_and_to_day_only(self):
        start, end = chunked_sync.parse_forced_range(
            ["run.py", "sync", "--from", "01-11-2026", "--to", "05-11-2026"]
        )
        self.assertEqual(start, datetime(2026, 11, 1, 0, 0, 0, tzinfo=timezone.utc))
        # --to sans heure doit couvrir TOUTE la journée du 5, pas juste jusqu'à son 00:00:00
        self.assertEqual(end, datetime(2026, 11, 5, 23, 59, 59, 999999, tzinfo=timezone.utc))

    def test_from_and_to_with_time(self):
        start, end = chunked_sync.parse_forced_range(
            ["run.py", "sync", "--from", "01-11-2026 08:00", "--to", "01-11-2026 14:30"]
        )
        self.assertEqual(start, datetime(2026, 11, 1, 8, 0, tzinfo=timezone.utc))
        self.assertEqual(end, datetime(2026, 11, 1, 14, 30, tzinfo=timezone.utc))

    def test_from_without_to_raises(self):
        with self.assertRaises(ValueError):
            chunked_sync.parse_forced_range(["run.py", "sync", "--from", "01-11-2026"])

    def test_to_without_from_raises(self):
        with self.assertRaises(ValueError):
            chunked_sync.parse_forced_range(["run.py", "sync", "--to", "05-11-2026"])

    def test_from_after_to_raises(self):
        with self.assertRaises(ValueError):
            chunked_sync.parse_forced_range(
                ["run.py", "sync", "--from", "10-11-2026", "--to", "05-11-2026"]
            )

    def test_invalid_format_raises(self):
        with self.assertRaises(ValueError):
            chunked_sync.parse_forced_range(
                ["run.py", "sync", "--from", "2026-11-01", "--to", "05-11-2026"]
            )


class TestSyncShopWithForcedRange(unittest.TestCase):
    def _isolated(self, tmp):
        return (
            mock.patch.object(sync_state, "STATE_FILE", os.path.join(tmp, "sync_state.json")),
            mock.patch.object(run_module, "OUTPUT_DIR", os.path.join(tmp, "output")),
        )

    def test_forced_range_fetches_exact_period_and_does_not_touch_state(self):
        server, base_url = start_fake_server(make_rows(2))
        try:
            with tempfile.TemporaryDirectory() as tmp:
                with self._isolated(tmp)[0], self._isolated(tmp)[1]:
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "110",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    forced_range = (
                        datetime(2026, 11, 1, tzinfo=timezone.utc),
                        datetime(2026, 11, 3, 23, 59, 59, tzinfo=timezone.utc),
                    )
                    run_module.sync_shop(shop, forced_range=forced_range)

                    # 3 jours (1, 2, 3 novembre) -> 3 tranches internes, mais fusionnées en UN
                    # SEUL fichier final par magasin (demande explicite du 2026-11-17).
                    output_dir = os.path.join(tmp, "output")
                    files = [f for f in os.listdir(output_dir) if f.endswith(".csv")]
                    self.assertEqual(len(files), 1)
                    with open(os.path.join(output_dir, files[0]), newline="", encoding="utf-8") as f:
                        content = f.read()
                    self.assertEqual(content.count(";1;"), 6)  # 2 lignes x 3 tranches, header unique
                    # --from/--to ne doit jamais toucher last_synced_until
                    self.assertIsNone(sync_state.get_last_synced_until("110"))
        finally:
            server.shutdown()


if __name__ == "__main__":
    unittest.main()
