import os
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import sync_state


class TestSyncState(unittest.TestCase):
    def test_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_file = os.path.join(tmp, "sync_state.json")
            with mock.patch.object(sync_state, "STATE_FILE", state_file):
                self.assertIsNone(sync_state.get_last_synced_until("035"))
                now = datetime(2026, 11, 17, 10, 0, 0, tzinfo=timezone.utc)
                sync_state.set_last_synced_until("035", now)
                got = sync_state.get_last_synced_until("035")
                self.assertEqual(got, now)

    def test_independent_shops(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_file = os.path.join(tmp, "sync_state.json")
            with mock.patch.object(sync_state, "STATE_FILE", state_file):
                d1 = datetime(2026, 1, 1, tzinfo=timezone.utc)
                d2 = datetime(2026, 2, 1, tzinfo=timezone.utc)
                sync_state.set_last_synced_until("035", d1)
                sync_state.set_last_synced_until("110", d2)
                self.assertEqual(sync_state.get_last_synced_until("035"), d1)
                self.assertEqual(sync_state.get_last_synced_until("110"), d2)


if __name__ == "__main__":
    unittest.main()
