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

    def test_retries_os_replace_on_transient_winerror_then_succeeds(self):
        # Observé en production (2026-12-04, Windows) : os.replace() peut échouer
        # ponctuellement avec [WinError 5] Accès refusé (antivirus/EDR scannant le fichier juste
        # après sa création) — un retry avec court délai doit absorber ça sans perdre l'écriture.
        with tempfile.TemporaryDirectory() as tmp:
            state_file = os.path.join(tmp, "sync_state.json")
            with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                 mock.patch.object(sync_state.time, "sleep"):
                real_replace = os.replace
                calls = {"n": 0}

                def flaky_replace(src, dst):
                    calls["n"] += 1
                    if calls["n"] < 3:
                        raise OSError(5, "Accès refusé")
                    return real_replace(src, dst)

                with mock.patch("os.replace", side_effect=flaky_replace):
                    now = datetime(2026, 12, 4, 10, 0, 0, tzinfo=timezone.utc)
                    sync_state.set_last_synced_until("035", now)

                self.assertEqual(calls["n"], 3)
                self.assertEqual(sync_state.get_last_synced_until("035"), now)

    def test_gives_up_after_max_attempts_and_raises(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_file = os.path.join(tmp, "sync_state.json")
            with mock.patch.object(sync_state, "STATE_FILE", state_file), \
                 mock.patch.object(sync_state.time, "sleep"), \
                 mock.patch("os.replace", side_effect=OSError(5, "Accès refusé")):
                now = datetime(2026, 12, 4, 10, 0, 0, tzinfo=timezone.utc)
                with self.assertRaises(OSError):
                    sync_state.set_last_synced_until("035", now)


if __name__ == "__main__":
    unittest.main()
