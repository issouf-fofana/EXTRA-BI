"""Vérifie la période réellement récupérée par sync_shop(), suite à la clarification explicite
du 2026-11-17 : "le dernier 24H doit etre hier 00h a hier 23h59:59" (pas une fenêtre glissante
par rapport à l'heure de lancement) + l'ajout de --date pour forcer un jour calendaire précis.
"""
import os
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import run as run_module
import sync_state
from fake_rpos_server import start_fake_server, VALID_USER, VALID_PASSWORD


def make_rows(n: int) -> list:
    return [
        {"ean": f"EAN{i}", "label_1": "A", "quantity": "1", "total_excl_tax": "10",
         "total_incl_tax": "11", "date": "2026-01-01T00:00:00"}
        for i in range(n)
    ]


class TestSyncPeriod(unittest.TestCase):
    def _isolated(self, tmp):
        return (
            mock.patch.object(sync_state, "STATE_FILE", os.path.join(tmp, "sync_state.json")),
            mock.patch.object(run_module, "OUTPUT_DIR", os.path.join(tmp, "output")),
        )

    def test_first_sync_covers_yesterday_plus_today_so_far(self):
        # Pas d'historique connu pour ce magasin -> doit récupérer hier COMPLET (00:00:00)
        # jusqu'à MAINTENANT (pas seulement jusqu'à hier 23:59:59) — pensé pour le démarrage d'un
        # cron en prod : les heures déjà écoulées aujourd'hui avant ce 1er lancement ne doivent
        # pas être perdues jusqu'au 2e passage.
        server, base_url = start_fake_server(make_rows(3))
        try:
            with tempfile.TemporaryDirectory() as tmp:
                with self._isolated(tmp)[0], self._isolated(tmp)[1]:
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    fixed_now = datetime(2026, 11, 17, 14, 37, 22, tzinfo=timezone.utc)  # heure arbitraire, pas minuit
                    with mock.patch("run.datetime") as mocked_datetime:
                        mocked_datetime.now.return_value = fixed_now
                        mocked_datetime.side_effect = lambda *a, **kw: datetime(*a, **kw)
                        run_module.sync_shop(shop)

                    saved_until = sync_state.get_last_synced_until("035")
                    # last_synced_until doit être l'heure du lancement (14:37:22) MOINS la marge
                    # de sécurité (NOW_SAFETY_MARGIN_MINUTES), jamais la fin de la journée d'hier.
                    expected = fixed_now - timedelta(minutes=run_module.NOW_SAFETY_MARGIN_MINUTES)
                    self.assertEqual(saved_until, expected)
        finally:
            server.shutdown()

    def test_forced_date_fetches_exact_calendar_day(self):
        server, base_url = start_fake_server(make_rows(2))
        try:
            with tempfile.TemporaryDirectory() as tmp:
                with self._isolated(tmp)[0], self._isolated(tmp)[1]:
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "110",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    run_module.sync_shop(shop, forced_date=date(2026, 11, 10))

                    output_dir = os.path.join(tmp, "output")
                    files = [f for f in os.listdir(output_dir) if f.endswith(".csv")]
                    self.assertEqual(len(files), 1)
                    self.assertIn("2026-11-10T23-59-59", files[0])
        finally:
            server.shutdown()

    def test_forced_date_does_not_touch_last_synced_until(self):
        # Rejouer un jour précis (--date) ne doit JAMAIS modifier l'état de synchro incrémentale
        # normal du magasin — sinon la prochaine synchro régulière sauterait des données.
        server, base_url = start_fake_server(make_rows(1))
        try:
            with tempfile.TemporaryDirectory() as tmp:
                with self._isolated(tmp)[0], self._isolated(tmp)[1]:
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "412",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    self.assertIsNone(sync_state.get_last_synced_until("412"))
                    run_module.sync_shop(shop, forced_date=date(2026, 1, 1))
                    # Toujours None : --date n'avance jamais last_synced_until
                    self.assertIsNone(sync_state.get_last_synced_until("412"))
        finally:
            server.shutdown()

    def test_subsequent_sync_still_covers_yesterday_complete_not_just_delta(self):
        # Demande explicite du 2026-12-03 : "quand je fair sync il recupere les donner d'hier
        # 00h a auj 23h59" — TOUJOURS hier complet -> maintenant à CHAQUE lancement, même avec
        # un last_synced_until déjà connu (ancien comportement : fenêtre glissante étroite
        # last_synced_until - 30min une fois l'historique connu — changé explicitement).
        with tempfile.TemporaryDirectory() as tmp:
            with self._isolated(tmp)[0]:
                shop = {
                    "pos_id": "posT", "shop_id": "1", "shop_reference": "220",
                    "base_url": "http://unused", "user": VALID_USER, "password": VALID_PASSWORD,
                }
                # last_synced_until très récent (il y a 10 min) — avec l'ancien comportement,
                # la fenêtre serait restée étroite (10min + 30min overlap), jamais "hier 00h".
                fixed_now = datetime(2026, 11, 17, 14, 0, 0, tzinfo=timezone.utc)
                known_until = fixed_now - timedelta(minutes=10)
                sync_state.set_last_synced_until("220", known_until)

                captured = {}

                def fake_sync_or_backfill(shop, date_start, date_end, label, advance_state=True):
                    captured["date_start"] = date_start
                    captured["date_end"] = date_end
                    return 0

                with mock.patch("run.datetime") as mocked_datetime, \
                     mock.patch.object(run_module, "_sync_or_backfill", side_effect=fake_sync_or_backfill):
                    mocked_datetime.now.return_value = fixed_now
                    mocked_datetime.side_effect = lambda *a, **kw: datetime(*a, **kw)
                    run_module.sync_shop(shop)

                # Hier (16 novembre) à 00:00:00 — jamais known_until - 30min (16 novembre ici
                # serait resté le 17 à 13:40 avec l'ancien comportement).
                self.assertEqual(captured["date_start"], datetime(2026, 11, 16, 0, 0, 0, tzinfo=timezone.utc))
                expected_end = fixed_now - timedelta(minutes=run_module.NOW_SAFETY_MARGIN_MINUTES)
                self.assertEqual(captured["date_end"], expected_end)


if __name__ == "__main__":
    unittest.main()
