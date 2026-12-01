"""Vérifie run_logger.py (log fichier horodaté + résumé structuré, demande explicite du
2026-11-17 : "je dois voir les log aussi... je logger tout").
"""
import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import run_logger
import job_logger


class TestRunLogger(unittest.TestCase):
    def test_writes_log_file_with_printed_content(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(run_logger, "LOGS_DIR", tmp):
                with run_logger.RunLogger("sync") as logger:
                    print("ligne de test")

                self.assertTrue(os.path.exists(logger.file_path))
                with open(logger.file_path, encoding="utf-8") as f:
                    content = f.read()
                self.assertIn("ligne de test", content)
                self.assertIn("=== Démarrage", content)
                self.assertIn("=== Résumé ===", content)

    def test_shop_prefixed_lines_go_to_their_own_file_not_recap(self):
        # Demande explicite du 2026-12-01 : "les log il doit fait une ligne par magasin sinon
        # actu tout es melangé... on ne suit pas bien les log" — une ligne préfixée [XXX] (même
        # format que TOUS les print() existants dans run_*.py/chunked_sync.py) va UNIQUEMENT
        # dans le fichier de ce magasin, jamais dans le récap global.
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(run_logger, "LOGS_DIR", tmp):
                with run_logger.RunLogger("delivery_sync") as logger:
                    print("[035] synchro réceptions 2026-11-29 -> 2026-11-30")
                    print("[110] synchro réceptions 2026-11-29 -> 2026-11-30")
                    print("Base SQL Server configurée : ...")

            shop_035_path = os.path.join(logger.run_dir, "035_log_delivery_sync_" + logger._day_stamp + ".txt")
            shop_110_path = os.path.join(logger.run_dir, "110_log_delivery_sync_" + logger._day_stamp + ".txt")
            self.assertTrue(os.path.exists(shop_035_path))
            self.assertTrue(os.path.exists(shop_110_path))

            with open(shop_035_path, encoding="utf-8") as f:
                shop_035_content = f.read()
            self.assertIn("[035] synchro réceptions", shop_035_content)
            self.assertNotIn("[110]", shop_035_content)
            self.assertNotIn("Base SQL Server configurée", shop_035_content)

            with open(logger.file_path, encoding="utf-8") as f:
                recap_content = f.read()
            self.assertIn("Base SQL Server configurée", recap_content)
            self.assertNotIn("[035] synchro réceptions", recap_content)
            self.assertNotIn("[110] synchro réceptions", recap_content)

    def test_logs_organized_by_day_then_by_run(self):
        # logs/log_<AAAA_MM_JJ>/<mode>_<horodatage>/ — jamais deux exécutions ne s'écrasent, et
        # tout ce qui concerne une journée reste groupé.
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(run_logger, "LOGS_DIR", tmp):
                with run_logger.RunLogger("stock_sync") as logger:
                    print("[035] test")
            day_dir = os.path.dirname(logger.run_dir)
            self.assertTrue(os.path.basename(day_dir).startswith("log_"))
            self.assertTrue(os.path.basename(logger.run_dir).startswith("stock_sync_"))
            self.assertEqual(os.path.dirname(day_dir), tmp)

    def test_print_still_goes_to_real_stdout(self):
        # Le logger ne doit JAMAIS remplacer la sortie console — seulement la dupliquer.
        import io
        captured = io.StringIO()
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(run_logger, "LOGS_DIR", tmp), \
                 mock.patch("sys.stdout", captured):
                # Le logger capture sys.stdout à l'entrée du `with` — on doit donc patcher
                # AVANT, pour que _real_stdout pointe vers notre buffer capturé.
                with run_logger.RunLogger("sync") as logger:
                    print("visible aussi en console")
        self.assertIn("visible aussi en console", captured.getvalue())

    def test_summary_lists_ok_and_failed_shops(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(run_logger, "LOGS_DIR", tmp):
                with run_logger.RunLogger("sync") as logger:
                    logger.record_shop_ok("035", 150)
                    logger.record_shop_ok("110", 300)
                    logger.record_shop_failed("412", "RPOS timeout")

                self.assertFalse(logger.has_errors() is False and len(logger.failed_shops) > 0)
                self.assertTrue(logger.has_errors())
                with open(logger.file_path, encoding="utf-8") as f:
                    content = f.read()
                self.assertIn("Magasins OK : 2", content)
                self.assertIn("450 ligne(s)", content)  # 150 + 300
                self.assertIn("Magasins EN ÉCHEC : 1", content)
                self.assertIn("[412] RPOS timeout", content)

    def test_no_errors_when_all_shops_ok(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(run_logger, "LOGS_DIR", tmp):
                with run_logger.RunLogger("sync") as logger:
                    logger.record_shop_ok("035", 10)
                self.assertFalse(logger.has_errors())

    def test_email_body_contains_log_path_and_failures(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(run_logger, "LOGS_DIR", tmp):
                with run_logger.RunLogger("backfill") as logger:
                    logger.record_shop_failed("050", "erreur réseau")
                body = logger.render_email_body()
        self.assertIn("050", body)
        self.assertIn("erreur réseau", body)
        self.assertIn(logger.file_path, body)
        self.assertIn("Statut : ÉCHEC", body)

    def test_summary_includes_per_shop_period_and_db_detail(self):
        # Demande explicite du 2026-11-30 : récap final avec, pour chaque magasin, la période
        # RPOS interrogée, le nombre récupéré, le nombre inséré/mis à jour en base, et les heures
        # de début/fin réelles du traitement de ce magasin.
        from datetime import datetime, timezone
        start = datetime(2026, 11, 29, 0, 0, 0, tzinfo=timezone.utc)
        end = datetime(2026, 11, 30, 8, 28, 0, tzinfo=timezone.utc)
        shop_started = datetime(2026, 11, 30, 8, 30, 0, tzinfo=timezone.utc)
        shop_ended = datetime(2026, 11, 30, 8, 31, 5, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(run_logger, "LOGS_DIR", tmp):
                with run_logger.RunLogger("sync") as logger:
                    logger.record_shop_ok(
                        "035", 42, period_start=start, period_end=end,
                        shop_started_at=shop_started, shop_ended_at=shop_ended,
                        db_inserted=40, detail="2 ligne(s) d'article",
                    )
                body = logger.render_email_body()
        self.assertIn("[035]", body)
        self.assertIn("42 ligne(s) récupérée(s)", body)
        self.assertIn("40 insérée(s)/mise(s) à jour en base", body)
        self.assertIn(start.isoformat(), body)
        self.assertIn(end.isoformat(), body)
        self.assertIn(shop_started.isoformat(), body)
        self.assertIn(shop_ended.isoformat(), body)
        self.assertIn("2 ligne(s) d'article", body)

    def test_writes_one_structured_summary_row_per_shop_on_exit(self):
        # Demande explicite du 2026-12-01 : table structurée (JobExecutionSummary), une ligne
        # par magasin, PAS le log brut déjà dans JobExecutionLogs — écrite une seule fois à la
        # fin de l'exécution (__exit__), jamais pendant.
        calls = []
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(run_logger, "LOGS_DIR", tmp), \
                 mock.patch.object(job_logger, "log_shop_summary", side_effect=lambda *a, **kw: calls.append((a, kw))):
                with run_logger.RunLogger("delivery_sync") as logger:
                    logger.record_shop_ok("035", 10, db_inserted=8)
                    logger.record_shop_failed("412", "RPOS timeout")

        self.assertEqual(len(calls), 2)
        ok_call = next(c for c in calls if c[0][1] == "035")
        self.assertEqual(ok_call[0][0], "delivery_sync")
        self.assertEqual(ok_call[0][2], "OK")
        self.assertEqual(ok_call[1]["total_recupere"], 10)
        self.assertEqual(ok_call[1]["total_insere"], 8)

        failed_call = next(c for c in calls if c[0][1] == "412")
        self.assertEqual(failed_call[0][2], "ECHEC")
        self.assertEqual(failed_call[1]["detail"], "RPOS timeout")

    def test_email_body_shows_ok_status_on_success(self):
        # Demande explicite du 2026-11-17 : "le mail etre en cas de success et echec le but est
        # de voir si l'execution est passer ou pas" — le corps de l'email doit clairement dire
        # "OK" quand tout s'est bien passé, pas seulement lister des erreurs.
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(run_logger, "LOGS_DIR", tmp):
                with run_logger.RunLogger("sync") as logger:
                    logger.record_shop_ok("035", 150)
                    logger.record_shop_ok("110", 300)
                body = logger.render_email_body()
        self.assertIn("Statut : OK", body)
        self.assertIn("Magasins OK : 2", body)
        self.assertIn("450 ligne(s)", body)
        self.assertIn("Magasins EN ÉCHEC : 0", body)


if __name__ == "__main__":
    unittest.main()
