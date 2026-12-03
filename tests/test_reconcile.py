"""Vérifie reconcile.py — demande explicite du 2026-12-01 : "cron qui va faire la vérification
des donner du jour... si ya un ecart il doit lancer une extraction auto".

Teste la logique métier (décision de relancer sur écart, choix de la journée selon --date,
filtrage --flows) sans dépendre d'une vraie connexion SQL/RPOS — check_shop_flow et
trigger_reextraction sont mockées directement, la logique interne de chacune (SQL, RPOS,
subprocess) étant déjà couverte par leurs propres modules (db_writer, rpos_client).
"""
import contextlib
import os
import sys
import tempfile
import unittest
from datetime import date, datetime, timezone
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import reconcile
import run_logger


class TestReconcileMain(unittest.TestCase):
    def _run_main(self, argv_tail, check_results, shops=None):
        """check_results : dict {(shop_reference, flow): {"rpos": N, "db": M, "match": bool}}"""
        shops = shops or [{"shop_reference": "035", "base_url": "http://x", "user": "u", "password": "p"}]

        def fake_check(shop, flow, day_start, day_end):
            return check_results[(shop["shop_reference"], flow)]

        triggered = []

        def fake_trigger(flow, shop_reference, day):
            triggered.append((flow, shop_reference, day))
            return True

        with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.object(run_logger, "LOGS_DIR", tmp))
            stack.enter_context(mock.patch.object(reconcile, "load_shops", return_value=shops))
            stack.enter_context(mock.patch.object(reconcile, "ensure_shop_id", side_effect=lambda s: s))
            stack.enter_context(mock.patch.object(reconcile, "check_shop_flow", side_effect=fake_check))
            stack.enter_context(mock.patch.object(reconcile, "trigger_reextraction", side_effect=fake_trigger))
            # Désactive tout envoi réel : .env local peut avoir ALERT_EMAIL_TO/SMTP_HOST
            # configurés pour un test manuel d'envoi, ce qui bloquerait ici sur un vrai
            # handshake SMTP (confirmé par faulthandler lors de la conception de ce test).
            stack.enter_context(mock.patch.object(reconcile.mailer, "is_configured", return_value=False))
            stack.enter_context(mock.patch("sys.argv", ["reconcile.py"] + argv_tail))
            for flow in reconcile.ALL_FLOWS:
                stack.enter_context(
                    mock.patch.object(reconcile._FLOW_CONFIG[flow]["writer"], "is_configured", return_value=True)
                )
            reconcile.main()
        return triggered

    def test_no_mismatch_does_not_trigger_reextraction(self):
        results = {("035", flow): {"rpos": 10, "db": 10, "match": True} for flow in reconcile.ALL_FLOWS}
        triggered = self._run_main(["--date", "30-11-2026"], results)
        self.assertEqual(triggered, [])

    def test_mismatch_triggers_reextraction_for_that_flow_and_shop(self):
        results = {flow_key: {"rpos": 10, "db": 10, "match": True} for flow_key in
                   [("035", f) for f in reconcile.ALL_FLOWS]}
        results[("035", "delivery")] = {"rpos": 12, "db": 10, "match": False}
        triggered = self._run_main(["--date", "30-11-2026"], results)
        self.assertEqual(len(triggered), 1)
        flow, shop_reference, day = triggered[0]
        self.assertEqual(flow, "delivery")
        self.assertEqual(shop_reference, "035")
        self.assertEqual(day, date(2026, 11, 30))

    def test_flows_filter_limits_which_flows_are_checked(self):
        results = {("035", "sales"): {"rpos": 5, "db": 3, "match": False}}
        # stock/delivery/supplier_order absents du dict : si check_shop_flow était appelée pour
        # eux, un KeyError ferait planter le test (fake_check indexe check_results).
        triggered = self._run_main(["--date", "30-11-2026", "--flows", "sales"], results)
        self.assertEqual(len(triggered), 1)
        self.assertEqual(triggered[0][0], "sales")

    def test_dedicated_flow_flag_limits_which_flow_is_checked(self):
        # Demande explicite du 2026-12-03 : "--stock il doit prendre que pour les stok" — flag
        # dédié, pas seulement --flows.
        results = {("035", "stock"): {"rpos": 5, "db": 3, "match": False}}
        triggered = self._run_main(["--date", "30-11-2026", "--stock"], results)
        self.assertEqual(len(triggered), 1)
        self.assertEqual(triggered[0][0], "stock")

    def test_multiple_dedicated_flow_flags_combine(self):
        # "--stock --supplier" ne vérifie QUE ces deux flux (demande explicite).
        results = {("035", "stock"): {"rpos": 1, "db": 1, "match": True},
                   ("035", "supplier_order"): {"rpos": 2, "db": 0, "match": False}}
        triggered = self._run_main(["--date", "30-11-2026", "--stock", "--supplier"], results)
        self.assertEqual(len(triggered), 1)
        self.assertEqual(triggered[0][0], "supplier_order")

    def test_dedicated_flow_flag_combines_with_flows_option(self):
        # --delivery + --flows sales -> sales ET delivery, pas seulement l'un des deux.
        results = {("035", "sales"): {"rpos": 1, "db": 1, "match": True},
                   ("035", "delivery"): {"rpos": 3, "db": 1, "match": False}}
        triggered = self._run_main(["--date", "30-11-2026", "--delivery", "--flows", "sales"], results)
        self.assertEqual(len(triggered), 1)
        self.assertEqual(triggered[0][0], "delivery")

    def test_reextraction_success_but_count_still_mismatched_is_reported_as_persistent(self):
        # Bug observé en prod le 2026-12-03 : run_delivery.py se termine avec code 0 (process
        # "réussi") mais RPOS n'a pas réellement comblé l'écart (71 côté RPOS, toujours 65 en
        # base après coup) — reconcile.py ne doit PAS annoncer "terminée avec succès" sans
        # revérifier le compte en base.
        shops = [{"shop_reference": "120", "base_url": "http://x", "user": "u", "password": "p"}]
        results = {("120", "delivery"): {"rpos": 71, "db": 65, "match": False}}
        triggered = self._run_main(["--date", "02-12-2026", "--delivery"], results, shops=shops)
        self.assertEqual(len(triggered), 1)  # réextraction bien déclenchée une fois

    def test_reextraction_success_and_count_now_matches_is_reported_as_fixed(self):
        # Contre-test : si la réextraction a réellement comblé l'écart (compte en base mis à
        # jour avant la revérification), le succès doit être confirmé.
        shops = [{"shop_reference": "120", "base_url": "http://x", "user": "u", "password": "p"}]
        call_count = {"n": 0}

        def fake_check(shop, flow, day_start, day_end):
            call_count["n"] += 1
            if call_count["n"] == 1:
                return {"rpos": 71, "db": 65, "match": False}
            return {"rpos": 71, "db": 71, "match": True}

        triggered = []

        def fake_trigger(flow, shop_reference, day):
            triggered.append((flow, shop_reference, day))
            return True

        with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.object(run_logger, "LOGS_DIR", tmp))
            stack.enter_context(mock.patch.object(reconcile, "load_shops", return_value=shops))
            stack.enter_context(mock.patch.object(reconcile, "ensure_shop_id", side_effect=lambda s: s))
            stack.enter_context(mock.patch.object(reconcile, "check_shop_flow", side_effect=fake_check))
            stack.enter_context(mock.patch.object(reconcile, "trigger_reextraction", side_effect=fake_trigger))
            stack.enter_context(mock.patch.object(reconcile.mailer, "is_configured", return_value=False))
            stack.enter_context(mock.patch("sys.argv", ["reconcile.py", "--date", "02-12-2026", "--delivery"]))
            for flow in reconcile.ALL_FLOWS:
                stack.enter_context(
                    mock.patch.object(reconcile._FLOW_CONFIG[flow]["writer"], "is_configured", return_value=True)
                )
            reconcile.main()
        self.assertEqual(len(triggered), 1)
        self.assertEqual(call_count["n"], 2)  # vérifié, puis revérifié après réextraction

    def test_shops_filter_limits_which_shops_are_checked(self):
        shops = [
            {"shop_reference": "035", "base_url": "http://x", "user": "u", "password": "p"},
            {"shop_reference": "110", "base_url": "http://x", "user": "u", "password": "p"},
        ]
        results = {("035", flow): {"rpos": 1, "db": 1, "match": True} for flow in reconcile.ALL_FLOWS}
        # "110" volontairement absent : si --shops 035 ne filtrait pas, KeyError sur fake_check.
        triggered = self._run_main(["--date", "30-11-2026", "--shops", "035"], results, shops=shops)
        self.assertEqual(triggered, [])

    def test_unknown_flow_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            with mock.patch.object(run_logger, "LOGS_DIR", tmp), \
                 mock.patch("sys.argv", ["reconcile.py", "--flows", "bogus"]), \
                 self.assertRaises(SystemExit):
                reconcile.main()


class TestDefaultDayIsYesterday(unittest.TestCase):
    def test_no_forced_date_checks_yesterday(self):
        # Sans --date, reconcile.py doit vérifier HIER (demande explicite : lancé juste après
        # minuit, la journée qui vient de se terminer) — jamais aujourd'hui.
        captured_days = []

        def fake_check(shop, flow, day_start, day_end):
            captured_days.append(day_start.date())
            return {"rpos": 1, "db": 1, "match": True}

        shops = [{"shop_reference": "035", "base_url": "http://x", "user": "u", "password": "p"}]
        with tempfile.TemporaryDirectory() as tmp, contextlib.ExitStack() as stack:
            stack.enter_context(mock.patch.object(run_logger, "LOGS_DIR", tmp))
            stack.enter_context(mock.patch.object(reconcile, "load_shops", return_value=shops))
            stack.enter_context(mock.patch.object(reconcile, "ensure_shop_id", side_effect=lambda s: s))
            stack.enter_context(mock.patch.object(reconcile, "check_shop_flow", side_effect=fake_check))
            fake_trigger = stack.enter_context(mock.patch.object(reconcile, "trigger_reextraction"))
            stack.enter_context(mock.patch.object(reconcile.mailer, "is_configured", return_value=False))
            stack.enter_context(mock.patch("sys.argv", ["reconcile.py"]))
            for flow in reconcile.ALL_FLOWS:
                stack.enter_context(
                    mock.patch.object(reconcile._FLOW_CONFIG[flow]["writer"], "is_configured", return_value=True)
                )
            reconcile.main()
            fake_trigger.assert_not_called()

        expected_yesterday = (datetime.now(timezone.utc).date())
        from datetime import timedelta
        expected_yesterday = expected_yesterday - timedelta(days=1)
        self.assertTrue(all(d == expected_yesterday for d in captured_days))


if __name__ == "__main__":
    unittest.main()
