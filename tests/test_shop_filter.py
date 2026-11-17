"""Vérifie le filtre --shops (demande explicite du 2026-11-17 : "je dois avoir la possibilité
de choisi un pou plusieur magasin si j'veux pas extraire tout") : parsing de l'option, filtrage
réel de la liste de magasins, erreur explicite sur un code inconnu, et cohabitation avec --date
(sync) et le jours positionnel (backfill) quel que soit l'ordre des arguments.
"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import run as run_module


SHOPS = [
    {"pos_id": "pos4", "shop_reference": "035", "base_url": "https://pos4"},
    {"pos_id": "pos1", "shop_reference": "110", "base_url": "https://pos1"},
    {"pos_id": "pos6", "shop_reference": "220", "base_url": "https://pos6"},
]


class TestShopFilterParsing(unittest.TestCase):
    def test_no_flag_returns_none(self):
        self.assertIsNone(run_module._parse_shop_filter(["run.py", "sync"]))

    def test_single_shop(self):
        self.assertEqual(run_module._parse_shop_filter(["run.py", "sync", "--shops", "035"]), {"035"})

    def test_multiple_shops(self):
        self.assertEqual(
            run_module._parse_shop_filter(["run.py", "sync", "--shops", "035,110,220"]),
            {"035", "110", "220"},
        )

    def test_tolerates_spaces_around_commas(self):
        self.assertEqual(
            run_module._parse_shop_filter(["run.py", "sync", "--shops", "035, 110 , 220"]),
            {"035", "110", "220"},
        )

    def test_missing_value_raises(self):
        with self.assertRaises(ValueError):
            run_module._parse_shop_filter(["run.py", "sync", "--shops"])

    def test_empty_value_raises(self):
        with self.assertRaises(ValueError):
            run_module._parse_shop_filter(["run.py", "sync", "--shops", ""])


class TestFilterShops(unittest.TestCase):
    def test_no_filter_returns_all(self):
        self.assertEqual(run_module._filter_shops(SHOPS, None), SHOPS)

    def test_filters_to_requested_shops(self):
        result = run_module._filter_shops(SHOPS, {"035", "220"})
        self.assertEqual([s["shop_reference"] for s in result], ["035", "220"])

    def test_single_shop_filter(self):
        result = run_module._filter_shops(SHOPS, {"110"})
        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["shop_reference"], "110")

    def test_unknown_shop_code_raises_with_clear_message(self):
        with self.assertRaises(ValueError) as ctx:
            run_module._filter_shops(SHOPS, {"035", "999"})
        self.assertIn("999", str(ctx.exception))


class TestPositionalArgs(unittest.TestCase):
    def test_days_before_shops_flag(self):
        argv = ["run.py", "backfill", "30", "--shops", "035,110"]
        self.assertEqual(run_module._positional_args(argv), ["30"])

    def test_shops_flag_before_days(self):
        argv = ["run.py", "backfill", "--shops", "035,110", "30"]
        self.assertEqual(run_module._positional_args(argv), ["30"])

    def test_no_positional_at_all(self):
        argv = ["run.py", "backfill", "--shops", "035"]
        self.assertEqual(run_module._positional_args(argv), [])

    def test_no_flags_at_all(self):
        argv = ["run.py", "backfill", "30"]
        self.assertEqual(run_module._positional_args(argv), ["30"])


if __name__ == "__main__":
    unittest.main()
