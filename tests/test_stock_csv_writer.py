"""Vérifie stock_csv_writer.py : header, mapping des champs RPOS, formatage de date, append."""
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import stock_csv_writer


class TestStockCsvWriter(unittest.TestCase):
    def test_writes_header_and_row(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "out.csv")
            stock_csv_writer.write_rows(path, [{
                "product_ean": "123456", "product_label_1": "Article Test",
                "stock_move_type": 10, "stock_move_type_label": "Casse",
                "quantity": "5", "previous_quantity": "20",
                "date": "2026-11-17T10:00:00.278425", "selling_price": "500.00",
                "comment": "cassé en rayon",
            }])
            with open(path, encoding="utf-8", newline="") as f:
                content = f.read()
            lines = content.split("\r\n")
            self.assertEqual(lines[0], ";".join(stock_csv_writer.HEADER))
            self.assertIn("123456", lines[1])
            self.assertIn("Article Test", lines[1])
            self.assertIn("Casse", lines[1])
            self.assertIn("2026-11-17 10:00:00", lines[1])  # T remplacé par espace, microsecondes tronquées

    def test_missing_type_label_does_not_crash(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "out.csv")
            stock_csv_writer.write_rows(path, [{
                "product_ean": "1", "product_label_1": "X", "stock_move_type": 999,
                "quantity": "1", "previous_quantity": "1", "date": "2026-11-17T10:00:00",
            }])
            with open(path, encoding="utf-8") as f:
                content = f.read()
            self.assertIn("999", content)  # le code est écrit même si pas de libellé fourni par l'API

    def test_append_does_not_repeat_header(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "out.csv")
            row = {"product_ean": "1", "product_label_1": "X", "stock_move_type": 1,
                   "stock_move_type_label": "Vente",
                   "quantity": "1", "previous_quantity": "0", "date": "2026-11-17T10:00:00"}
            stock_csv_writer.write_rows(path, [row], append=True)
            stock_csv_writer.write_rows(path, [row], append=True)
            with open(path, encoding="utf-8") as f:
                content = f.read()
            self.assertEqual(content.count(";".join(stock_csv_writer.HEADER)), 1)


if __name__ == "__main__":
    unittest.main()
