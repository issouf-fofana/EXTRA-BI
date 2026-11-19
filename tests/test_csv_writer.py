import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from csv_writer import write_rows, HEADER


class TestCsvWriter(unittest.TestCase):
    def test_write_rows_with_header(self):
        with tempfile.TemporaryDirectory() as tmp:
            file_path = os.path.join(tmp, "out.csv")
            rows = [{
                "ean": "100456590", "label_1": "ESCALOPE DE POULET", "quantity": "2",
                "total_excl_tax": "1500.00", "total_incl_tax": "1770.00", "date": "2026-11-17T10:23:00",
                "receipt": {"nb": 11530, "series": 2, "id": "c60fd8cc-5629-4e0e-9c3a-9f7bd285e166"},
                "department": {"code": "10105320104", "name": "EAUX MINERALES PLATES LOC"},
            }]
            write_rows(file_path, rows, shop_reference="035")
            with open(file_path, "r", newline="", encoding="utf-8") as f:
                content = f.read()
            lines = content.strip().split("\r\n")
            self.assertEqual(lines[0], ";".join(HEADER))
            self.assertIn("035;;11530;2;c60fd8cc-5629-4e0e-9c3a-9f7bd285e166;2026-11-17 10:23:00;"
                          "10105320104;EAUX MINERALES PLATES LOC", lines[1])
            self.assertIn("100456590", lines[1])
            self.assertIn("ESCALOPE DE POULET", lines[1])

    def test_append_does_not_duplicate_header(self):
        with tempfile.TemporaryDirectory() as tmp:
            file_path = os.path.join(tmp, "out.csv")
            row1 = [{"ean": "1", "label_1": "A", "quantity": "1", "total_excl_tax": "10", "total_incl_tax": "11", "date": "2026-01-01T00:00:00"}]
            row2 = [{"ean": "2", "label_1": "B", "quantity": "1", "total_excl_tax": "20", "total_incl_tax": "22", "date": "2026-01-02T00:00:00"}]
            write_rows(file_path, row1, shop_reference="035", append=True)
            write_rows(file_path, row2, shop_reference="035", append=True)
            with open(file_path, "r", encoding="utf-8") as f:
                content = f.read()
            self.assertEqual(content.count(";".join(HEADER)), 1)
            self.assertIn("2026-01-01 00:00:00", content)
            self.assertIn("2026-01-02 00:00:00", content)

    def test_semicolon_in_label_is_escaped(self):
        with tempfile.TemporaryDirectory() as tmp:
            file_path = os.path.join(tmp, "out.csv")
            rows = [{"ean": "1", "label_1": "A; B", "quantity": "1", "total_excl_tax": "10", "total_incl_tax": "11", "date": "2026-01-01T00:00:00"}]
            write_rows(file_path, rows, shop_reference="035")
            with open(file_path, "r", encoding="utf-8") as f:
                content = f.read()
            self.assertIn('"A; B"', content)

    def test_receipt_info_fills_caisse_caissier_loyalty(self):
        with tempfile.TemporaryDirectory() as tmp:
            file_path = os.path.join(tmp, "out.csv")
            rows = [{
                "ean": "1", "label_1": "A", "quantity": "1", "total_excl_tax": "10",
                "total_incl_tax": "11", "date": "2026-01-01T00:00:00",
                "receipt": {"nb": 100, "series": 1, "id": "ticket-1"},
            }]
            receipt_info_by_id = {
                "ticket-1": {
                    "pos": {"code": "003"},
                    "cashier": {"name": "JANE DOE", "code": "4151"},
                    "loyalty_card_number": "CARD123",
                }
            }
            write_rows(file_path, rows, shop_reference="035", receipt_info_by_id=receipt_info_by_id)
            with open(file_path, "r", encoding="utf-8") as f:
                content = f.read()
            self.assertIn("035;003;100;1;ticket-1", content)
            self.assertIn("JANE DOE;4151;JANE DOE;4151", content)  # caissier dupliqué en vendeur
            self.assertIn("CARD123", content)

    def test_missing_receipt_info_leaves_columns_empty(self):
        with tempfile.TemporaryDirectory() as tmp:
            file_path = os.path.join(tmp, "out.csv")
            rows = [{
                "ean": "1", "label_1": "A", "quantity": "1", "total_excl_tax": "10",
                "total_incl_tax": "11", "date": "2026-01-01T00:00:00",
                "receipt": {"nb": 100, "series": 1, "id": "ticket-unknown"},
            }]
            write_rows(file_path, rows, shop_reference="035")  # pas de receipt_info_by_id
            with open(file_path, "r", encoding="utf-8") as f:
                content = f.read()
            self.assertIn("035;;100;1;ticket-unknown", content)


if __name__ == "__main__":
    unittest.main()
