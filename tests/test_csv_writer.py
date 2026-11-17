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
            rows = [
                {"ean": "100456590", "label_1": "ESCALOPE DE POULET", "quantity": "2",
                 "total_excl_tax": "1500.00", "total_incl_tax": "1770.00", "date": "2026-11-17T10:23:00"},
            ]
            write_rows(file_path, rows)
            with open(file_path, "r", newline="", encoding="utf-8") as f:
                content = f.read()
            lines = content.strip().split("\r\n")
            self.assertEqual(lines[0], ";".join(HEADER))
            self.assertIn("100456590;ESCALOPE DE POULET;2;1500.00;1770.00;2026-11-17 10:23:00", lines[1])

    def test_append_does_not_duplicate_header(self):
        with tempfile.TemporaryDirectory() as tmp:
            file_path = os.path.join(tmp, "out.csv")
            row1 = [{"ean": "1", "label_1": "A", "quantity": "1", "total_excl_tax": "10", "total_incl_tax": "11", "date": "2026-01-01T00:00:00"}]
            row2 = [{"ean": "2", "label_1": "B", "quantity": "1", "total_excl_tax": "20", "total_incl_tax": "22", "date": "2026-01-02T00:00:00"}]
            write_rows(file_path, row1, append=True)
            write_rows(file_path, row2, append=True)
            with open(file_path, "r", encoding="utf-8") as f:
                content = f.read()
            self.assertEqual(content.count(";".join(HEADER)), 1)
            self.assertIn("1;A;1;10;11;2026-01-01 00:00:00", content)
            self.assertIn("2;B;1;20;22;2026-01-02 00:00:00", content)

    def test_semicolon_in_label_is_escaped(self):
        with tempfile.TemporaryDirectory() as tmp:
            file_path = os.path.join(tmp, "out.csv")
            rows = [{"ean": "1", "label_1": "A; B", "quantity": "1", "total_excl_tax": "10", "total_incl_tax": "11", "date": "2026-01-01T00:00:00"}]
            write_rows(file_path, rows)
            with open(file_path, "r", encoding="utf-8") as f:
                content = f.read()
            self.assertIn('"A; B"', content)


if __name__ == "__main__":
    unittest.main()
