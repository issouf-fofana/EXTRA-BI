"""Vérifie stock_db_writer.py : même principe que test_db_writer.py (connexion factice, jamais
de vraie base touchée) mais anti-doublon sur [id mouvement] (UUID RPOS unique par mouvement),
pas une combinaison de champs comme pour les ventes.
"""
import os
import sys
import unittest
from decimal import Decimal
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import stock_db_writer


def make_rows(n: int) -> list:
    return [
        {
            "id": f"move-{i}", "product_ean": f"EAN{i}", "product_label_1": f"ARTICLE {i}",
            "stock_move_type": "19", "stock_move_type_label": "Vente",
            "quantity": "1", "previous_quantity": "10",
            "selling_price": "100.00", "buying_price_excl_tax": "80.00",
            "date": "2026-11-17T10:00:00.123456",
        }
        for i in range(n)
    ]


class FakeCursor:
    def __init__(self, fail_on_executemany=False, existing_columns=None, fail_row_index=None):
        self.executed = []
        self.executemany_calls = []
        self.alter_table_calls = []
        self.fast_executemany = False
        self._rows_by_shop = {}
        self._fail_on_executemany = fail_on_executemany
        self._fail_row_index = fail_row_index
        self._insert_execute_count = 0
        self._pending_fetchone = None
        self._pending_fetchall = None
        self._existing_columns = existing_columns if existing_columns is not None else {
            "numéro magasin", "EAN", "Libellé produit", "EAN variante", "N° de lot",
            "EAN fin de vie", "code type mouvement", "type mouvement", "quantité",
            "quantité avant mouvement", "prix de vente", "prix d'achat H.T.", "gs1 128",
            "id mouvement", "date",
        }

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if "SELECT COUNT" in sql:
            shop_reference = params[0]
            self._pending_fetchone = (self._rows_by_shop.get(shop_reference, 0),)
        elif "INFORMATION_SCHEMA.COLUMNS" in sql:
            self._pending_fetchall = [(name,) for name in self._existing_columns]
        elif sql.strip().startswith("ALTER TABLE"):
            self.alter_table_calls.append(sql)
            start = sql.index("[") + 1
            end = sql.index("]", start)
            self._existing_columns.add(sql[start:end])
        elif "WHERE NOT EXISTS" in sql:
            row_index = self._insert_execute_count
            self._insert_execute_count += 1
            if self._fail_row_index is not None and row_index == self._fail_row_index:
                raise RuntimeError("valeur invalide pour cette ligne (simulation)")
            shop_reference, move_id = params[0], params[13]
            seen = self._rows_by_shop.setdefault(shop_reference, 0)
            dedup_set = self._rows_by_shop.setdefault(f"__keys_{shop_reference}", set())
            if move_id not in dedup_set:
                dedup_set.add(move_id)
                self._rows_by_shop[shop_reference] = seen + 1

    def executemany(self, sql, params_list):
        if self._fail_on_executemany:
            raise RuntimeError("connexion cassée (simulation)")
        self.executemany_calls.append((sql, params_list))
        for params in params_list:
            shop_reference, move_id = params[0], params[13]
            key = shop_reference
            seen = self._rows_by_shop.setdefault(key, 0)
            dedup_set = self._rows_by_shop.setdefault(f"__keys_{key}", set())
            if move_id not in dedup_set:
                dedup_set.add(move_id)
                self._rows_by_shop[key] = seen + 1

    def fetchone(self):
        return self._pending_fetchone

    def fetchall(self):
        return self._pending_fetchall


class FakeConnection:
    def __init__(self, fail_on_executemany=False, fail_on_cursor=False, existing_columns=None, fail_row_index=None):
        self.cursor_obj = FakeCursor(
            fail_on_executemany=fail_on_executemany, existing_columns=existing_columns,
            fail_row_index=fail_row_index,
        )
        self.committed = False
        self.rolled_back = False
        self.closed = False
        self._fail_on_cursor = fail_on_cursor

    def cursor(self):
        if self._fail_on_cursor:
            raise RuntimeError("connexion cassée (simulation)")
        return self.cursor_obj

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True

    def close(self):
        self.closed = True


class TestIsConfigured(unittest.TestCase):
    def test_false_by_default(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            self.assertFalse(stock_db_writer.is_configured())

    def test_true_when_enabled_and_complete(self):
        env = {"DB_ENABLED": "true", "DB_SERVER": "s", "DB_NAME": "n", "DB_USER": "u", "DB_PASSWORD": "p"}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertTrue(stock_db_writer.is_configured())


class TestNumeric(unittest.TestCase):
    def test_none_stays_none(self):
        self.assertIsNone(stock_db_writer._numeric(None))

    def test_french_comma_decimal_is_normalized(self):
        self.assertEqual(stock_db_writer._numeric("12,50"), Decimal("12.50"))

    def test_garbage_string_becomes_none_not_raises(self):
        self.assertIsNone(stock_db_writer._numeric("non-numérique"))


class TestSplitValidRows(unittest.TestCase):
    def test_rows_without_id_or_ean_are_excluded(self):
        rows = [
            {"id": "m1", "product_ean": "E1"},
            {"id": None, "product_ean": "E2"},
            {"id": "m3", "product_ean": None},
            {"id": "m4", "product_ean": "E4"},
        ]
        valid, skipped = stock_db_writer._split_valid_rows(rows)
        self.assertEqual(len(valid), 2)
        self.assertEqual(skipped, 2)


class TestInsertRows(unittest.TestCase):
    def setUp(self):
        stock_db_writer._table_ensured = False

    def test_builds_idempotent_query_on_move_id(self):
        fake_conn = FakeConnection()
        with mock.patch.object(stock_db_writer, "_connection", return_value=fake_conn):
            stock_db_writer.insert_rows("035", make_rows(2))
        sql, params_list = fake_conn.cursor_obj.executemany_calls[0]
        self.assertIn("WHERE NOT EXISTS", sql)
        self.assertIn("[id mouvement] = ?", sql)
        self.assertEqual(params_list[0][-1], "move-0")

    def test_commits_once_all_rows_succeed(self):
        fake_conn = FakeConnection()
        with mock.patch.object(stock_db_writer, "_connection", return_value=fake_conn):
            stock_db_writer.insert_rows("035", make_rows(3))
        self.assertTrue(fake_conn.committed)
        self.assertFalse(fake_conn.rolled_back)

    def test_returns_count_based_on_before_after(self):
        fake_conn = FakeConnection()
        with mock.patch.object(stock_db_writer, "_connection", return_value=fake_conn):
            inserted = stock_db_writer.insert_rows("035", make_rows(3))
        self.assertEqual(inserted, 3)

    def test_duplicate_move_id_not_counted_twice(self):
        fake_conn = FakeConnection()
        with mock.patch.object(stock_db_writer, "_connection", return_value=fake_conn):
            stock_db_writer.insert_rows("035", make_rows(3))
            inserted_second_time = stock_db_writer.insert_rows("035", make_rows(3))
        self.assertEqual(inserted_second_time, 0)

    def test_all_rows_invalid_does_not_open_connection(self):
        rows = [{"id": None, "product_ean": None}]
        with mock.patch.object(stock_db_writer, "_connection") as mock_conn:
            result = stock_db_writer.insert_rows("035", rows)
        self.assertEqual(result, 0)
        mock_conn.assert_not_called()

    def test_executemany_failure_falls_back_to_row_by_row(self):
        fake_conn = FakeConnection(fail_on_executemany=True)
        with mock.patch.object(stock_db_writer, "_connection", return_value=fake_conn):
            inserted = stock_db_writer.insert_rows("035", make_rows(3))
        self.assertEqual(inserted, 3)

    def test_row_by_row_fallback_identifies_bad_row(self):
        fake_conn = FakeConnection(fail_on_executemany=True, fail_row_index=1)
        with mock.patch.object(stock_db_writer, "_connection", return_value=fake_conn):
            with self.assertRaises(RuntimeError) as ctx:
                stock_db_writer.insert_rows("035", make_rows(3))
        self.assertIn("ligne 1", str(ctx.exception))
        self.assertIn("move-1", str(ctx.exception))

    def test_table_creation_checked_once_then_cached(self):
        fake_conn = FakeConnection()
        with mock.patch.object(stock_db_writer, "_connection", return_value=fake_conn):
            stock_db_writer.insert_rows("035", make_rows(1))
            stock_db_writer.insert_rows("110", make_rows(1))
        create_statements = [sql for sql, _ in fake_conn.cursor_obj.executed if "CREATE TABLE" in sql]
        self.assertEqual(len(create_statements), 1)

    def test_preexisting_table_missing_column_gets_added(self):
        existing = {
            "EAN", "Libellé produit", "EAN variante", "N° de lot", "EAN fin de vie",
            "code type mouvement", "type mouvement", "quantité", "quantité avant mouvement",
            "prix de vente", "prix d'achat H.T.", "gs1 128", "id mouvement", "date",
        }  # numéro magasin manque
        fake_conn = FakeConnection(existing_columns=existing)
        with mock.patch.object(stock_db_writer, "_connection", return_value=fake_conn):
            stock_db_writer.insert_rows("035", make_rows(1))
        alter_statements = fake_conn.cursor_obj.alter_table_calls
        self.assertEqual(len(alter_statements), 1)
        self.assertIn("numéro magasin", alter_statements[0])
        self.assertIn("NULL", alter_statements[0])


if __name__ == "__main__":
    unittest.main()
