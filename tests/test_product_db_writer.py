"""Vérifie product_db_writer.py : même principe que test_delivery_db_writer.py (connexion
factice, jamais de vraie base touchée), mais clé anti-doublon COMPOSITE ([id article] +
[numéro magasin]) — contrairement à delivery ([id réception] seul suffit), le même article RPOS
peut apparaître dans plusieurs magasins avec un stock/prix différent par magasin."""
import os
import sys
import unittest
from decimal import Decimal
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import product_db_writer


def make_product_rows(n: int) -> list:
    return [
        {
            "id": f"product-{i}", "ean": f"EAN{i}", "label_1": f"ARTICLE {i}",
            "stock": "10.0000", "global_price": "1000.00", "shop_price": None,
            "department": {"name": "ALIMENTAIRE"}, "blocked": False,
        }
        for i in range(n)
    ]


class FakeCursor:
    def __init__(self, fail_on_executemany=False, existing_columns=None, fail_row_index=None):
        self.executed = []
        self.executemany_calls = []
        self.alter_table_calls = []
        self.fast_executemany = False
        self._fail_on_executemany = fail_on_executemany
        self._fail_row_index = fail_row_index
        self._insert_execute_count = 0
        self._pending_fetchone = None
        self._pending_fetchall = None
        self._existing_columns = existing_columns if existing_columns is not None else {
            "numéro magasin", "nom magasin", "code article", "désignation", "stock",
            "prix enseigne", "prix magasin", "classification", "bloqué", "id article",
        }
        self._dedup_keys = set()

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if "INFORMATION_SCHEMA.COLUMNS" in sql:
            self._pending_fetchall = [(name, 4) for name in self._existing_columns]
        elif sql.strip().startswith("ALTER TABLE"):
            self.alter_table_calls.append(sql)
            start = sql.index("[") + 1
            end = sql.index("]", start)
            self._existing_columns.add(sql[start:end])
        elif sql.strip().startswith("MERGE"):
            row_index = self._insert_execute_count
            self._insert_execute_count += 1
            if self._fail_row_index is not None and row_index == self._fail_row_index:
                raise RuntimeError("valeur invalide pour cette ligne (simulation)")
            self._route_dedup(params)

    def _route_dedup(self, params):
        # src.[id article]/[numéro magasin] (2) + SET(8) + VALUES(10) = 20 valeurs
        product_id, shop_reference = params[0], params[1]
        self._dedup_keys.add((product_id, shop_reference))

    def executemany(self, sql, params_list):
        if self._fail_on_executemany:
            raise RuntimeError("connexion cassée (simulation)")
        self.executemany_calls.append((sql, params_list))
        for params in params_list:
            self._route_dedup(params)

    def fetchone(self):
        return self._pending_fetchone

    def fetchall(self):
        return self._pending_fetchall


class FakeConnection:
    def __init__(self, fail_on_executemany=False, existing_columns=None, fail_row_index=None):
        self.cursor_obj = FakeCursor(
            fail_on_executemany=fail_on_executemany, existing_columns=existing_columns,
            fail_row_index=fail_row_index,
        )
        self.committed = False
        self.rolled_back = False
        self.closed = False

    def cursor(self):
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
            self.assertFalse(product_db_writer.is_configured())

    def test_true_when_enabled_and_complete(self):
        env = {"DB_ENABLED": "true", "DB_SERVER": "s", "DB_NAME": "n", "DB_USER": "u", "DB_PASSWORD": "p"}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertTrue(product_db_writer.is_configured())


class TestNumeric(unittest.TestCase):
    def test_none_stays_none(self):
        self.assertIsNone(product_db_writer._numeric(None))

    def test_french_comma_decimal_is_normalized(self):
        self.assertEqual(product_db_writer._numeric("12,50"), Decimal("12.50"))

    def test_garbage_string_becomes_none_not_raises(self):
        self.assertIsNone(product_db_writer._numeric("non-numérique"))


class TestSplitValidProductRows(unittest.TestCase):
    def test_rows_without_id_are_excluded(self):
        rows = [{"id": "p1"}, {"id": None}, {"id": "p3"}]
        valid, skipped = product_db_writer._split_valid_product_rows(rows)
        self.assertEqual(len(valid), 2)
        self.assertEqual(skipped, 1)


class TestInsertProductRows(unittest.TestCase):
    def setUp(self):
        product_db_writer._product_table_ensured = False

    def test_builds_idempotent_query_on_product_id_and_shop(self):
        fake_conn = FakeConnection()
        with mock.patch.object(product_db_writer, "_connection", return_value=fake_conn):
            product_db_writer.insert_product_rows("035", "HYPER HAYAT", make_product_rows(2))
        sql, params_list = fake_conn.cursor_obj.executemany_calls[0]
        self.assertIn("MERGE", sql)
        self.assertIn("[id article] = src.[id article]", sql)
        self.assertIn("[numéro magasin] = src.[numéro magasin]", sql)
        self.assertEqual(params_list[0][0], "product-0")
        self.assertEqual(params_list[0][1], "035")

    def test_commits_once_all_rows_succeed(self):
        fake_conn = FakeConnection()
        with mock.patch.object(product_db_writer, "_connection", return_value=fake_conn):
            product_db_writer.insert_product_rows("035", "HYPER HAYAT", make_product_rows(3))
        self.assertTrue(fake_conn.committed)
        self.assertFalse(fake_conn.rolled_back)

    def test_returns_count_based_on_before_after(self):
        fake_conn = FakeConnection()
        with mock.patch.object(product_db_writer, "_connection", return_value=fake_conn):
            inserted = product_db_writer.insert_product_rows("035", "HYPER HAYAT", make_product_rows(3))
        self.assertEqual(inserted, 3)

    def test_duplicate_product_id_is_updated_not_skipped(self):
        """Avec l'upsert (MERGE), un article déjà en base (même magasin) est mis à jour — un
        article est un référentiel qui change en continu (stock, prix), jamais un événement
        figé une fois créé."""
        fake_conn = FakeConnection()
        with mock.patch.object(product_db_writer, "_connection", return_value=fake_conn):
            product_db_writer.insert_product_rows("035", "HYPER HAYAT", make_product_rows(3))
            processed_second_time = product_db_writer.insert_product_rows("035", "HYPER HAYAT", make_product_rows(3))
        self.assertEqual(processed_second_time, 3)

    def test_same_product_different_shop_is_a_distinct_row(self):
        """Le même article (même id RPOS) peut apparaître dans deux magasins différents, avec un
        stock/prix propre à chacun — la clé anti-doublon est [id article]+[numéro magasin],
        jamais [id article] seul."""
        fake_conn = FakeConnection()
        with mock.patch.object(product_db_writer, "_connection", return_value=fake_conn):
            product_db_writer.insert_product_rows("035", "HYPER HAYAT", make_product_rows(1))
            product_db_writer.insert_product_rows("110", "AUTRE MAGASIN", make_product_rows(1))
        self.assertEqual(len(fake_conn.cursor_obj._dedup_keys), 2)

    def test_all_rows_invalid_does_not_open_connection(self):
        rows = [{"id": None}]
        with mock.patch.object(product_db_writer, "_connection") as mock_conn:
            result = product_db_writer.insert_product_rows("035", "HYPER HAYAT", rows)
        self.assertEqual(result, 0)
        mock_conn.assert_not_called()

    def test_executemany_failure_falls_back_to_row_by_row(self):
        fake_conn = FakeConnection(fail_on_executemany=True)
        with mock.patch.object(product_db_writer, "_connection", return_value=fake_conn):
            inserted = product_db_writer.insert_product_rows("035", "HYPER HAYAT", make_product_rows(3))
        self.assertEqual(inserted, 3)

    def test_row_by_row_fallback_identifies_bad_row(self):
        fake_conn = FakeConnection(fail_on_executemany=True, fail_row_index=1)
        with mock.patch.object(product_db_writer, "_connection", return_value=fake_conn):
            with self.assertRaises(RuntimeError) as ctx:
                product_db_writer.insert_product_rows("035", "HYPER HAYAT", make_product_rows(3))
        self.assertIn("ligne 1", str(ctx.exception))
        self.assertIn("product-1", str(ctx.exception))

    def test_preexisting_table_missing_column_gets_added(self):
        existing = {
            "nom magasin", "code article", "désignation", "stock", "prix enseigne",
            "prix magasin", "classification", "bloqué", "id article",
        }  # numéro magasin manque
        fake_conn = FakeConnection(existing_columns=existing)
        with mock.patch.object(product_db_writer, "_connection", return_value=fake_conn):
            product_db_writer.insert_product_rows("035", "HYPER HAYAT", make_product_rows(1))
        alter_statements = fake_conn.cursor_obj.alter_table_calls
        self.assertEqual(len(alter_statements), 1)
        self.assertIn("numéro magasin", alter_statements[0])
        self.assertIn("NULL", alter_statements[0])

    def test_table_creation_checked_once_then_cached(self):
        fake_conn = FakeConnection()
        with mock.patch.object(product_db_writer, "_connection", return_value=fake_conn):
            product_db_writer.insert_product_rows("035", "HYPER HAYAT", make_product_rows(1))
            product_db_writer.insert_product_rows("110", "AUTRE MAGASIN", [{"id": "product-other"}])
        create_statements = [sql for sql, _ in fake_conn.cursor_obj.executed if "CREATE TABLE" in sql]
        self.assertEqual(len(create_statements), 1)


if __name__ == "__main__":
    unittest.main()
