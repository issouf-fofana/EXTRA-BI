"""Vérifie db_writer.py : is_configured() gate, requête idempotente (receipt+ean+shop_reference),
commit/rollback — jamais de vraie base SQL Server touchée, connexion factice injectée via mock.
"""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import db_writer


def make_rows(n: int) -> list:
    return [
        {"ean": f"EAN{i}", "label_1": f"ARTICLE {i}", "quantity": "1",
         "total_excl_tax": "10", "total_incl_tax": "12",
         "date": "2026-11-17T10:00:00", "receipt": f"TICKET{i}"}
        for i in range(n)
    ]


class FakeCursor:
    def __init__(self, rowcount_sequence=None):
        self.executed = []
        self._rowcount_sequence = rowcount_sequence
        self._call_index = 0
        self.rowcount = 1

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if self._rowcount_sequence is not None:
            self.rowcount = self._rowcount_sequence[self._call_index]
            self._call_index += 1


class FakeConnection:
    def __init__(self, rowcount_sequence=None, fail_on_execute=False):
        self.cursor_obj = FakeCursor(rowcount_sequence)
        self.committed = False
        self.rolled_back = False
        self.closed = False
        self._fail_on_execute = fail_on_execute

    def cursor(self):
        if self._fail_on_execute:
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
            self.assertFalse(db_writer.is_configured())

    def test_false_when_disabled_explicitly(self):
        env = {"DB_ENABLED": "false", "DB_SERVER": "s", "DB_NAME": "n", "DB_USER": "u", "DB_PASSWORD": "p"}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertFalse(db_writer.is_configured())

    def test_true_when_enabled_and_complete(self):
        env = {"DB_ENABLED": "true", "DB_SERVER": "s", "DB_NAME": "n", "DB_USER": "u", "DB_PASSWORD": "p"}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertTrue(db_writer.is_configured())

    def test_false_when_enabled_but_missing_field(self):
        env = {"DB_ENABLED": "true", "DB_SERVER": "s", "DB_NAME": "n", "DB_USER": "u"}  # DB_PASSWORD manquant
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertFalse(db_writer.is_configured())


class TestInsertRows(unittest.TestCase):
    def setUp(self):
        # _table_ensured est un cache process-wide (une seule vérification CREATE TABLE par
        # lancement de run.py) — remis à zéro avant chaque test pour ne pas dépendre de
        # l'ordre d'exécution des tests entre eux.
        db_writer._table_ensured = False

    def test_builds_idempotent_query_with_dedup_key(self):
        fake_conn = FakeConnection()
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            db_writer.insert_rows("035", "pos4", make_rows(2))

        # executed[0] est le CREATE TABLE (une fois par process), les insertions suivent
        self.assertEqual(len(fake_conn.cursor_obj.executed), 3)
        sql, params = fake_conn.cursor_obj.executed[1]
        self.assertIn("WHERE NOT EXISTS", sql)
        self.assertIn("receipt = ? AND ean = ? AND shop_reference = ?", sql)
        # Les 3 derniers paramètres sont la clé anti-doublon du WHERE NOT EXISTS
        self.assertEqual(params[-3:], ("TICKET0", "EAN0", "035"))

    def test_commits_once_all_rows_succeed(self):
        fake_conn = FakeConnection()
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            db_writer.insert_rows("035", "pos4", make_rows(3))
        self.assertTrue(fake_conn.committed)
        self.assertFalse(fake_conn.rolled_back)
        self.assertTrue(fake_conn.closed)

    def test_duplicate_rows_not_counted_as_inserted(self):
        # rowcount=0 simule le WHERE NOT EXISTS qui ne matche rien (ligne déjà présente).
        # 1er élément = CREATE TABLE (rowcount ignoré pour ce comptage), puis 1 par ligne.
        fake_conn = FakeConnection(rowcount_sequence=[0, 1, 0, 1])
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            inserted = db_writer.insert_rows("035", "pos4", make_rows(3))
        self.assertEqual(inserted, 2)

    def test_exception_rolls_back_and_propagates(self):
        fake_conn = FakeConnection(fail_on_execute=True)
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            with self.assertRaises(RuntimeError):
                db_writer.insert_rows("035", "pos4", make_rows(1))
        self.assertTrue(fake_conn.rolled_back)
        self.assertFalse(fake_conn.committed)
        self.assertTrue(fake_conn.closed)

    def test_empty_rows_does_not_open_connection(self):
        with mock.patch.object(db_writer, "_connection") as mock_conn:
            result = db_writer.insert_rows("035", "pos4", [])
        self.assertEqual(result, 0)
        mock_conn.assert_not_called()

    def test_table_creation_checked_once_then_cached(self):
        fake_conn = FakeConnection()
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            db_writer.insert_rows("035", "pos4", make_rows(1))
            db_writer.insert_rows("110", "pos1", make_rows(1))

        create_statements = [sql for sql, _ in fake_conn.cursor_obj.executed if "CREATE TABLE" in sql]
        self.assertEqual(len(create_statements), 1)  # vérifié une seule fois, pas à chaque appel

    def test_create_table_sql_uses_if_object_id_guard(self):
        fake_conn = FakeConnection()
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            db_writer.insert_rows("035", "pos4", make_rows(1))

        sql, _ = fake_conn.cursor_obj.executed[0]
        self.assertIn("IF OBJECT_ID", sql)
        self.assertIn("UNIQUE (receipt, ean, shop_reference)", sql)


if __name__ == "__main__":
    unittest.main()
