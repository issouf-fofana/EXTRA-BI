"""Vérifie shop_db_writer.py : même principe que test_product_db_writer.py (connexion factice,
jamais de vraie base touchée), mais clé anti-doublon SIMPLE ([id magasin] seul) — contrairement
à product, une fiche magasin n'existe que pour UN SEUL magasin (pas de dimension "par magasin"
en plus de l'identité elle-même)."""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import shop_db_writer


def make_shop_rows(n: int) -> list:
    return [
        {
            "id": f"shop-{i}", "name": f"MAGASIN {i}", "displayed_name": f"MAGASIN {i}",
            "training": False, "is_warehouse": False, "warehouse_reception": False,
            "address_1": "", "city": "ABIDJAN",
            "country": {"value": "CI", "display_name": "CÔTE D'IVOIRE"},
            "phone_prefix": "+225", "email": None,
            "preferred_supplier": {"code": "000000", "name": "FOURNISSEUR CENTRALE"},
            "day_start_time": "00:00:00",
            "created_at": "2024-10-02T06:55:30.677006",
            "updated_at": "2026-08-18T22:06:45.358330",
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
            "numéro magasin", "nom magasin", "nom affiché", "formation", "entrepôt",
            "réception entrepôt", "adresse 1", "adresse 2", "adresse 3", "code postal", "ville",
            "code pays", "nom pays", "indicatif téléphone", "téléphone 1", "téléphone 2", "fax",
            "email", "email expéditeur", "url", "raison sociale", "société", "n° TVA",
            "n° SIRET", "n° SIREN", "code APE", "capital", "code fournisseur préféré",
            "nom fournisseur préféré", "heure début journée", "créé le", "modifié le",
            "id magasin",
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
            self._dedup_keys.add(params[0])

    def executemany(self, sql, params_list):
        if self._fail_on_executemany:
            raise RuntimeError("connexion cassée (simulation)")
        self.executemany_calls.append((sql, params_list))
        for params in params_list:
            self._dedup_keys.add(params[0])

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
            self.assertFalse(shop_db_writer.is_configured())

    def test_true_when_enabled_and_complete(self):
        env = {"DB_ENABLED": "true", "DB_SERVER": "s", "DB_NAME": "n", "DB_USER": "u", "DB_PASSWORD": "p"}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertTrue(shop_db_writer.is_configured())


class TestSplitValidShopRows(unittest.TestCase):
    def test_rows_without_id_are_excluded(self):
        rows = [{"id": "s1"}, {"id": None}, {"id": "s3"}]
        valid, skipped = shop_db_writer._split_valid_shop_rows(rows)
        self.assertEqual(len(valid), 2)
        self.assertEqual(skipped, 1)


class TestInsertShopRows(unittest.TestCase):
    def setUp(self):
        shop_db_writer._shop_table_ensured = False

    def test_builds_idempotent_query_on_shop_id(self):
        fake_conn = FakeConnection()
        with mock.patch.object(shop_db_writer, "_connection", return_value=fake_conn):
            shop_db_writer.insert_shop_rows("035", make_shop_rows(2))
        sql, params_list = fake_conn.cursor_obj.executemany_calls[0]
        self.assertIn("MERGE", sql)
        self.assertIn("[id magasin] = src.[id magasin]", sql)
        self.assertEqual(params_list[0][0], "shop-0")

    def test_commits_once_all_rows_succeed(self):
        fake_conn = FakeConnection()
        with mock.patch.object(shop_db_writer, "_connection", return_value=fake_conn):
            shop_db_writer.insert_shop_rows("035", make_shop_rows(3))
        self.assertTrue(fake_conn.committed)
        self.assertFalse(fake_conn.rolled_back)

    def test_returns_count_based_on_before_after(self):
        fake_conn = FakeConnection()
        with mock.patch.object(shop_db_writer, "_connection", return_value=fake_conn):
            inserted = shop_db_writer.insert_shop_rows("035", make_shop_rows(3))
        self.assertEqual(inserted, 3)

    def test_duplicate_shop_id_is_updated_not_skipped(self):
        """Avec l'upsert (MERGE), une fiche déjà en base est mise à jour — adresse/téléphone/
        fournisseur préféré peuvent changer, jamais un événement figé."""
        fake_conn = FakeConnection()
        with mock.patch.object(shop_db_writer, "_connection", return_value=fake_conn):
            shop_db_writer.insert_shop_rows("035", make_shop_rows(3))
            processed_second_time = shop_db_writer.insert_shop_rows("035", make_shop_rows(3))
        self.assertEqual(processed_second_time, 3)

    def test_preferred_supplier_fields_extracted_from_nested_object(self):
        fake_conn = FakeConnection()
        with mock.patch.object(shop_db_writer, "_connection", return_value=fake_conn):
            shop_db_writer.insert_shop_rows("035", make_shop_rows(1))
        _sql, params_list = fake_conn.cursor_obj.executemany_calls[0]
        # ordre des SET : shop_reference, name, displayed_name, training, is_warehouse,
        # warehouse_reception, address_1..3, postal_code, city, country.value,
        # country.display_name, phone_prefix, phone_1, phone_2, fax, email, from_email, url,
        # company_name, company, vat_number, siret_number, siren_number, ape_code, capital,
        # preferred_supplier.code (index 28), preferred_supplier.name (index 29) -- common
        # commence à l'index 1 (après shop_id)
        self.assertEqual(params_list[0][28], "000000")
        self.assertEqual(params_list[0][29], "FOURNISSEUR CENTRALE")

    def test_params_count_matches_sql_placeholder_count(self):
        """Régression : le MERGE a 66 '?' (1 USING + 32 SET + 33 VALUES) -- chaque tuple de
        params doit en fournir exactement 66, sans quoi pyodbc lève 'The SQL contains N
        parameter markers, but M parameters were supplied' (bug réel observé en prod sur le
        magasin 295, 2026-12-21)."""
        fake_conn = FakeConnection()
        with mock.patch.object(shop_db_writer, "_connection", return_value=fake_conn):
            shop_db_writer.insert_shop_rows("035", make_shop_rows(1))
        sql, params_list = fake_conn.cursor_obj.executemany_calls[0]
        self.assertEqual(sql.count("?"), len(params_list[0]))

    def test_all_rows_invalid_does_not_open_connection(self):
        rows = [{"id": None}]
        with mock.patch.object(shop_db_writer, "_connection") as mock_conn:
            result = shop_db_writer.insert_shop_rows("035", rows)
        self.assertEqual(result, 0)
        mock_conn.assert_not_called()

    def test_executemany_failure_falls_back_to_row_by_row(self):
        fake_conn = FakeConnection(fail_on_executemany=True)
        with mock.patch.object(shop_db_writer, "_connection", return_value=fake_conn):
            inserted = shop_db_writer.insert_shop_rows("035", make_shop_rows(3))
        self.assertEqual(inserted, 3)

    def test_row_by_row_fallback_identifies_bad_row(self):
        fake_conn = FakeConnection(fail_on_executemany=True, fail_row_index=1)
        with mock.patch.object(shop_db_writer, "_connection", return_value=fake_conn):
            with self.assertRaises(RuntimeError) as ctx:
                shop_db_writer.insert_shop_rows("035", make_shop_rows(3))
        self.assertIn("ligne 1", str(ctx.exception))
        self.assertIn("shop-1", str(ctx.exception))

    def test_preexisting_table_missing_column_gets_added(self):
        existing = {
            "nom magasin", "nom affiché", "formation", "entrepôt", "réception entrepôt",
            "adresse 1", "adresse 2", "adresse 3", "code postal", "ville", "code pays",
            "nom pays", "indicatif téléphone", "téléphone 1", "téléphone 2", "fax", "email",
            "email expéditeur", "url", "raison sociale", "société", "n° TVA", "n° SIRET",
            "n° SIREN", "code APE", "capital", "code fournisseur préféré",
            "nom fournisseur préféré", "heure début journée", "créé le", "modifié le",
            "id magasin",
        }  # numéro magasin manque
        fake_conn = FakeConnection(existing_columns=existing)
        with mock.patch.object(shop_db_writer, "_connection", return_value=fake_conn):
            shop_db_writer.insert_shop_rows("035", make_shop_rows(1))
        alter_statements = fake_conn.cursor_obj.alter_table_calls
        self.assertEqual(len(alter_statements), 1)
        self.assertIn("numéro magasin", alter_statements[0])
        self.assertIn("NULL", alter_statements[0])

    def test_table_creation_checked_once_then_cached(self):
        fake_conn = FakeConnection()
        with mock.patch.object(shop_db_writer, "_connection", return_value=fake_conn):
            shop_db_writer.insert_shop_rows("035", make_shop_rows(1))
            shop_db_writer.insert_shop_rows("110", [{"id": "shop-other"}])
        create_statements = [sql for sql, _ in fake_conn.cursor_obj.executed if "CREATE TABLE" in sql]
        self.assertEqual(len(create_statements), 1)


if __name__ == "__main__":
    unittest.main()
