"""Vérifie db_writer.py : is_configured() gate, requête idempotente (receipt+ean+shop_reference),
filtrage des lignes sans receipt/ean, comptage avant/après (pas rowcount), commit/rollback —
jamais de vraie base SQL Server touchée, connexion factice injectée via mock.
"""
import os
import sys
import unittest
from decimal import Decimal
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import db_writer


def make_rows(n: int) -> list:
    return [
        {"ean": f"EAN{i}", "label_1": f"ARTICLE {i}", "quantity": "1",
         "total_excl_tax": "10", "total_incl_tax": "12",
         "date": "2026-11-17T10:00:00",
         "receipt": {"nb": 1000 + i, "series": 1, "id": f"uuid-{i}"}}
        for i in range(n)
    ]


class FakeCursor:
    """Simule une table en mémoire pour que COUNT(*) avant/après reflète vraiment les lignes
    passées à executemany — plus fidèle qu'une séquence de rowcount à deviner à l'avance."""
    def __init__(self, fail_on_executemany=False, existing_columns=None, fail_row_index=None):
        self.executed = []  # (sql, params) pour chaque execute()
        self.executemany_calls = []  # (sql, params_list) pour chaque executemany()
        self.alter_table_calls = []  # SQL de chaque ALTER TABLE ADD
        self.fast_executemany = False
        self._rows_by_shop = {}
        self._fail_on_executemany = fail_on_executemany
        self._fail_row_index = fail_row_index  # index (dans valid_rows) où execute() échoue aussi
        self._insert_execute_count = 0
        self._pending_fetchone = None
        self._pending_fetchall = None
        # Colonnes "déjà présentes" simulées pour INFORMATION_SCHEMA.COLUMNS — par défaut,
        # toutes les colonnes attendues sont là (table neuve/complète), un test peut en
        # retirer pour simuler une table préexistante avec un schéma incomplet.
        self._existing_columns = existing_columns if existing_columns is not None else {
            "shop_reference", "pos_id", "till_code", "ticket_number", "ticket_series", "ticket_id",
            "department_code", "department_name", "cashier_name", "cashier_code",
            "seller_name", "seller_code", "ean", "serial_number", "input_ean",
            "original_price", "forced_price", "quantity", "total_incl_tax", "total_excl_tax",
            "total_vat", "vat_rate", "discount", "label_1", "loyalty_card_number",
            "motive_text", "sale_date",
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
            # extrait le nom de colonne entre crochets pour que les tests suivants la voient
            # comme "déjà présente" si _ensure_table_exists est appelé une 2e fois
            start = sql.index("[") + 1
            end = sql.index("]", start)
            self._existing_columns.add(sql[start:end])
        elif "WHERE NOT EXISTS" in sql:
            # execute() sur l'INSERT (repli ligne-par-ligne après échec d'executemany) : simule
            # la même logique de dédup qu'executemany, avec un échec ciblé optionnel.
            row_index = self._insert_execute_count
            self._insert_execute_count += 1
            if self._fail_row_index is not None and row_index == self._fail_row_index:
                raise RuntimeError("valeur invalide pour cette ligne (simulation)")
            shop_reference = params[0]
            ticket_number, ticket_series, ean = params[3], params[4], params[12]
            seen = self._rows_by_shop.setdefault(shop_reference, 0)
            dedup_set = self._rows_by_shop.setdefault(f"__keys_{shop_reference}", set())
            dedup_key = (ticket_number, ticket_series, ean, shop_reference)
            if dedup_key not in dedup_set:
                dedup_set.add(dedup_key)
                self._rows_by_shop[shop_reference] = seen + 1

    def executemany(self, sql, params_list):
        if self._fail_on_executemany:
            raise RuntimeError("connexion cassée (simulation)")
        self.executemany_calls.append((sql, params_list))
        for params in params_list:
            shop_reference = params[0]
            ticket_number, ticket_series, ean = params[3], params[4], params[12]
            key = shop_reference
            seen = self._rows_by_shop.setdefault(key, 0)
            # Simule le WHERE NOT EXISTS : une 2e ligne avec la même clé ne s'ajoute pas (set de
            # clés déjà insérées, par shop).
            dedup_set = self._rows_by_shop.setdefault(f"__keys_{key}", set())
            dedup_key = (ticket_number, ticket_series, ean, shop_reference)
            if dedup_key not in dedup_set:
                dedup_set.add(dedup_key)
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


class TestCheckConnection(unittest.TestCase):
    def test_opens_and_closes_a_connection(self):
        fake_conn = FakeConnection()
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            db_writer.check_connection()
        self.assertTrue(fake_conn.closed)

    def test_propagates_connection_failure(self):
        with mock.patch.object(db_writer, "_connection", side_effect=RuntimeError("driver ODBC introuvable")):
            with self.assertRaises(RuntimeError):
                db_writer.check_connection()


class TestSplitValidRows(unittest.TestCase):
    def test_rows_without_receipt_or_ean_are_excluded(self):
        rows = [
            {"receipt": "T1", "ean": "E1"},
            {"receipt": None, "ean": "E2"},       # pas de receipt
            {"receipt": "T3", "ean": ""},          # ean vide
            {"receipt": "T4", "ean": "E4"},
        ]
        valid, skipped = db_writer._split_valid_rows(rows)
        self.assertEqual(len(valid), 2)
        self.assertEqual(skipped, 2)
        self.assertEqual([r["receipt"] for r in valid], ["T1", "T4"])


class TestNumeric(unittest.TestCase):
    """Rencontré en conditions réelles le 2026-11-19 (magasin 110, PROBIDEVETL02) : SQL 22018
    "Valeur de caractère non valide pour la spécification de la casse" — une valeur RPOS pour
    quantity/total_excl_tax/total_incl_tax ne convertissait pas proprement vers DECIMAL."""
    def test_none_stays_none(self):
        self.assertIsNone(db_writer._numeric(None))

    def test_plain_decimal_string(self):
        self.assertEqual(db_writer._numeric("12.50"), Decimal("12.50"))

    def test_french_comma_decimal_is_normalized(self):
        self.assertEqual(db_writer._numeric("12,50"), Decimal("12.50"))

    def test_empty_string_becomes_none(self):
        self.assertIsNone(db_writer._numeric(""))
        self.assertIsNone(db_writer._numeric("   "))

    def test_garbage_string_becomes_none_not_raises(self):
        self.assertIsNone(db_writer._numeric("non-numérique"))

    def test_int_and_float_pass_through_as_decimal(self):
        self.assertEqual(db_writer._numeric(5), Decimal("5"))
        self.assertEqual(db_writer._numeric(2.5), Decimal("2.5"))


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

        self.assertEqual(len(fake_conn.cursor_obj.executemany_calls), 1)
        sql, params_list = fake_conn.cursor_obj.executemany_calls[0]
        self.assertIn("WHERE NOT EXISTS", sql)
        self.assertIn("ticket_number = ? AND ticket_series = ? AND ean = ? AND shop_reference = ?", sql)
        # Les 4 derniers paramètres de chaque ligne sont la clé anti-doublon du WHERE NOT EXISTS
        self.assertEqual(params_list[0][-4:], ("1000", "1", "EAN0", "035"))

    def test_params_tuple_has_expected_length(self):
        """27 colonnes dans l'INSERT + 4 dans le WHERE NOT EXISTS = 31 valeurs par ligne."""
        fake_conn = FakeConnection()
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            db_writer.insert_rows("035", "pos4", make_rows(1))
        _sql, params_list = fake_conn.cursor_obj.executemany_calls[0]
        self.assertEqual(len(params_list[0]), 31)

    def test_fast_executemany_enabled_when_supported(self):
        fake_conn = FakeConnection()
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            db_writer.insert_rows("035", "pos4", make_rows(2))
        self.assertTrue(fake_conn.cursor_obj.fast_executemany)

    def test_commits_once_all_rows_succeed(self):
        fake_conn = FakeConnection()
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            db_writer.insert_rows("035", "pos4", make_rows(3))
        self.assertTrue(fake_conn.committed)
        self.assertFalse(fake_conn.rolled_back)
        self.assertTrue(fake_conn.closed)

    def test_returns_count_based_on_before_after_not_rowcount(self):
        fake_conn = FakeConnection()
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            inserted = db_writer.insert_rows("035", "pos4", make_rows(3))
        self.assertEqual(inserted, 3)

    def test_duplicate_rows_not_counted_as_inserted(self):
        fake_conn = FakeConnection()
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            # Même lot envoyé deux fois -> le dedup simulé par FakeCursor ne recompte pas
            db_writer.insert_rows("035", "pos4", make_rows(3))
            inserted_second_time = db_writer.insert_rows("035", "pos4", make_rows(3))
        self.assertEqual(inserted_second_time, 0)

    def test_rows_without_receipt_or_ean_are_never_sent_to_db(self):
        fake_conn = FakeConnection()
        rows = make_rows(2) + [{"ean": None, "receipt": {"nb": 99, "series": 1}, "label_1": "sans EAN"}]
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            inserted = db_writer.insert_rows("035", "pos4", rows)
        self.assertEqual(inserted, 2)
        _sql, params_list = fake_conn.cursor_obj.executemany_calls[0]
        self.assertEqual(len(params_list), 2)  # la ligne sans EAN n'est jamais envoyée au driver

    def test_nested_receipt_is_split_into_ticket_columns(self):
        """Rencontré en conditions réelles le 2026-11-19 (magasins 110 et 417, PROBIDEVETL02) :
        RPOS renvoie receipt comme {"nb": ..., "series": ..., "id": ...}, jamais un numéro de
        ticket simple. Doit être éclaté en ticket_number/ticket_series/ticket_id exploitables,
        jamais sérialisé tel quel en JSON tronqué illisible."""
        fake_conn = FakeConnection()
        rows = [{
            "ean": "EAN1", "receipt": {"nb": 25628, "series": 1, "id": "5f297169-full-uuid"},
            "label_1": "Article", "quantity": "1",
            "total_excl_tax": "10", "total_incl_tax": "12", "date": "2026-11-17T10:00:00",
        }]
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            inserted = db_writer.insert_rows("035", "pos4", rows)
        self.assertEqual(inserted, 1)
        _sql, params_list = fake_conn.cursor_obj.executemany_calls[0]
        ticket_number, ticket_series, ticket_id = params_list[0][3], params_list[0][4], params_list[0][5]
        self.assertEqual(ticket_number, "25628")
        self.assertEqual(ticket_series, "1")
        self.assertEqual(ticket_id, "5f297169-full-uuid")

    def test_oversized_field_is_truncated_not_sent_raw(self):
        """Rencontré en conditions réelles le 2026-11-19 : "String data, right truncation" — un
        champ texte peut dépasser la largeur de colonne réelle. Doit tronquer plutôt que planter,
        y compris pour les champs de ticket désormais éclatés."""
        fake_conn = FakeConnection()
        rows = [{
            "ean": "EAN1", "receipt": {"nb": "1" * 100, "series": 1, "id": "x" * 300},
            "label_1": "A" * 500, "quantity": "1",
            "total_excl_tax": "10", "total_incl_tax": "12", "date": "2026-11-17T10:00:00",
        }]
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            inserted = db_writer.insert_rows("035", "pos4", rows)
        self.assertEqual(inserted, 1)
        _sql, params_list = fake_conn.cursor_obj.executemany_calls[0]
        ticket_number_param, ticket_id_param, label_param = params_list[0][3], params_list[0][5], params_list[0][23]
        self.assertLessEqual(len(ticket_number_param), 20)
        self.assertLessEqual(len(ticket_id_param), 50)
        self.assertLessEqual(len(label_param), 250)
        # La clé anti-doublon (ticket_number/ticket_series dans l'INSERT et dans le WHERE) doit
        # être tronquée de façon identique des deux côtés pour rester cohérente.
        self.assertEqual(params_list[0][3], params_list[0][27])
        self.assertEqual(params_list[0][4], params_list[0][28])

    def test_all_rows_invalid_does_not_open_connection(self):
        rows = [{"ean": None, "receipt": None}]
        with mock.patch.object(db_writer, "_connection") as mock_conn:
            result = db_writer.insert_rows("035", "pos4", rows)
        self.assertEqual(result, 0)
        mock_conn.assert_not_called()

    def test_executemany_failure_falls_back_to_row_by_row(self):
        """executemany peut échouer pour une raison générique/transitoire côté driver — le
        repli ligne-par-ligne doit quand même réussir si chaque ligne est en fait valide."""
        fake_conn = FakeConnection(fail_on_executemany=True)
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            inserted = db_writer.insert_rows("035", "pos4", make_rows(3))
        self.assertEqual(inserted, 3)
        self.assertTrue(fake_conn.committed)

    def test_row_by_row_fallback_identifies_the_bad_row(self):
        """Rencontré en conditions réelles le 2026-11-19 (magasin 110, PROBIDEVETL02) : SQL
        22018 sans indication de quelle ligne/quel champ en cause. Le repli ligne-par-ligne
        doit maintenant nommer la ligne fautive et ses valeurs dans le message d'erreur."""
        fake_conn = FakeConnection(fail_on_executemany=True, fail_row_index=1)
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            with self.assertRaises(RuntimeError) as ctx:
                db_writer.insert_rows("035", "pos4", make_rows(3))
        self.assertIn("ligne 1", str(ctx.exception))
        self.assertIn("1001", str(ctx.exception))  # ticket_number de la ligne fautive, pour diagnostic
        self.assertTrue(fake_conn.rolled_back)
        self.assertEqual(fake_conn.cursor_obj.executemany_calls, [])  # rien n'a été inséré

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
        self.assertIn("UNIQUE (ticket_number, ticket_series, ean, shop_reference)", sql)

    def test_preexisting_table_missing_shop_reference_gets_column_added(self):
        """Cas réel rencontré le 2026-11-19 : ventes_asten_2026 existait déjà sur le serveur,
        créée par un autre moyen, sans la colonne shop_reference. insert_rows() échouait avec
        "Nom de colonne non valide : 'shop_reference'" (SQL 207). Doit maintenant ajouter la
        colonne manquante plutôt que d'échouer, sans toucher aux colonnes déjà là."""
        existing = {
            "pos_id", "till_code", "ticket_number", "ticket_series", "ticket_id",
            "department_code", "department_name", "cashier_name", "cashier_code",
            "seller_name", "seller_code", "ean", "serial_number", "input_ean",
            "original_price", "forced_price", "quantity", "total_incl_tax", "total_excl_tax",
            "total_vat", "vat_rate", "discount", "label_1", "loyalty_card_number",
            "motive_text", "sale_date",
        }  # shop_reference manque
        fake_conn = FakeConnection(existing_columns=existing)
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            db_writer.insert_rows("035", "pos4", make_rows(1))

        alter_statements = fake_conn.cursor_obj.alter_table_calls
        self.assertEqual(len(alter_statements), 1)
        self.assertIn("shop_reference", alter_statements[0])
        self.assertIn("NULL", alter_statements[0])  # jamais NOT NULL sur un ALTER ADD

    def test_table_with_all_columns_already_present_gets_no_alter(self):
        fake_conn = FakeConnection()  # toutes les colonnes "présentes" par défaut
        with mock.patch.object(db_writer, "_connection", return_value=fake_conn):
            db_writer.insert_rows("035", "pos4", make_rows(1))
        self.assertEqual(fake_conn.cursor_obj.alter_table_calls, [])


if __name__ == "__main__":
    unittest.main()
