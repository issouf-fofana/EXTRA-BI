"""Vérifie delivery_db_writer.py : même principe que test_stock_db_writer.py (connexion
factice, jamais de vraie base touchée), mais DEUX tables séparées (delivery_asten_2026 /
delivery_line_asten_2026, décision explicite de l'utilisateur le 2026-11-23) avec leurs propres
clés anti-doublon ([id réception] / [id ligne])."""
import os
import sys
import unittest
from decimal import Decimal
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import delivery_db_writer


def make_delivery_rows(n: int) -> list:
    return [
        {
            "id": f"delivery-{i}", "delivery_number": f"BL{i}",
            "name": f"Réception {i}", "date": "2026-11-23T08:58:20",
            "validation_date": "2026-11-23T08:59:13.462793",
            "validated": True, "created_by": "jckouadio", "validated_by": "jckouadio",
            "order_status": {"value": 5, "display_name": "complète"},
            "total_quantity": "149.000", "total_buying_price_excl_tax_perf": "12665.00",
            "shop": {"name": "HYPER HAYAT"},
            "supplier": {"name": "TERRA-CONSULTING", "code": "123196"},
            "order": {"reference": f"CMD{i}", "name": f"commande {i}", "date": "2026-11-23T08:56:48"},
        }
        for i in range(n)
    ]


def make_delivery_line_rows(n: int, delivery_id: str = "delivery-0") -> list:
    return [
        {
            "id": f"line-{i}", "ean": f"EAN{i}", "label_1": f"ARTICLE {i}",
            "quantity": "64.000",
            "selling_price": "1000.00", "buying_price_incl_tax": "675.00",
            "delivery": {"id": delivery_id, "name": "Réception", "date": "2026-11-05T00:00:00"},
        }
        for i in range(n)
    ]


class FakeCursor:
    def __init__(self, fail_on_executemany=False, existing_columns=None, fail_row_index=None):
        self.executed = []
        self.executemany_calls = []
        self.alter_table_calls = []
        self.rename_calls = []
        self.fast_executemany = False
        self._rows_by_key = {}
        self._fail_on_executemany = fail_on_executemany
        self._fail_row_index = fail_row_index
        self._insert_execute_count = 0
        self._pending_fetchone = None
        self._pending_fetchall = None
        self._existing_columns = existing_columns if existing_columns is not None else {
            "numéro magasin", "nom magasin", "n° bon livraison", "nom réception", "date",
            "date validation", "validé", "créé par", "validé par", "statut commande",
            "quantité totale", "montant total H.T.", "fournisseur", "code fournisseur",
            "n° commande", "nom commande", "date commande", "id réception",
            "InstanceId", "DeliveryNumber", "DeliveryDate", "OrderReference", "ProductEAN",
            "ProductLabel", "SupplierName", "SupplierCode", "BuyingPriceExclTax",
            "ProductSellingPrice", "Quantity", "CreatedAt", "UpdatedAt", "StockMove",
            "ShopReference",
        }
        # L'en-tête [id réception]/[n° bon livraison] est partagée avec delivery_asten_2026
        # (pas une colonne de delivery_line) — gardée ci-dessus par défaut pour ne pas casser les
        # tests existants sur la table d'en-tête, SANS affecter les tests dédiés à la migration
        # (qui passent leur propre existing_columns, cf. TestLegacyColumnRename ci-dessous).
        self._dedup_keys = set()
        # {delivery_id -> (fournisseur, code fournisseur)} alimenté par insert_delivery_rows,
        # lu par le lookup fournisseur côté insert_delivery_line_rows (même FakeConnection
        # réutilisée entre les deux appels dans les tests qui le nécessitent).
        self._suppliers_by_delivery_id = {}

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if "SELECT [id réception], [fournisseur]" in sql:
            self._pending_fetchall = [
                (did, *self._suppliers_by_delivery_id[did])
                for did in params if did in self._suppliers_by_delivery_id
            ]
        elif "SELECT COUNT" in sql and "IN (" in sql:
            # Compte par liste d'[InstanceId] (delivery_line)
            count = sum(1 for k in params if ("line", k) in self._dedup_keys)
            self._pending_fetchone = (count,)
        elif "SELECT COUNT" in sql:
            # Compte par [numéro magasin] (delivery)
            key = params[0]
            count = sum(1 for k in self._dedup_keys if k[0] == "delivery_shop" and k[1] == key)
            self._pending_fetchone = (count,)
        elif "INFORMATION_SCHEMA.COLUMNS" in sql:
            self._pending_fetchall = [(name, 4) for name in self._existing_columns]
        elif sql.strip().startswith("EXEC sp_rename"):
            self.rename_calls.append(sql)
            start = sql.index(".[") + 2
            end = sql.index("]", start)
            old_name = sql[start:end]
            new_name = sql.split("', '")[1]
            self._existing_columns.discard(old_name)
            self._existing_columns.add(new_name)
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
            self._apply_insert(sql, params)

    def _apply_insert(self, sql, params):
        self._route_dedup(params)

    def _route_dedup(self, params):
        # delivery : (shop_ref, ..., delivery_id, delivery_id) -> 19 valeurs (18 colonnes + 1 WHERE)
        # delivery_line : (line_id, n° BL, ..., shop_ref, line_id) -> 16 valeurs (15 colonnes + 1 WHERE)
        if len(params) == 19:
            shop_ref, delivery_id = params[0], params[-1]
            id_key = ("delivery_id", delivery_id)
            if id_key not in self._dedup_keys:
                self._dedup_keys.add(id_key)
                self._dedup_keys.add(("delivery_shop", shop_ref, delivery_id))
                self._suppliers_by_delivery_id[delivery_id] = (params[12], params[13])
        elif len(params) == 16:
            line_id = params[-1]
            id_key = ("line", line_id)
            if id_key not in self._dedup_keys:
                self._dedup_keys.add(id_key)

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
            self.assertFalse(delivery_db_writer.is_configured())

    def test_true_when_enabled_and_complete(self):
        env = {"DB_ENABLED": "true", "DB_SERVER": "s", "DB_NAME": "n", "DB_USER": "u", "DB_PASSWORD": "p"}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertTrue(delivery_db_writer.is_configured())


class TestNumeric(unittest.TestCase):
    def test_none_stays_none(self):
        self.assertIsNone(delivery_db_writer._numeric(None))

    def test_french_comma_decimal_is_normalized(self):
        self.assertEqual(delivery_db_writer._numeric("12,50"), Decimal("12.50"))

    def test_garbage_string_becomes_none_not_raises(self):
        self.assertIsNone(delivery_db_writer._numeric("non-numérique"))


class TestSplitValidDeliveryRows(unittest.TestCase):
    def test_rows_without_id_are_excluded(self):
        rows = [{"id": "d1"}, {"id": None}, {"id": "d3"}]
        valid, skipped = delivery_db_writer._split_valid_delivery_rows(rows)
        self.assertEqual(len(valid), 2)
        self.assertEqual(skipped, 1)


class TestSplitValidDeliveryLineRows(unittest.TestCase):
    def test_rows_without_id_ean_or_delivery_parent_are_excluded(self):
        rows = [
            {"id": "l1", "ean": "E1", "delivery": {"id": "d1"}},
            {"id": None, "ean": "E2", "delivery": {"id": "d1"}},
            {"id": "l3", "ean": None, "delivery": {"id": "d1"}},
            {"id": "l4", "ean": "E4", "delivery": {}},
            {"id": "l5", "ean": "E5", "delivery": {"id": "d1"}},
        ]
        valid, skipped = delivery_db_writer._split_valid_delivery_line_rows(rows)
        self.assertEqual(len(valid), 2)
        self.assertEqual(skipped, 3)


class TestInsertDeliveryRows(unittest.TestCase):
    def setUp(self):
        delivery_db_writer._delivery_table_ensured = False
        delivery_db_writer._delivery_line_table_ensured = False

    def test_builds_idempotent_query_on_delivery_id(self):
        fake_conn = FakeConnection()
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            delivery_db_writer.insert_delivery_rows("035", make_delivery_rows(2))
        sql, params_list = fake_conn.cursor_obj.executemany_calls[0]
        self.assertIn("WHERE NOT EXISTS", sql)
        self.assertIn("[id réception] = ?", sql)
        self.assertEqual(params_list[0][-1], "delivery-0")

    def test_commits_once_all_rows_succeed(self):
        fake_conn = FakeConnection()
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            delivery_db_writer.insert_delivery_rows("035", make_delivery_rows(3))
        self.assertTrue(fake_conn.committed)
        self.assertFalse(fake_conn.rolled_back)

    def test_returns_count_based_on_before_after(self):
        fake_conn = FakeConnection()
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            inserted = delivery_db_writer.insert_delivery_rows("035", make_delivery_rows(3))
        self.assertEqual(inserted, 3)

    def test_duplicate_delivery_id_not_counted_twice(self):
        fake_conn = FakeConnection()
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            delivery_db_writer.insert_delivery_rows("035", make_delivery_rows(3))
            inserted_second_time = delivery_db_writer.insert_delivery_rows("035", make_delivery_rows(3))
        self.assertEqual(inserted_second_time, 0)

    def test_all_rows_invalid_does_not_open_connection(self):
        rows = [{"id": None}]
        with mock.patch.object(delivery_db_writer, "_connection") as mock_conn:
            result = delivery_db_writer.insert_delivery_rows("035", rows)
        self.assertEqual(result, 0)
        mock_conn.assert_not_called()

    def test_executemany_failure_falls_back_to_row_by_row(self):
        fake_conn = FakeConnection(fail_on_executemany=True)
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            inserted = delivery_db_writer.insert_delivery_rows("035", make_delivery_rows(3))
        self.assertEqual(inserted, 3)

    def test_row_by_row_fallback_identifies_bad_row(self):
        fake_conn = FakeConnection(fail_on_executemany=True, fail_row_index=1)
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            with self.assertRaises(RuntimeError) as ctx:
                delivery_db_writer.insert_delivery_rows("035", make_delivery_rows(3))
        self.assertIn("ligne 1", str(ctx.exception))
        self.assertIn("delivery-1", str(ctx.exception))

    def test_table_creation_checked_once_then_cached(self):
        fake_conn = FakeConnection()
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            delivery_db_writer.insert_delivery_rows("035", make_delivery_rows(1))
            delivery_db_writer.insert_delivery_rows("110", [{"id": "delivery-other"}])
        create_statements = [sql for sql, _ in fake_conn.cursor_obj.executed if "CREATE TABLE" in sql]
        self.assertEqual(len(create_statements), 1)

    def test_preexisting_table_missing_column_gets_added(self):
        existing = {
            "nom magasin", "n° bon livraison", "nom réception", "date", "date validation",
            "validé", "créé par", "validé par", "statut commande", "quantité totale",
            "montant total H.T.", "fournisseur", "code fournisseur", "n° commande",
            "nom commande", "date commande", "id réception",
        }  # numéro magasin manque
        fake_conn = FakeConnection(existing_columns=existing)
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            delivery_db_writer.insert_delivery_rows("035", make_delivery_rows(1))
        alter_statements = fake_conn.cursor_obj.alter_table_calls
        self.assertEqual(len(alter_statements), 1)
        self.assertIn("numéro magasin", alter_statements[0])
        self.assertIn("NULL", alter_statements[0])


class TestInsertDeliveryLineRows(unittest.TestCase):
    def setUp(self):
        delivery_db_writer._delivery_table_ensured = False
        delivery_db_writer._delivery_line_table_ensured = False

    def test_builds_idempotent_query_on_line_id(self):
        fake_conn = FakeConnection()
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            delivery_db_writer.insert_delivery_line_rows("035", make_delivery_line_rows(2))
        sql, params_list = fake_conn.cursor_obj.executemany_calls[0]
        self.assertIn("WHERE NOT EXISTS", sql)
        self.assertIn("[InstanceId] = ?", sql)
        self.assertEqual(params_list[0][-1], "line-0")
        self.assertEqual(params_list[0][0], "line-0")  # InstanceId
        self.assertEqual(params_list[0][14], "035")  # ShopReference

    def test_commits_once_all_rows_succeed(self):
        fake_conn = FakeConnection()
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            delivery_db_writer.insert_delivery_line_rows("035", make_delivery_line_rows(3))
        self.assertTrue(fake_conn.committed)
        self.assertFalse(fake_conn.rolled_back)

    def test_supplier_propagated_from_parent_delivery(self):
        """SupplierNam/SupplierCod ne sont pas dans delivery_line.delivery (seulement id/name/
        date) — résolus par lookup sur delivery_asten_2026, déjà insérée avant les lignes."""
        fake_conn = FakeConnection()
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            delivery_db_writer.insert_delivery_rows("035", make_delivery_rows(1))
            delivery_db_writer.insert_delivery_line_rows("035", make_delivery_line_rows(1, delivery_id="delivery-0"))
        sql, params_list = fake_conn.cursor_obj.executemany_calls[-1]
        self.assertEqual(params_list[0][6], "TERRA-CONSULTING")  # SupplierNam
        self.assertEqual(params_list[0][7], "123196")  # SupplierCod

    def test_returns_count_based_on_before_after(self):
        fake_conn = FakeConnection()
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            inserted = delivery_db_writer.insert_delivery_line_rows("035", make_delivery_line_rows(3))
        self.assertEqual(inserted, 3)

    def test_duplicate_line_id_not_counted_twice(self):
        fake_conn = FakeConnection()
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            delivery_db_writer.insert_delivery_line_rows("035", make_delivery_line_rows(3))
            inserted_second_time = delivery_db_writer.insert_delivery_line_rows("035", make_delivery_line_rows(3))
        self.assertEqual(inserted_second_time, 0)

    def test_all_rows_invalid_does_not_open_connection(self):
        rows = [{"id": None, "ean": None, "delivery": {}}]
        with mock.patch.object(delivery_db_writer, "_connection") as mock_conn:
            result = delivery_db_writer.insert_delivery_line_rows("035", rows)
        self.assertEqual(result, 0)
        mock_conn.assert_not_called()

    def test_executemany_failure_falls_back_to_row_by_row(self):
        fake_conn = FakeConnection(fail_on_executemany=True)
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            inserted = delivery_db_writer.insert_delivery_line_rows("035", make_delivery_line_rows(3))
        self.assertEqual(inserted, 3)

    def test_row_by_row_fallback_identifies_bad_row(self):
        fake_conn = FakeConnection(fail_on_executemany=True, fail_row_index=1)
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            with self.assertRaises(RuntimeError) as ctx:
                delivery_db_writer.insert_delivery_line_rows("035", make_delivery_line_rows(3))
        self.assertIn("ligne 1", str(ctx.exception))
        self.assertIn("line-1", str(ctx.exception))


class TestLegacyColumnRename(unittest.TestCase):
    """Migration automatique le 2026-11-24 : une table delivery_line_asten_2026 déjà créée
    avec l'ancien schéma français doit être renommée en place (sp_rename, préserve les données),
    sans intervention manuelle en SSMS."""

    def setUp(self):
        delivery_db_writer._delivery_table_ensured = False
        delivery_db_writer._delivery_line_table_ensured = False

    def test_legacy_french_table_gets_columns_renamed_to_full_names_in_one_pass(self):
        """Table jamais migrée (ancien schéma français d'origine) : les deux migrations en
        chaîne (français -> abrégé -> noms complets) doivent s'appliquer dans le même appel."""
        legacy_columns = {
            "id réception", "n° bon livraison", "EAN", "libellé produit",
            "département produit", "quantité commandée", "quantité livrée",
            "quantité retournée", "prix vente", "prix achat T.T.C.", "prix achat produit",
            "prix achat H.T.", "valorisation H.T.", "valorisation T.T.C.", "id ligne",
        }
        fake_conn = FakeConnection(existing_columns=legacy_columns)
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            delivery_db_writer.insert_delivery_line_rows("035", make_delivery_line_rows(1))

        renamed_text = " ".join(fake_conn.cursor_obj.rename_calls)
        self.assertIn("[id réception]", renamed_text)
        self.assertIn("InstanceId", renamed_text)
        self.assertIn("[n° bon livraison]", renamed_text)
        self.assertIn("DeliveryNumber", renamed_text)
        self.assertIn("ProductLabel", renamed_text)
        # SupplierNam/SupplierCod n'existent pas dans l'ancien schéma français (le fournisseur
        # est résolu par lookup, jamais stocké directement sur delivery_line) : rien à renommer
        # pour ces deux-là tant que les colonnes n'ont jamais été créées.
        self.assertNotIn("SupplierNam", renamed_text)

    def test_abbreviated_schema_table_gets_renamed_to_full_names(self):
        """Table déjà migrée vers le schéma abrégé (commit 143b7fb) mais pas encore vers les
        noms complets du 2026-11-25 : seule la 2e migration doit s'appliquer."""
        abbreviated_columns = {
            "InstanceId", "DeliveryNum", "DeliveryDate", "OrderRefere", "ProductEAN",
            "ProductLabe", "SupplierNam", "SupplierCod", "BuyingPrice", "ProductSelli",
            "Quantity", "CreatedAt", "UpdatedAt", "StockMove", "ShopReference",
        }
        fake_conn = FakeConnection(existing_columns=abbreviated_columns)
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            delivery_db_writer.insert_delivery_line_rows("035", make_delivery_line_rows(1))

        renames = fake_conn.cursor_obj.rename_calls
        self.assertEqual(len(renames), 7)
        renamed_text = " ".join(renames)
        self.assertIn("[DeliveryNum]", renamed_text)
        self.assertIn("DeliveryNumber", renamed_text)

    def test_already_migrated_table_is_not_renamed_again(self):
        new_columns = {
            "InstanceId", "DeliveryNumber", "DeliveryDate", "OrderReference", "ProductEAN",
            "ProductLabel", "SupplierName", "SupplierCode", "BuyingPriceExclTax",
            "ProductSellingPrice", "Quantity", "CreatedAt", "UpdatedAt", "StockMove",
            "ShopReference",
        }
        fake_conn = FakeConnection(existing_columns=new_columns)
        with mock.patch.object(delivery_db_writer, "_connection", return_value=fake_conn):
            delivery_db_writer.insert_delivery_line_rows("035", make_delivery_line_rows(1))
        self.assertEqual(fake_conn.cursor_obj.rename_calls, [])


if __name__ == "__main__":
    unittest.main()
