"""Vérifie supplier_order_db_writer.py : même principe que test_delivery_db_writer.py
(connexion factice, jamais de vraie base touchée), mais DEUX tables séparées
(supplier_order_asten_2026 / supplier_order_line_asten_2026) avec leurs propres clés
anti-doublon ([id commande] / [id ligne])."""
import os
import sys
import unittest
from decimal import Decimal
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import supplier_order_db_writer


def make_supplier_order_rows(n: int) -> list:
    return [
        {
            "id": f"order-{i}", "reference": f"CMD{i}", "external_reference": f"EXT{i}",
            "date": "2026-11-24T08:58:20", "validation_date": "2026-11-24T08:59:13.462793",
            "delivery_date": "2026-11-25", "status_display": "en attente de livraison",
            "created_by": "jckouadio", "validated_by": "jckouadio",
            "supplier": {"name": "TERRA-CONSULTING", "code": "123196"},
        }
        for i in range(n)
    ]


def make_supplier_order_line_rows(n: int, order_id: str = "order-0") -> list:
    return [
        {
            "id": f"line-{i}", "ean": f"EAN{i}", "label_1": f"ARTICLE {i}", "is_delivered": False,
            "quantity": "64.000", "delivered_quantity": 0.0, "quantity_to_be_delivered": "64.000",
            "selling_price": "1000.00", "buying_price_incl_tax": "675.00",
            "product_buying_price": "572.00", "buying_price_excl_tax": "572.00",
            "valorisation": "36608", "valorisation_incl_tax": "43200",
            "ordering_unit": "carton", "product_ordering_unit": "piece",
            "supplier_reference": "100528693", "created_at": "2026-11-24T10:00:00",
            "updated_at": "2026-11-24T10:05:00",
            "order": {"id": order_id, "reference": "CMD0"},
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
        self._fail_on_executemany = fail_on_executemany
        self._fail_row_index = fail_row_index
        self._insert_execute_count = 0
        self._pending_fetchone = None
        self._pending_fetchall = None
        self._existing_columns = existing_columns if existing_columns is not None else {
            "InstanceId", "CreatedAt", "Reference", "ShopReference", "OrderDate",
            "ValidationDate", "DeliveryDate", "SupplierName", "SupplierCode",
            "IsDelivered", "DeliveredQuantity", "QuantityToBeDelivered", "Valorisation",
            "ValorisationInclTax", "EAN", "ProductLabel", "BuyingPriceInclTax",
            "ProductBuyingPrice", "Quantity", "OrderingUnit", "ProductOrderingUnit",
            "BuyingPriceExclTax", "SellingPrice", "SupplierReference", "OrderReference",
            "UpdatedAt",
        }
        self._dedup_keys = set()

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if "SELECT COUNT" in sql and "IN (" in sql:
            count = sum(1 for k in params if ("line", k) in self._dedup_keys)
            self._pending_fetchone = (count,)
        elif "SELECT COUNT" in sql:
            key = params[0]
            count = sum(1 for k in self._dedup_keys if k[0] == "order_shop" and k[1] == key)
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
            self._apply_insert(params)

    def _apply_insert(self, params):
        self._route_dedup(params)

    def _route_dedup(self, params):
        # supplier_order : (order_id, created_at, reference, shop_ref, ..., order_id) ->
        #   10 valeurs (9 colonnes + 1 WHERE)
        # supplier_order_line : (line_id, ..., line_id) -> 20 valeurs (19 colonnes + 1 WHERE)
        if len(params) == 10:
            order_id, shop_ref = params[0], params[3]
            id_key = ("order_id", order_id)
            if id_key not in self._dedup_keys:
                self._dedup_keys.add(id_key)
                self._dedup_keys.add(("order_shop", shop_ref, order_id))
        elif len(params) == 20:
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
            self.assertFalse(supplier_order_db_writer.is_configured())

    def test_true_when_enabled_and_complete(self):
        env = {"DB_ENABLED": "true", "DB_SERVER": "s", "DB_NAME": "n", "DB_USER": "u", "DB_PASSWORD": "p"}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertTrue(supplier_order_db_writer.is_configured())


class TestNumeric(unittest.TestCase):
    def test_none_stays_none(self):
        self.assertIsNone(supplier_order_db_writer._numeric(None))

    def test_french_comma_decimal_is_normalized(self):
        self.assertEqual(supplier_order_db_writer._numeric("12,50"), Decimal("12.50"))

    def test_garbage_string_becomes_none_not_raises(self):
        self.assertIsNone(supplier_order_db_writer._numeric("non-numérique"))


class TestSplitValidSupplierOrderRows(unittest.TestCase):
    def test_rows_without_id_are_excluded(self):
        rows = [{"id": "o1"}, {"id": None}, {"id": "o3"}]
        valid, skipped = supplier_order_db_writer._split_valid_supplier_order_rows(rows)
        self.assertEqual(len(valid), 2)
        self.assertEqual(skipped, 1)


class TestSplitValidSupplierOrderLineRows(unittest.TestCase):
    def test_rows_without_id_ean_or_order_parent_are_excluded(self):
        rows = [
            {"id": "l1", "ean": "E1", "order": {"id": "o1"}},
            {"id": None, "ean": "E2", "order": {"id": "o1"}},
            {"id": "l3", "ean": None, "order": {"id": "o1"}},
            {"id": "l4", "ean": "E4", "order": {}},
            {"id": "l5", "ean": "E5", "order": {"id": "o1"}},
        ]
        valid, skipped = supplier_order_db_writer._split_valid_supplier_order_line_rows(rows)
        self.assertEqual(len(valid), 2)
        self.assertEqual(skipped, 3)


class TestInsertSupplierOrderRows(unittest.TestCase):
    def setUp(self):
        supplier_order_db_writer._supplier_order_table_ensured = False
        supplier_order_db_writer._supplier_order_line_table_ensured = False

    def test_builds_idempotent_query_on_order_id(self):
        fake_conn = FakeConnection()
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            supplier_order_db_writer.insert_supplier_order_rows("035", make_supplier_order_rows(2))
        sql, params_list = fake_conn.cursor_obj.executemany_calls[0]
        self.assertIn("WHERE NOT EXISTS", sql)
        self.assertIn("[InstanceId] = ?", sql)
        self.assertEqual(params_list[0][-1], "order-0")
        self.assertEqual(params_list[0][0], "order-0")

    def test_commits_once_all_rows_succeed(self):
        fake_conn = FakeConnection()
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            supplier_order_db_writer.insert_supplier_order_rows("035", make_supplier_order_rows(3))
        self.assertTrue(fake_conn.committed)
        self.assertFalse(fake_conn.rolled_back)

    def test_returns_count_based_on_before_after(self):
        fake_conn = FakeConnection()
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            inserted = supplier_order_db_writer.insert_supplier_order_rows("035", make_supplier_order_rows(3))
        self.assertEqual(inserted, 3)

    def test_duplicate_order_id_not_counted_twice(self):
        fake_conn = FakeConnection()
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            supplier_order_db_writer.insert_supplier_order_rows("035", make_supplier_order_rows(3))
            inserted_second_time = supplier_order_db_writer.insert_supplier_order_rows("035", make_supplier_order_rows(3))
        self.assertEqual(inserted_second_time, 0)

    def test_all_rows_invalid_does_not_open_connection(self):
        rows = [{"id": None}]
        with mock.patch.object(supplier_order_db_writer, "_connection") as mock_conn:
            result = supplier_order_db_writer.insert_supplier_order_rows("035", rows)
        self.assertEqual(result, 0)
        mock_conn.assert_not_called()

    def test_executemany_failure_falls_back_to_row_by_row(self):
        fake_conn = FakeConnection(fail_on_executemany=True)
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            inserted = supplier_order_db_writer.insert_supplier_order_rows("035", make_supplier_order_rows(3))
        self.assertEqual(inserted, 3)

    def test_row_by_row_fallback_identifies_bad_row(self):
        fake_conn = FakeConnection(fail_on_executemany=True, fail_row_index=1)
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            with self.assertRaises(RuntimeError) as ctx:
                supplier_order_db_writer.insert_supplier_order_rows("035", make_supplier_order_rows(3))
        self.assertIn("ligne 1", str(ctx.exception))
        self.assertIn("order-1", str(ctx.exception))

    def test_table_creation_checked_once_then_cached(self):
        fake_conn = FakeConnection()
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            supplier_order_db_writer.insert_supplier_order_rows("035", make_supplier_order_rows(1))
            supplier_order_db_writer.insert_supplier_order_rows("110", [{"id": "order-other"}])
        create_statements = [sql for sql, _ in fake_conn.cursor_obj.executed if "CREATE TABLE" in sql]
        self.assertEqual(len(create_statements), 1)

    def test_preexisting_table_missing_column_gets_added(self):
        existing = {
            "Reference", "OrderDate", "ValidationDate", "DeliveryDate",
            "CreatedAt", "SupplierName", "SupplierCode", "InstanceId",
        }  # ShopReference manque
        fake_conn = FakeConnection(existing_columns=existing)
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            supplier_order_db_writer.insert_supplier_order_rows("035", make_supplier_order_rows(1))
        alter_statements = fake_conn.cursor_obj.alter_table_calls
        self.assertEqual(len(alter_statements), 1)
        self.assertIn("ShopReference", alter_statements[0])
        self.assertIn("NULL", alter_statements[0])


class TestInsertSupplierOrderLineRows(unittest.TestCase):
    def setUp(self):
        supplier_order_db_writer._supplier_order_table_ensured = False
        supplier_order_db_writer._supplier_order_line_table_ensured = False

    def test_builds_idempotent_query_on_line_id(self):
        fake_conn = FakeConnection()
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            supplier_order_db_writer.insert_supplier_order_line_rows("035", make_supplier_order_line_rows(2))
        sql, params_list = fake_conn.cursor_obj.executemany_calls[0]
        self.assertIn("WHERE NOT EXISTS", sql)
        self.assertIn("[InstanceId] = ?", sql)
        self.assertEqual(params_list[0][-1], "line-0")
        self.assertEqual(params_list[0][0], "line-0")  # InstanceId
        self.assertEqual(params_list[0][16], "CMD0")  # OrderReference (order.reference)

    def test_commits_once_all_rows_succeed(self):
        fake_conn = FakeConnection()
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            supplier_order_db_writer.insert_supplier_order_line_rows("035", make_supplier_order_line_rows(3))
        self.assertTrue(fake_conn.committed)
        self.assertFalse(fake_conn.rolled_back)

    def test_returns_count_based_on_before_after(self):
        fake_conn = FakeConnection()
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            inserted = supplier_order_db_writer.insert_supplier_order_line_rows("035", make_supplier_order_line_rows(3))
        self.assertEqual(inserted, 3)

    def test_duplicate_line_id_not_counted_twice(self):
        fake_conn = FakeConnection()
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            supplier_order_db_writer.insert_supplier_order_line_rows("035", make_supplier_order_line_rows(3))
            inserted_second_time = supplier_order_db_writer.insert_supplier_order_line_rows("035", make_supplier_order_line_rows(3))
        self.assertEqual(inserted_second_time, 0)

    def test_all_rows_invalid_does_not_open_connection(self):
        rows = [{"id": None, "ean": None, "order": {}}]
        with mock.patch.object(supplier_order_db_writer, "_connection") as mock_conn:
            result = supplier_order_db_writer.insert_supplier_order_line_rows("035", rows)
        self.assertEqual(result, 0)
        mock_conn.assert_not_called()

    def test_executemany_failure_falls_back_to_row_by_row(self):
        fake_conn = FakeConnection(fail_on_executemany=True)
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            inserted = supplier_order_db_writer.insert_supplier_order_line_rows("035", make_supplier_order_line_rows(3))
        self.assertEqual(inserted, 3)

    def test_row_by_row_fallback_identifies_bad_row(self):
        fake_conn = FakeConnection(fail_on_executemany=True, fail_row_index=1)
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            with self.assertRaises(RuntimeError) as ctx:
                supplier_order_db_writer.insert_supplier_order_line_rows("035", make_supplier_order_line_rows(3))
        self.assertIn("ligne 1", str(ctx.exception))
        self.assertIn("line-1", str(ctx.exception))


class TestLegacyColumnRename(unittest.TestCase):
    """Migration automatique le 2026-11-24 : ces tables avaient déjà été créées une fois en
    prod avec l'ancien schéma français (confirmé par erreur réelle : INSERT échoué sur
    "numéro magasin" NOT NULL encore présente, non alimentée par le nouveau code) — doivent être
    renommées en place (sp_rename, préserve les données), sans intervention manuelle en SSMS."""

    def setUp(self):
        supplier_order_db_writer._supplier_order_table_ensured = False
        supplier_order_db_writer._supplier_order_line_table_ensured = False

    def test_legacy_french_supplier_order_table_gets_renamed_to_final_names_in_one_pass(self):
        """Table jamais migrée (ancien schéma français d'origine) : les deux migrations en
        chaîne (français -> intermédiaire -> noms définitifs) doivent s'appliquer ensemble."""
        legacy_columns = {
            "numéro magasin", "n° commande", "référence externe", "date", "date validation",
            "date livraison prévue", "statut", "créé par", "validé par", "fournisseur",
            "code fournisseur", "id commande",
        }
        fake_conn = FakeConnection(existing_columns=legacy_columns)
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            supplier_order_db_writer.insert_supplier_order_rows("035", make_supplier_order_rows(1))

        renamed_text = " ".join(fake_conn.cursor_obj.rename_calls)
        self.assertIn("[numéro magasin]", renamed_text)
        self.assertIn("ShopReference", renamed_text)
        self.assertIn("[id commande]", renamed_text)
        self.assertIn("InstanceId", renamed_text)
        self.assertIn("Reference", renamed_text)
        self.assertIn("SupplierName", renamed_text)
        self.assertIn("SupplierCode", renamed_text)
        self.assertIn("CreatedAt", renamed_text)

    def test_intermediate_schema_supplier_order_table_gets_renamed_to_final_names(self):
        """Table déjà migrée vers le schéma intermédiaire (commit 792c916) mais pas encore vers
        les noms définitifs du 2026-11-25 : seule la 2e migration doit s'appliquer."""
        intermediate_columns = {
            "InstanceId", "OrderNum", "ExternalRef", "OrderDate", "ValidationDate",
            "DeliveryDate", "Status", "CreatedBy", "ValidatedBy", "SupplierNam",
            "SupplierCod", "ShopReference",
        }
        fake_conn = FakeConnection(existing_columns=intermediate_columns)
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            supplier_order_db_writer.insert_supplier_order_rows("035", make_supplier_order_rows(1))

        renames = fake_conn.cursor_obj.rename_calls
        self.assertEqual(len(renames), 4)
        renamed_text = " ".join(renames)
        self.assertIn("[OrderNum]", renamed_text)
        self.assertIn("Reference", renamed_text)
        self.assertIn("[CreatedBy]", renamed_text)
        self.assertIn("CreatedAt", renamed_text)

    def test_legacy_french_supplier_order_line_table_gets_renamed_to_final_names(self):
        legacy_columns = {
            "id commande", "n° commande", "EAN", "libellé produit", "livré",
            "quantité commandée", "quantité livrée", "quantité restant à livrer", "prix vente",
            "prix achat T.T.C.", "prix achat produit", "prix achat H.T.",
            "valorisation H.T.", "valorisation T.T.C.", "id ligne",
        }
        fake_conn = FakeConnection(existing_columns=legacy_columns)
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            supplier_order_db_writer.insert_supplier_order_line_rows("035", make_supplier_order_line_rows(1))

        renamed_text = " ".join(fake_conn.cursor_obj.rename_calls)
        self.assertIn("[id ligne]", renamed_text)
        self.assertIn("InstanceId", renamed_text)
        self.assertIn("[livré]", renamed_text)
        self.assertIn("IsDelivered", renamed_text)
        self.assertIn("DeliveredQuantity", renamed_text)
        self.assertIn("QuantityToBeDelivered", renamed_text)
        self.assertIn("OrderReference", renamed_text)

    def test_intermediate_schema_supplier_order_line_table_gets_renamed_to_final_names(self):
        intermediate_columns = {
            "InstanceId", "IsDelivered", "DeliveredQu", "QuantityToB", "Valorisation",
            "ValorisationI", "EAN", "ProductLabe", "BuyingPrice", "ProductBuyi", "Quantity",
            "OrderingUni", "ProductOrd", "BuyingPriceI", "SellingPrice", "SupplierRefe",
            "OrderRefere", "CreatedAt", "UpdatedAt",
        }
        fake_conn = FakeConnection(existing_columns=intermediate_columns)
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            supplier_order_db_writer.insert_supplier_order_line_rows("035", make_supplier_order_line_rows(1))

        renames = fake_conn.cursor_obj.rename_calls
        self.assertEqual(len(renames), 7)
        renamed_text = " ".join(renames)
        self.assertIn("[DeliveredQu]", renamed_text)
        self.assertIn("DeliveredQuantity", renamed_text)

    def test_already_migrated_tables_are_not_renamed_again(self):
        fake_conn = FakeConnection()
        with mock.patch.object(supplier_order_db_writer, "_connection", return_value=fake_conn):
            supplier_order_db_writer.insert_supplier_order_rows("035", make_supplier_order_rows(1))
        self.assertEqual(fake_conn.cursor_obj.rename_calls, [])


if __name__ == "__main__":
    unittest.main()
