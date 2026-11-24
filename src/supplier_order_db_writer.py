"""Écrit les commandes fournisseur RPOS directement en SQL Server, EN PLUS du CSV produit par
supplier_order_csv_writer.py — jamais à sa place. Désactivé par défaut (DB_ENABLED vide/absent),
même configuration .env que db_writer.py/stock_db_writer.py/delivery_db_writer.py
(DB_SERVER/DB_NAME/DB_USER/DB_PASSWORD/DB_DRIVER), mais DEUX tables séparées
(DB_SUPPLIER_ORDER_TABLE="supplier_order_asten_2026" et
DB_SUPPLIER_ORDER_LINE_TABLE="supplier_order_line_asten_2026"), même principe que
delivery_asten_2026/delivery_line_asten_2026.

Anti-doublon sur [id commande]/[id ligne] (UUID RPOS, chacun unique dans son entité) via
INSERT ... WHERE NOT EXISTS, une seule transaction par appel (un appel = une tranche de synchro,
cf. run_supplier_order.py). supplier_order_line_asten_2026.[id commande] référence
supplier_order_asten_2026.[id commande] — jointure applicative, pas une vraie FK SQL (même
raison que delivery_line : les deux tables peuvent recevoir leurs lignes dans un ordre
quelconque selon la pagination RPOS).

Colonnes monétaires en DECIMAL(18,4) dès la création (pas DECIMAL(18,2)) — leçon du 2026-11-23
sur delivery_db_writer.py, où des valeurs RPOS à plus de 2 décimales étaient arrondies
silencieusement par SQL Server.

Aucune variable d'environnement n'est lue au niveau module (seulement à l'intérieur des
fonctions), même précaution que les autres *_db_writer.py.
"""
import json
import os
from decimal import Decimal, InvalidOperation

from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))

_supplier_order_table_ensured = False
_supplier_order_line_table_ensured = False


def _truthy(raw: str) -> bool:
    return str(raw).strip().lower() in ("1", "true", "yes", "on")


def is_configured() -> bool:
    if not _truthy(os.environ.get("DB_ENABLED", "")):
        return False
    required = ("DB_SERVER", "DB_NAME", "DB_USER", "DB_PASSWORD")
    return all(os.environ.get(name, "").strip() for name in required)


def check_connection() -> None:
    conn = _connection()
    conn.close()


def _connection():
    import pyodbc  # import différé : pas de dépendance dure si DB_ENABLED=false

    driver = os.environ.get("DB_DRIVER", "ODBC Driver 17 for SQL Server")
    server = os.environ["DB_SERVER"]
    database = os.environ["DB_NAME"]
    user = os.environ["DB_USER"]
    password = os.environ["DB_PASSWORD"]
    conn_str = (
        f"DRIVER={{{driver}}};SERVER={server};DATABASE={database};"
        f"UID={user};PWD={password};Encrypt=yes;TrustServerCertificate=yes;"
    )
    conn = pyodbc.connect(conn_str, autocommit=False, timeout=30)
    return conn


def _supplier_order_table_name() -> str:
    raw = os.environ.get("DB_SUPPLIER_ORDER_TABLE", "supplier_order_asten_2026").strip()
    return "[" + raw.replace("]", "]]") + "]"


def _supplier_order_line_table_name() -> str:
    raw = os.environ.get("DB_SUPPLIER_ORDER_LINE_TABLE", "supplier_order_line_asten_2026").strip()
    return "[" + raw.replace("]", "]]") + "]"


def _format_date(raw):
    """Même précaution que les autres *_db_writer.py : jamais laisser passer une valeur
    imbriquée/malformée qui ferait planter toute la tranche."""
    if raw is None:
        return None
    if isinstance(raw, (dict, list)):
        return None
    raw = str(raw).strip()
    return raw if raw else None


def _scalar(value, max_len=None):
    """Même logique que les autres *_db_writer.py : sérialise un dict/list imprévu en JSON
    plutôt que de planter, tronque à max_len si la colonne cible est plus étroite que la valeur
    réelle."""
    if isinstance(value, bool):
        return value
    if isinstance(value, (dict, list)):
        value = json.dumps(value, ensure_ascii=False)
    if max_len is not None and isinstance(value, str) and len(value) > max_len:
        value = value[:max_len]
    return value


def _numeric(value):
    """Même logique que les autres *_db_writer.py : None/Decimal/int/float/str (virgule
    française normalisée) -> Decimal, ou None si inconvertible, jamais une exception."""
    if value is None:
        return None
    if isinstance(value, Decimal):
        return value
    if isinstance(value, (int, float)):
        return Decimal(str(value))
    if isinstance(value, str):
        raw = value.strip().replace(",", ".")
        if not raw:
            return None
        try:
            return Decimal(raw)
        except InvalidOperation:
            return None
    return None


# --- Table supplier_order_asten_2026 (en-têtes de commande) ------------------------------

_SUPPLIER_ORDER_INSERT_SQL_TEMPLATE = """
INSERT INTO {table} (
    [numéro magasin], [n° commande], [référence externe], [date], [date validation],
    [date livraison prévue], [statut], [créé par], [validé par], [fournisseur],
    [code fournisseur], [id commande]
)
SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
WHERE NOT EXISTS (
    SELECT 1 FROM {table}
    WHERE [id commande] = ?
);
"""

_SUPPLIER_ORDER_COUNT_SQL_TEMPLATE = "SELECT COUNT(*) FROM {table} WHERE [numéro magasin] = ?;"

_SUPPLIER_ORDER_CREATE_TABLE_SQL_TEMPLATE = """
IF OBJECT_ID(N'dbo.{table_unquoted}', N'U') IS NULL
BEGIN
    CREATE TABLE {table} (
        id                        BIGINT IDENTITY(1,1) PRIMARY KEY,
        [numéro magasin]          NVARCHAR(20)    NOT NULL,
        [n° commande]             NVARCHAR(50)    NULL,
        [référence externe]       NVARCHAR(255)   NULL,
        [date]                    DATETIME2       NULL,
        [date validation]         DATETIME2       NULL,
        [date livraison prévue]   DATETIME2       NULL,
        [statut]                  NVARCHAR(100)   NULL,
        [créé par]                NVARCHAR(100)   NULL,
        [validé par]              NVARCHAR(100)   NULL,
        [fournisseur]             NVARCHAR(255)   NULL,
        [code fournisseur]        NVARCHAR(50)    NULL,
        [id commande]             NVARCHAR(50)    NOT NULL,
        inserted_at               DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT UQ_{table_unquoted}_dedup UNIQUE ([id commande])
    );
END;
"""

_SUPPLIER_ORDER_EXPECTED_COLUMNS = {
    "numéro magasin": "NVARCHAR(20) NULL",
    "n° commande": "NVARCHAR(50) NULL",
    "référence externe": "NVARCHAR(255) NULL",
    "date": "DATETIME2 NULL",
    "date validation": "DATETIME2 NULL",
    "date livraison prévue": "DATETIME2 NULL",
    "statut": "NVARCHAR(100) NULL",
    "créé par": "NVARCHAR(100) NULL",
    "validé par": "NVARCHAR(100) NULL",
    "fournisseur": "NVARCHAR(255) NULL",
    "code fournisseur": "NVARCHAR(50) NULL",
    "id commande": "NVARCHAR(50) NULL",
}

# --- Table supplier_order_line_asten_2026 (lignes d'article commandées) ------------------

_SUPPLIER_ORDER_LINE_INSERT_SQL_TEMPLATE = """
INSERT INTO {table} (
    [id commande], [n° commande], [EAN], [libellé produit], [livré],
    [quantité commandée], [quantité livrée], [quantité restant à livrer], [prix vente],
    [prix achat T.T.C.], [prix achat produit], [prix achat H.T.],
    [valorisation H.T.], [valorisation T.T.C.], [id ligne]
)
SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
WHERE NOT EXISTS (
    SELECT 1 FROM {table}
    WHERE [id ligne] = ?
);
"""

_SUPPLIER_ORDER_LINE_CREATE_TABLE_SQL_TEMPLATE = """
IF OBJECT_ID(N'dbo.{table_unquoted}', N'U') IS NULL
BEGIN
    CREATE TABLE {table} (
        id                              BIGINT IDENTITY(1,1) PRIMARY KEY,
        [id commande]                   NVARCHAR(50)    NOT NULL,
        [n° commande]                   NVARCHAR(50)    NULL,
        [EAN]                           NVARCHAR(50)    NOT NULL,
        [libellé produit]               NVARCHAR(255)   NULL,
        [livré]                         BIT             NULL,
        [quantité commandée]            DECIMAL(18,3)   NULL,
        [quantité livrée]                DECIMAL(18,3)   NULL,
        [quantité restant à livrer]     DECIMAL(18,3)   NULL,
        [prix vente]                    DECIMAL(18,4)   NULL,
        [prix achat T.T.C.]             DECIMAL(18,4)   NULL,
        [prix achat produit]            DECIMAL(18,4)   NULL,
        [prix achat H.T.]               DECIMAL(18,4)   NULL,
        [valorisation H.T.]             DECIMAL(18,4)   NULL,
        [valorisation T.T.C.]           DECIMAL(18,4)   NULL,
        [id ligne]                      NVARCHAR(50)    NOT NULL,
        inserted_at                     DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT UQ_{table_unquoted}_dedup UNIQUE ([id ligne])
    );
END;
"""

_SUPPLIER_ORDER_LINE_EXPECTED_COLUMNS = {
    "id commande": "NVARCHAR(50) NULL",
    "n° commande": "NVARCHAR(50) NULL",
    "EAN": "NVARCHAR(50) NULL",
    "libellé produit": "NVARCHAR(255) NULL",
    "livré": "BIT NULL",
    "quantité commandée": "DECIMAL(18,3) NULL",
    "quantité livrée": "DECIMAL(18,3) NULL",
    "quantité restant à livrer": "DECIMAL(18,3) NULL",
    "prix vente": "DECIMAL(18,4) NULL",
    "prix achat T.T.C.": "DECIMAL(18,4) NULL",
    "prix achat produit": "DECIMAL(18,4) NULL",
    "prix achat H.T.": "DECIMAL(18,4) NULL",
    "valorisation H.T.": "DECIMAL(18,4) NULL",
    "valorisation T.T.C.": "DECIMAL(18,4) NULL",
    "id ligne": "NVARCHAR(50) NULL",
}

_EXISTING_COLUMNS_SQL = (
    "SELECT COLUMN_NAME, NUMERIC_SCALE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = ?;"
)


def _add_missing_columns(conn, table_name_fn, table_unquoted: str, expected_columns: dict) -> None:
    cursor = conn.cursor()
    cursor.execute(_EXISTING_COLUMNS_SQL, (table_unquoted,))
    existing = {row[0]: row[1] for row in cursor.fetchall()}
    table = table_name_fn()

    missing = {name: decl for name, decl in expected_columns.items() if name not in existing}
    for name, decl in missing.items():
        cursor.execute(f"ALTER TABLE {table} ADD [{name}] {decl};")

    if missing:
        conn.commit()


def _ensure_supplier_order_table_exists(conn) -> None:
    global _supplier_order_table_ensured
    if _supplier_order_table_ensured:
        return
    table_unquoted = os.environ.get("DB_SUPPLIER_ORDER_TABLE", "supplier_order_asten_2026").strip()
    sql = _SUPPLIER_ORDER_CREATE_TABLE_SQL_TEMPLATE.format(
        table=_supplier_order_table_name(), table_unquoted=table_unquoted
    )
    cursor = conn.cursor()
    cursor.execute(sql)
    conn.commit()
    _add_missing_columns(conn, _supplier_order_table_name, table_unquoted, _SUPPLIER_ORDER_EXPECTED_COLUMNS)
    _supplier_order_table_ensured = True


def _ensure_supplier_order_line_table_exists(conn) -> None:
    global _supplier_order_line_table_ensured
    if _supplier_order_line_table_ensured:
        return
    table_unquoted = os.environ.get("DB_SUPPLIER_ORDER_LINE_TABLE", "supplier_order_line_asten_2026").strip()
    sql = _SUPPLIER_ORDER_LINE_CREATE_TABLE_SQL_TEMPLATE.format(
        table=_supplier_order_line_table_name(), table_unquoted=table_unquoted
    )
    cursor = conn.cursor()
    cursor.execute(sql)
    conn.commit()
    _add_missing_columns(
        conn, _supplier_order_line_table_name, table_unquoted, _SUPPLIER_ORDER_LINE_EXPECTED_COLUMNS
    )
    _supplier_order_line_table_ensured = True


def _split_valid_supplier_order_rows(rows: list) -> tuple:
    valid, skipped = [], 0
    for row in rows:
        if row.get("id"):
            valid.append(row)
        else:
            skipped += 1
    return valid, skipped


def _split_valid_supplier_order_line_rows(rows: list) -> tuple:
    """Une ligne sans id (clé anti-doublon), sans ean, ou sans sa commande parente (jointure vers
    supplier_order_asten_2026) n'a pas d'identité fiable en base — exclue de l'insertion DB,
    reste dans le CSV comme avant."""
    valid, skipped = [], 0
    for row in rows:
        order = row.get("order") or {}
        if row.get("id") and row.get("ean") and order.get("id"):
            valid.append(row)
        else:
            skipped += 1
    return valid, skipped


def insert_supplier_order_rows(shop_reference: str, rows: list) -> int:
    """Insère les en-têtes de commande fournisseur (dicts bruts RPOS /api/supplier_order/) pour
    un magasin donné, dans une seule transaction. Retourne le nombre de lignes effectivement
    insérées (hors doublons et hors lignes sans id)."""
    valid_rows, _skipped_invalid = _split_valid_supplier_order_rows(rows)
    if not valid_rows:
        return 0

    sql = _SUPPLIER_ORDER_INSERT_SQL_TEMPLATE.format(table=_supplier_order_table_name())
    count_sql = _SUPPLIER_ORDER_COUNT_SQL_TEMPLATE.format(table=_supplier_order_table_name())
    conn = _connection()
    try:
        _ensure_supplier_order_table_exists(conn)
        cursor = conn.cursor()
        try:
            cursor.fast_executemany = True
        except AttributeError:
            pass

        cursor.execute(count_sql, (shop_reference,))
        count_before = cursor.fetchone()[0]

        REF_MAX_LEN = 50
        EXT_REF_MAX_LEN = 255
        STATUS_MAX_LEN = 100
        USER_MAX_LEN = 100
        SUPPLIER_NAME_MAX_LEN = 255
        SUPPLIER_CODE_MAX_LEN = 50
        ORDER_ID_MAX_LEN = 50

        params_list = []
        for row in valid_rows:
            supplier = row.get("supplier") or {}
            order_id = _scalar(row.get("id"), max_len=ORDER_ID_MAX_LEN)
            params_list.append((
                shop_reference,
                _scalar(row.get("reference"), max_len=REF_MAX_LEN),
                _scalar(row.get("external_reference"), max_len=EXT_REF_MAX_LEN),
                _format_date(row.get("date")),
                _format_date(row.get("validation_date")),
                _format_date(row.get("delivery_date")),
                _scalar(row.get("status_display"), max_len=STATUS_MAX_LEN),
                _scalar(row.get("created_by"), max_len=USER_MAX_LEN),
                _scalar(row.get("validated_by"), max_len=USER_MAX_LEN),
                _scalar(supplier.get("name"), max_len=SUPPLIER_NAME_MAX_LEN),
                _scalar(supplier.get("code"), max_len=SUPPLIER_CODE_MAX_LEN),
                order_id,
                order_id,
            ))
        try:
            cursor.executemany(sql, params_list)
        except Exception as batch_err:
            conn.rollback()
            cursor = conn.cursor()
            for i, params in enumerate(params_list):
                try:
                    cursor.execute(sql, params)
                except Exception as row_err:
                    conn.rollback()
                    raise RuntimeError(
                        f"Insertion DB échouée sur la ligne {i} (id commande={params[11]!r}, "
                        f"n° commande={params[1]!r}, date={params[3]!r}) : {row_err}"
                    ) from batch_err

        cursor.execute(count_sql, (shop_reference,))
        count_after = cursor.fetchone()[0]

        conn.commit()
        return count_after - count_before
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def insert_supplier_order_line_rows(shop_reference: str, rows: list) -> int:
    """Insère les lignes d'article commandées (dicts bruts RPOS /api/supplier_order_line/) pour
    un magasin donné, dans une seule transaction. Retourne le nombre de lignes effectivement
    insérées (hors doublons et hors lignes sans id/ean/order parent).

    shop_reference n'est pas une colonne de cette table (pas de magasin direct sur une ligne
    d'article commandée — seulement sur sa commande parente), gardé en paramètre uniquement pour
    cohérence d'appel avec les autres insert_rows ; pas utilisé ici."""
    valid_rows, _skipped_invalid = _split_valid_supplier_order_line_rows(rows)
    if not valid_rows:
        return 0

    sql = _SUPPLIER_ORDER_LINE_INSERT_SQL_TEMPLATE.format(table=_supplier_order_line_table_name())
    table = _supplier_order_line_table_name()
    conn = _connection()
    try:
        _ensure_supplier_order_line_table_exists(conn)
        cursor = conn.cursor()
        try:
            cursor.fast_executemany = True
        except AttributeError:
            pass

        ORDER_ID_MAX_LEN = 50
        REF_MAX_LEN = 50
        EAN_MAX_LEN = 50
        LABEL_MAX_LEN = 250
        LINE_ID_MAX_LEN = 50

        line_ids = [_scalar(row.get("id"), max_len=LINE_ID_MAX_LEN) for row in valid_rows]
        placeholders = ", ".join("?" for _ in line_ids)
        count_sql = f"SELECT COUNT(*) FROM {table} WHERE [id ligne] IN ({placeholders});"
        cursor.execute(count_sql, line_ids)
        count_before = cursor.fetchone()[0]

        params_list = []
        for row in valid_rows:
            order = row.get("order") or {}
            line_id = _scalar(row.get("id"), max_len=LINE_ID_MAX_LEN)
            params_list.append((
                _scalar(order.get("id"), max_len=ORDER_ID_MAX_LEN),
                _scalar(order.get("reference"), max_len=REF_MAX_LEN),
                _scalar(row.get("ean"), max_len=EAN_MAX_LEN),
                _scalar(row.get("label_1"), max_len=LABEL_MAX_LEN),
                row.get("is_delivered"),
                _numeric(row.get("quantity")),
                _numeric(row.get("delivered_quantity")),
                _numeric(row.get("quantity_to_be_delivered")),
                _numeric(row.get("selling_price")),
                _numeric(row.get("buying_price_incl_tax")),
                _numeric(row.get("product_buying_price")),
                _numeric(row.get("buying_price_excl_tax")),
                _numeric(row.get("valorisation")),
                _numeric(row.get("valorisation_incl_tax")),
                line_id,
                line_id,
            ))
        try:
            cursor.executemany(sql, params_list)
        except Exception as batch_err:
            conn.rollback()
            cursor = conn.cursor()
            for i, params in enumerate(params_list):
                try:
                    cursor.execute(sql, params)
                except Exception as row_err:
                    conn.rollback()
                    raise RuntimeError(
                        f"Insertion DB échouée sur la ligne {i} (id ligne={params[14]!r}, "
                        f"EAN={params[2]!r}, id commande={params[0]!r}) : {row_err}"
                    ) from batch_err

        cursor.execute(count_sql, line_ids)
        count_after = cursor.fetchone()[0]

        conn.commit()
        return count_after - count_before
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
