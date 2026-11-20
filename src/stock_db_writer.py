"""Écrit les mouvements de stock RPOS directement en SQL Server, EN PLUS du CSV produit par
stock_csv_writer.py — jamais à sa place. Désactivé par défaut (DB_ENABLED vide/absent), même
configuration .env que db_writer.py (DB_SERVER/DB_NAME/DB_USER/DB_PASSWORD/DB_DRIVER), mais
table séparée (DB_STOCK_TABLE, défaut "mouvements_stock_asten_2026") — ventes et mouvements de
stock ne doivent jamais partager une table.

Anti-doublon sur [id mouvement] (UUID RPOS, unique par mouvement — contrairement aux ventes,
pas besoin de composer plusieurs champs) via INSERT ... WHERE NOT EXISTS, une seule transaction
par appel à insert_rows() (un appel = une tranche de synchro, cf. run_stock.py).

Aucune variable d'environnement n'est lue au niveau module (seulement à l'intérieur des
fonctions), même précaution que db_writer.py.
"""
import json
import os
from decimal import Decimal, InvalidOperation

from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))

_table_ensured = False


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


def _table_name() -> str:
    raw = os.environ.get("DB_STOCK_TABLE", "mouvements_stock_asten_2026").strip()
    return "[" + raw.replace("]", "]]") + "]"


_INSERT_SQL_TEMPLATE = """
INSERT INTO {table} (
    [numéro magasin], [EAN], [Libellé produit], [EAN variante], [N° de lot], [EAN fin de vie],
    [code type mouvement], [type mouvement], [quantité], [quantité avant mouvement],
    [prix de vente], [prix d'achat H.T.], [gs1 128], [id mouvement], [date]
)
SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
WHERE NOT EXISTS (
    SELECT 1 FROM {table}
    WHERE [id mouvement] = ?
);
"""

_COUNT_SQL_TEMPLATE = "SELECT COUNT(*) FROM {table} WHERE [numéro magasin] = ?;"


def _format_date(raw):
    """Même précaution que db_writer._format_sale_date — RPOS renvoie en principe une chaîne ISO
    ("2026-11-17T10:23:00.278425"), mais une valeur vide/imbriquée ne doit jamais faire planter
    toute la tranche (-> NULL plutôt que lever)."""
    if raw is None:
        return None
    if isinstance(raw, (dict, list)):
        return None
    raw = str(raw).strip()
    return raw if raw else None


def _scalar(value, max_len=None):
    """Même logique que db_writer._scalar — sérialise un dict/list imprévu en JSON plutôt que de
    planter, tronque à max_len si la colonne cible est plus étroite que la valeur réelle."""
    if isinstance(value, (dict, list)):
        value = json.dumps(value, ensure_ascii=False)
    if max_len is not None and isinstance(value, str) and len(value) > max_len:
        value = value[:max_len]
    return value


def _numeric(value):
    """Même logique que db_writer._numeric — None/Decimal/int/float/str (virgule française
    normalisée) -> Decimal, ou None si inconvertible, jamais une exception."""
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


_CREATE_TABLE_SQL_TEMPLATE = """
IF OBJECT_ID(N'dbo.{table_unquoted}', N'U') IS NULL
BEGIN
    CREATE TABLE {table} (
        id                           BIGINT IDENTITY(1,1) PRIMARY KEY,
        [numéro magasin]             NVARCHAR(20)    NOT NULL,
        [EAN]                        NVARCHAR(50)    NOT NULL,
        [Libellé produit]            NVARCHAR(255)   NULL,
        [EAN variante]               NVARCHAR(100)   NULL,
        [N° de lot]                  NVARCHAR(100)   NULL,
        [EAN fin de vie]             NVARCHAR(100)   NULL,
        [code type mouvement]        NVARCHAR(50)    NULL,
        [type mouvement]             NVARCHAR(100)   NULL,
        [quantité]                   DECIMAL(18,3)   NULL,
        [quantité avant mouvement]   DECIMAL(18,3)   NULL,
        [prix de vente]              DECIMAL(18,2)   NULL,
        [prix d'achat H.T.]          DECIMAL(18,2)   NULL,
        [gs1 128]                    NVARCHAR(100)   NULL,
        [id mouvement]               NVARCHAR(50)    NOT NULL,
        [date]                       DATETIME2       NULL,
        inserted_at                  DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT UQ_{table_unquoted}_dedup UNIQUE ([id mouvement])
    );
END;
"""

_EXPECTED_COLUMNS = {
    "numéro magasin": "NVARCHAR(20) NULL",
    "EAN": "NVARCHAR(50) NULL",
    "Libellé produit": "NVARCHAR(255) NULL",
    "EAN variante": "NVARCHAR(100) NULL",
    "N° de lot": "NVARCHAR(100) NULL",
    "EAN fin de vie": "NVARCHAR(100) NULL",
    "code type mouvement": "NVARCHAR(50) NULL",
    "type mouvement": "NVARCHAR(100) NULL",
    "quantité": "DECIMAL(18,3) NULL",
    "quantité avant mouvement": "DECIMAL(18,3) NULL",
    "prix de vente": "DECIMAL(18,2) NULL",
    "prix d'achat H.T.": "DECIMAL(18,2) NULL",
    "gs1 128": "NVARCHAR(100) NULL",
    "id mouvement": "NVARCHAR(50) NULL",
    "date": "DATETIME2 NULL",
}

_EXISTING_COLUMNS_SQL = "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = ?;"


def _add_missing_columns(conn, table_unquoted: str) -> None:
    cursor = conn.cursor()
    cursor.execute(_EXISTING_COLUMNS_SQL, (table_unquoted,))
    existing = {row[0] for row in cursor.fetchall()}
    missing = {name: decl for name, decl in _EXPECTED_COLUMNS.items() if name not in existing}
    if not missing:
        return
    table = _table_name()
    for name, decl in missing.items():
        cursor.execute(f"ALTER TABLE {table} ADD [{name}] {decl};")
    conn.commit()


def _ensure_table_exists(conn) -> None:
    global _table_ensured
    if _table_ensured:
        return
    table_unquoted = os.environ.get("DB_STOCK_TABLE", "mouvements_stock_asten_2026").strip()
    sql = _CREATE_TABLE_SQL_TEMPLATE.format(table=_table_name(), table_unquoted=table_unquoted)
    cursor = conn.cursor()
    cursor.execute(sql)
    conn.commit()
    _add_missing_columns(conn, table_unquoted)
    _table_ensured = True


def _split_valid_rows(rows: list) -> tuple:
    """Une ligne sans id (clé anti-doublon) ou sans ean n'a pas d'identité fiable en base —
    exclue de l'insertion DB, reste dans le CSV comme avant."""
    valid, skipped = [], 0
    for row in rows:
        if row.get("id") and row.get("product_ean"):
            valid.append(row)
        else:
            skipped += 1
    return valid, skipped


def insert_rows(shop_reference: str, rows: list) -> int:
    """Insère `rows` (dicts bruts RPOS /api/stock_move/) pour un magasin donné, dans une seule
    transaction. Retourne le nombre de lignes effectivement insérées (hors doublons et hors
    lignes sans id/ean)."""
    valid_rows, _skipped_invalid = _split_valid_rows(rows)
    if not valid_rows:
        return 0

    sql = _INSERT_SQL_TEMPLATE.format(table=_table_name())
    count_sql = _COUNT_SQL_TEMPLATE.format(table=_table_name())
    conn = _connection()
    try:
        _ensure_table_exists(conn)
        cursor = conn.cursor()
        try:
            cursor.fast_executemany = True
        except AttributeError:
            pass

        cursor.execute(count_sql, (shop_reference,))
        count_before = cursor.fetchone()[0]

        EAN_MAX_LEN = 50
        LABEL_MAX_LEN = 250
        VARIANT_MAX_LEN = 100
        TYPE_CODE_MAX_LEN = 50
        TYPE_LABEL_MAX_LEN = 100
        GS1_MAX_LEN = 100
        MOVE_ID_MAX_LEN = 50

        params_list = []
        for row in valid_rows:
            move_id = _scalar(row.get("id"), max_len=MOVE_ID_MAX_LEN)
            params_list.append((
                shop_reference,
                _scalar(row.get("product_ean"), max_len=EAN_MAX_LEN),
                _scalar(row.get("product_label_1"), max_len=LABEL_MAX_LEN),
                _scalar(row.get("product_variant_ean"), max_len=VARIANT_MAX_LEN),
                _scalar(row.get("production_batch_number"), max_len=VARIANT_MAX_LEN),
                _scalar(row.get("end_of_life_product_ean"), max_len=VARIANT_MAX_LEN),
                _scalar(row.get("stock_move_type"), max_len=TYPE_CODE_MAX_LEN),
                _scalar(row.get("stock_move_type_label"), max_len=TYPE_LABEL_MAX_LEN),
                _numeric(row.get("quantity")),
                _numeric(row.get("previous_quantity")),
                _numeric(row.get("selling_price")),
                _numeric(row.get("buying_price_excl_tax")),
                _scalar(row.get("receipt_gs1_128"), max_len=GS1_MAX_LEN),
                move_id,
                _format_date(row.get("date")),
                move_id,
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
                        f"Insertion DB échouée sur la ligne {i} (id mouvement={params[13]!r}, "
                        f"EAN={params[1]!r}, quantité={params[8]!r}, date={params[14]!r}) : {row_err}"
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
