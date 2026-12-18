"""Écrit le référentiel articles (+ stock par magasin) RPOS directement en SQL Server, EN PLUS
du CSV produit par product_csv_writer.py — jamais à sa place. Même configuration .env que
db_writer.py/stock_db_writer.py/delivery_db_writer.py (DB_SERVER/DB_NAME/DB_USER/DB_PASSWORD/
DB_DRIVER), table dédiée DB_PRODUCT_TABLE="product_asten_2026".

Upsert sur [id article] (UUID RPOS, unique par magasin+article — le même article peut apparaître
dans plusieurs magasins avec un stock/prix différent, donc la clé anti-doublon est [id article]
ET [numéro magasin] ensemble, pas [id article] seul) via MERGE (UPDATE si la clé existe déjà,
INSERT sinon) — contrairement à delivery (un événement figé une fois créé), un article est un
référentiel qui change en continu (stock, prix), donc chaque réextraction DOIT mettre à jour la
ligne existante plutôt que la dupliquer.

Champs retenus (décision explicite de l'utilisateur le 2026-12-18, ensemble "essentiels", en
miroir de la vue RPOS Articles) : code article (EAN), désignation, stock, prix enseigne (RPOS
global_price, prix par défaut), prix magasin (RPOS shop_price, override spécifique au magasin,
souvent NULL), classification (RPOS department.name), bloqué (RPOS blocked), id article (clé
anti-doublon, RPOS id).

Aucune variable d'environnement n'est lue au niveau module (seulement à l'intérieur des
fonctions), même précaution que db_writer.py/stock_db_writer.py/delivery_db_writer.py.
"""
import json
import os
from decimal import Decimal, InvalidOperation

from dotenv import load_dotenv

from db_retry import retry_on_deadlock

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))

_product_table_ensured = False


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


def _product_table_name() -> str:
    raw = os.environ.get("DB_PRODUCT_TABLE", "product_asten_2026").strip()
    return "[" + raw.replace("]", "]]") + "]"


def _scalar(value, max_len=None):
    """Même logique que db_writer._scalar — sérialise un dict/list imprévu en JSON plutôt que de
    planter, tronque à max_len si la colonne cible est plus étroite que la valeur réelle."""
    if isinstance(value, bool):
        return value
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


_PRODUCT_INSERT_SQL_TEMPLATE = """
MERGE {table} WITH (HOLDLOCK) AS target
USING (SELECT ? AS [id article], ? AS [numéro magasin]) AS src
ON target.[id article] = src.[id article] AND target.[numéro magasin] = src.[numéro magasin]
WHEN MATCHED THEN UPDATE SET
    [nom magasin] = ?, [code article] = ?, [désignation] = ?, [stock] = ?,
    [prix enseigne] = ?, [prix magasin] = ?, [classification] = ?, [bloqué] = ?
WHEN NOT MATCHED THEN INSERT (
    [numéro magasin], [nom magasin], [code article], [désignation], [stock],
    [prix enseigne], [prix magasin], [classification], [bloqué], [id article]
) VALUES (
    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
);
"""

_PRODUCT_CREATE_TABLE_SQL_TEMPLATE = """
IF OBJECT_ID(N'dbo.{table_unquoted}', N'U') IS NULL
BEGIN
    CREATE TABLE {table} (
        id                  BIGINT IDENTITY(1,1) PRIMARY KEY,
        [numéro magasin]    NVARCHAR(20)    NOT NULL,
        [nom magasin]       NVARCHAR(255)   NULL,
        [code article]      NVARCHAR(50)    NULL,
        [désignation]       NVARCHAR(255)   NULL,
        [stock]             DECIMAL(18,4)   NULL,
        [prix enseigne]     DECIMAL(18,4)   NULL,
        [prix magasin]      DECIMAL(18,4)   NULL,
        [classification]    NVARCHAR(255)   NULL,
        [bloqué]            BIT             NULL,
        [id article]        NVARCHAR(50)    NOT NULL,
        inserted_at         DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT UQ_{table_unquoted}_dedup UNIQUE ([id article], [numéro magasin])
    );
END;
"""

_PRODUCT_EXPECTED_COLUMNS = {
    "numéro magasin": "NVARCHAR(20) NULL",
    "nom magasin": "NVARCHAR(255) NULL",
    "code article": "NVARCHAR(50) NULL",
    "désignation": "NVARCHAR(255) NULL",
    "stock": "DECIMAL(18,4) NULL",
    "prix enseigne": "DECIMAL(18,4) NULL",
    "prix magasin": "DECIMAL(18,4) NULL",
    "classification": "NVARCHAR(255) NULL",
    "bloqué": "BIT NULL",
    "id article": "NVARCHAR(50) NULL",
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


def _ensure_product_table_exists(conn) -> None:
    global _product_table_ensured
    if _product_table_ensured:
        return
    table_unquoted = os.environ.get("DB_PRODUCT_TABLE", "product_asten_2026").strip()
    sql = _PRODUCT_CREATE_TABLE_SQL_TEMPLATE.format(table=_product_table_name(), table_unquoted=table_unquoted)
    cursor = conn.cursor()
    cursor.execute(sql)
    conn.commit()
    _add_missing_columns(conn, _product_table_name, table_unquoted, _PRODUCT_EXPECTED_COLUMNS)
    _product_table_ensured = True


def _split_valid_product_rows(rows: list) -> tuple:
    """Une ligne sans id (clé anti-doublon) n'a pas d'identité fiable en base — exclue de
    l'insertion DB, reste dans le CSV comme avant."""
    valid, skipped = [], 0
    for row in rows:
        if row.get("id"):
            valid.append(row)
        else:
            skipped += 1
    return valid, skipped


@retry_on_deadlock()
def insert_product_rows(shop_reference: str, shop_name: str, rows: list) -> int:
    """Upsert des articles (dicts bruts RPOS /api/product/) pour un magasin donné, dans une seule
    transaction : un article déjà en base (même [id article] + [numéro magasin]) est mis à jour
    avec les valeurs actuelles de RPOS (stock, prix, blocage) au lieu d'être ignoré — un article
    est un référentiel qui change en continu, contrairement à une réception figée une fois créée.
    Retourne le nombre de lignes traitées (insérées ou mises à jour), hors lignes sans id.

    @retry_on_deadlock : le MERGE WITH (HOLDLOCK) ci-dessous peut être choisi comme "victime"
    d'un deadlock quand plusieurs magasins écrivent en parallèle (ThreadPoolExecutor) sur cette
    même table — même raison que delivery_db_writer.insert_delivery_rows."""
    valid_rows, _skipped_invalid = _split_valid_product_rows(rows)
    if not valid_rows:
        return 0

    sql = _PRODUCT_INSERT_SQL_TEMPLATE.format(table=_product_table_name())
    conn = _connection()
    try:
        _ensure_product_table_exists(conn)
        cursor = conn.cursor()
        try:
            cursor.fast_executemany = True
        except AttributeError:
            pass

        CODE_MAX_LEN = 50
        LABEL_MAX_LEN = 250
        NAME_MAX_LEN = 250
        PRODUCT_ID_MAX_LEN = 50

        params_list = []
        for row in valid_rows:
            department = row.get("department") or {}
            product_id = _scalar(row.get("id"), max_len=PRODUCT_ID_MAX_LEN)
            common = (
                _scalar(shop_name, max_len=NAME_MAX_LEN),
                _scalar(row.get("ean"), max_len=CODE_MAX_LEN),
                _scalar(row.get("label_1"), max_len=LABEL_MAX_LEN),
                _numeric(row.get("stock")),
                _numeric(row.get("global_price")),
                _numeric(row.get("shop_price")),
                _scalar(department.get("name"), max_len=NAME_MAX_LEN),
                row.get("blocked"),
            )
            # src.[id article]/[numéro magasin] (2) + SET ... (8) + VALUES (10, incl.
            # [numéro magasin]/[id article]) = 20 placeholders au total.
            params_list.append(
                (product_id, shop_reference) + common + (shop_reference,) + common + (product_id,)
            )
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
                        f"Insertion DB échouée sur la ligne {i} (id article={params[0]!r}, "
                        f"code article={params[3]!r}) : {row_err}"
                    ) from batch_err

        conn.commit()
        return len(params_list)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
