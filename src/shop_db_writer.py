"""Écrit le référentiel magasins RPOS (/api/shop/ — infos complètes : adresse, société, SIRET,
fournisseur préféré, etc., PAS le stock/prix d'articles, cf. product_db_writer.py pour ça)
directement en SQL Server, EN PLUS du CSV produit par shop_csv_writer.py — jamais à sa place.
Même configuration .env que les autres writers (DB_SERVER/DB_NAME/DB_USER/DB_PASSWORD/
DB_DRIVER), table dédiée DB_SHOP_TABLE="shop_asten_2026".

Upsert sur [id magasin] (UUID RPOS, unique par magasin) via MERGE (UPDATE si la clé existe déjà,
INSERT sinon) — comme product_db_writer.py, un magasin est un référentiel qui change rarement
mais peut changer (adresse, téléphone, fournisseur préféré) : chaque réextraction DOIT mettre à
jour la ligne existante plutôt que la dupliquer.

Colonnes demandées par l'utilisateur le 2026-12-18 (export brut observé côté RPOS/SQL interne,
confirmées une à une sur /api/shop/ par appel réel le même jour) : la plupart viennent
directement de champs RPOS au même nom (ou équivalent evident, ex: Address1 -> address_1),
preferred_supplier est un objet imbriqué complet (code + nom directement présents, pas besoin
d'appel API supplémentaire) — PreferredSupplierCode/PreferredSupplierName en sont extraits.

Aucune variable d'environnement n'est lue au niveau module (seulement à l'intérieur des
fonctions), même précaution que les autres writers.
"""
import json
import os
from decimal import Decimal, InvalidOperation

from dotenv import load_dotenv

from db_retry import retry_on_deadlock

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))

_shop_table_ensured = False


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


def _shop_table_name() -> str:
    raw = os.environ.get("DB_SHOP_TABLE", "shop_asten_2026").strip()
    return "[" + raw.replace("]", "]]") + "]"


def _scalar(value, max_len=None):
    """Même logique que les autres writers — sérialise un dict/list imprévu en JSON plutôt que
    de planter, tronque à max_len si la colonne cible est plus étroite que la valeur réelle."""
    if isinstance(value, bool):
        return value
    if isinstance(value, (dict, list)):
        value = json.dumps(value, ensure_ascii=False)
    if max_len is not None and isinstance(value, str) and len(value) > max_len:
        value = value[:max_len]
    return value


def _format_date(raw):
    """Même précaution que les autres writers — jamais laisser passer une valeur imbriquée/
    malformée qui ferait planter toute la tranche."""
    if raw is None:
        return None
    if isinstance(raw, (dict, list)):
        return None
    raw = str(raw).strip()
    return raw if raw else None


_SHOP_INSERT_SQL_TEMPLATE = """
MERGE {table} WITH (HOLDLOCK) AS target
USING (SELECT ? AS [id magasin]) AS src
ON target.[id magasin] = src.[id magasin]
WHEN MATCHED THEN UPDATE SET
    [numéro magasin] = ?, [nom magasin] = ?, [nom affiché] = ?, [formation] = ?,
    [entrepôt] = ?, [réception entrepôt] = ?, [adresse 1] = ?, [adresse 2] = ?,
    [adresse 3] = ?, [code postal] = ?, [ville] = ?, [code pays] = ?, [nom pays] = ?,
    [indicatif téléphone] = ?, [téléphone 1] = ?, [téléphone 2] = ?, [fax] = ?, [email] = ?,
    [email expéditeur] = ?, [url] = ?, [raison sociale] = ?, [société] = ?, [n° TVA] = ?,
    [n° SIRET] = ?, [n° SIREN] = ?, [code APE] = ?, [capital] = ?,
    [code fournisseur préféré] = ?, [nom fournisseur préféré] = ?, [heure début journée] = ?,
    [créé le] = ?, [modifié le] = ?
WHEN NOT MATCHED THEN INSERT (
    [numéro magasin], [nom magasin], [nom affiché], [formation], [entrepôt],
    [réception entrepôt], [adresse 1], [adresse 2], [adresse 3], [code postal], [ville],
    [code pays], [nom pays], [indicatif téléphone], [téléphone 1], [téléphone 2], [fax],
    [email], [email expéditeur], [url], [raison sociale], [société], [n° TVA], [n° SIRET],
    [n° SIREN], [code APE], [capital], [code fournisseur préféré], [nom fournisseur préféré],
    [heure début journée], [créé le], [modifié le], [id magasin]
) VALUES (
    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
);
"""

_SHOP_CREATE_TABLE_SQL_TEMPLATE = """
IF OBJECT_ID(N'dbo.{table_unquoted}', N'U') IS NULL
BEGIN
    CREATE TABLE {table} (
        id                          BIGINT IDENTITY(1,1) PRIMARY KEY,
        [numéro magasin]            NVARCHAR(20)    NULL,
        [nom magasin]               NVARCHAR(255)   NULL,
        [nom affiché]               NVARCHAR(255)   NULL,
        [formation]                 BIT             NULL,
        [entrepôt]                  BIT             NULL,
        [réception entrepôt]        BIT             NULL,
        [adresse 1]                 NVARCHAR(255)   NULL,
        [adresse 2]                 NVARCHAR(255)   NULL,
        [adresse 3]                 NVARCHAR(255)   NULL,
        [code postal]               NVARCHAR(20)    NULL,
        [ville]                     NVARCHAR(100)   NULL,
        [code pays]                 NVARCHAR(10)    NULL,
        [nom pays]                  NVARCHAR(100)   NULL,
        [indicatif téléphone]       NVARCHAR(10)    NULL,
        [téléphone 1]               NVARCHAR(50)    NULL,
        [téléphone 2]               NVARCHAR(50)    NULL,
        [fax]                       NVARCHAR(50)    NULL,
        [email]                     NVARCHAR(255)   NULL,
        [email expéditeur]          NVARCHAR(255)   NULL,
        [url]                       NVARCHAR(255)   NULL,
        [raison sociale]            NVARCHAR(255)   NULL,
        [société]                   NVARCHAR(255)   NULL,
        [n° TVA]                    NVARCHAR(50)    NULL,
        [n° SIRET]                  NVARCHAR(50)    NULL,
        [n° SIREN]                  NVARCHAR(50)    NULL,
        [code APE]                  NVARCHAR(20)    NULL,
        [capital]                   DECIMAL(18,2)   NULL,
        [code fournisseur préféré]  NVARCHAR(50)    NULL,
        [nom fournisseur préféré]   NVARCHAR(255)   NULL,
        [heure début journée]       NVARCHAR(20)    NULL,
        [créé le]                   DATETIME2       NULL,
        [modifié le]                DATETIME2       NULL,
        [id magasin]                NVARCHAR(50)    NOT NULL,
        inserted_at                 DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT UQ_{table_unquoted}_dedup UNIQUE ([id magasin])
    );
END;
"""

_SHOP_EXPECTED_COLUMNS = {
    "numéro magasin": "NVARCHAR(20) NULL",
    "nom magasin": "NVARCHAR(255) NULL",
    "nom affiché": "NVARCHAR(255) NULL",
    "formation": "BIT NULL",
    "entrepôt": "BIT NULL",
    "réception entrepôt": "BIT NULL",
    "adresse 1": "NVARCHAR(255) NULL",
    "adresse 2": "NVARCHAR(255) NULL",
    "adresse 3": "NVARCHAR(255) NULL",
    "code postal": "NVARCHAR(20) NULL",
    "ville": "NVARCHAR(100) NULL",
    "code pays": "NVARCHAR(10) NULL",
    "nom pays": "NVARCHAR(100) NULL",
    "indicatif téléphone": "NVARCHAR(10) NULL",
    "téléphone 1": "NVARCHAR(50) NULL",
    "téléphone 2": "NVARCHAR(50) NULL",
    "fax": "NVARCHAR(50) NULL",
    "email": "NVARCHAR(255) NULL",
    "email expéditeur": "NVARCHAR(255) NULL",
    "url": "NVARCHAR(255) NULL",
    "raison sociale": "NVARCHAR(255) NULL",
    "société": "NVARCHAR(255) NULL",
    "n° TVA": "NVARCHAR(50) NULL",
    "n° SIRET": "NVARCHAR(50) NULL",
    "n° SIREN": "NVARCHAR(50) NULL",
    "code APE": "NVARCHAR(20) NULL",
    "capital": "DECIMAL(18,2) NULL",
    "code fournisseur préféré": "NVARCHAR(50) NULL",
    "nom fournisseur préféré": "NVARCHAR(255) NULL",
    "heure début journée": "NVARCHAR(20) NULL",
    "créé le": "DATETIME2 NULL",
    "modifié le": "DATETIME2 NULL",
    "id magasin": "NVARCHAR(50) NULL",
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


def _ensure_shop_table_exists(conn) -> None:
    global _shop_table_ensured
    if _shop_table_ensured:
        return
    table_unquoted = os.environ.get("DB_SHOP_TABLE", "shop_asten_2026").strip()
    sql = _SHOP_CREATE_TABLE_SQL_TEMPLATE.format(table=_shop_table_name(), table_unquoted=table_unquoted)
    cursor = conn.cursor()
    cursor.execute(sql)
    conn.commit()
    _add_missing_columns(conn, _shop_table_name, table_unquoted, _SHOP_EXPECTED_COLUMNS)
    _shop_table_ensured = True


def _split_valid_shop_rows(rows: list) -> tuple:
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
def insert_shop_rows(shop_reference: str, rows: list) -> int:
    """Upsert des fiches magasin (dicts bruts RPOS /api/shop/) dans une seule transaction : une
    fiche déjà en base (même [id magasin]) est mise à jour avec les valeurs actuelles de RPOS
    (adresse, téléphone, fournisseur préféré, etc.) au lieu d'être ignorée. Retourne le nombre de
    lignes traitées (insérées ou mises à jour), hors lignes sans id.

    @retry_on_deadlock : même raison que les autres writers (MERGE WITH (HOLDLOCK), plusieurs
    magasins en parallèle via ThreadPoolExecutor)."""
    valid_rows, _skipped_invalid = _split_valid_shop_rows(rows)
    if not valid_rows:
        return 0

    sql = _SHOP_INSERT_SQL_TEMPLATE.format(table=_shop_table_name())
    conn = _connection()
    try:
        _ensure_shop_table_exists(conn)
        cursor = conn.cursor()
        try:
            cursor.fast_executemany = True
        except AttributeError:
            pass

        NAME_MAX_LEN = 250
        ADDR_MAX_LEN = 250
        CITY_MAX_LEN = 100
        CODE_MAX_LEN = 50
        PHONE_MAX_LEN = 50
        PREFIX_MAX_LEN = 10
        POSTAL_MAX_LEN = 20
        SHOP_ID_MAX_LEN = 50

        params_list = []
        for row in valid_rows:
            country = row.get("country") or {}
            preferred_supplier = row.get("preferred_supplier") or {}
            shop_id = _scalar(row.get("id"), max_len=SHOP_ID_MAX_LEN)
            common = (
                _scalar(shop_reference, max_len=20),
                _scalar(row.get("name"), max_len=NAME_MAX_LEN),
                _scalar(row.get("displayed_name"), max_len=NAME_MAX_LEN),
                row.get("training"),
                row.get("is_warehouse"),
                row.get("warehouse_reception"),
                _scalar(row.get("address_1"), max_len=ADDR_MAX_LEN),
                _scalar(row.get("address_2"), max_len=ADDR_MAX_LEN),
                _scalar(row.get("address_3"), max_len=ADDR_MAX_LEN),
                _scalar(row.get("postal_code"), max_len=POSTAL_MAX_LEN),
                _scalar(row.get("city"), max_len=CITY_MAX_LEN),
                _scalar(country.get("value"), max_len=10),
                _scalar(country.get("display_name"), max_len=CITY_MAX_LEN),
                _scalar(row.get("phone_prefix"), max_len=PREFIX_MAX_LEN),
                _scalar(row.get("phone_1"), max_len=PHONE_MAX_LEN),
                _scalar(row.get("phone_2"), max_len=PHONE_MAX_LEN),
                _scalar(row.get("fax"), max_len=PHONE_MAX_LEN),
                _scalar(row.get("email"), max_len=NAME_MAX_LEN),
                _scalar(row.get("from_email"), max_len=NAME_MAX_LEN),
                _scalar(row.get("url"), max_len=NAME_MAX_LEN),
                _scalar(row.get("company_name"), max_len=NAME_MAX_LEN),
                _scalar(row.get("company"), max_len=NAME_MAX_LEN),
                _scalar(row.get("vat_number"), max_len=CODE_MAX_LEN),
                _scalar(row.get("siret_number"), max_len=CODE_MAX_LEN),
                _scalar(row.get("siren_number"), max_len=CODE_MAX_LEN),
                _scalar(row.get("ape_code"), max_len=20),
                row.get("capital"),
                _scalar(preferred_supplier.get("code"), max_len=CODE_MAX_LEN),
                _scalar(preferred_supplier.get("name"), max_len=NAME_MAX_LEN),
                _scalar(row.get("day_start_time"), max_len=20),
                _format_date(row.get("created_at")),
                _format_date(row.get("updated_at")),
            )
            params_list.append((shop_id,) + common + common + (shop_id,))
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
                        f"Insertion DB échouée sur la ligne {i} (id magasin={params[0]!r}) : {row_err}"
                    ) from batch_err

        conn.commit()
        return len(params_list)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
