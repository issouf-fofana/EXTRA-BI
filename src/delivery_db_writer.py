"""Écrit les réceptions de commande fournisseur RPOS directement en SQL Server, EN PLUS du CSV
produit par delivery_csv_writer.py — jamais à sa place. Désactivé par défaut (DB_ENABLED
vide/absent), même configuration .env que db_writer.py/stock_db_writer.py
(DB_SERVER/DB_NAME/DB_USER/DB_PASSWORD/DB_DRIVER), mais DEUX tables séparées
(DB_DELIVERY_TABLE="delivery_asten_2026" et DB_DELIVERY_LINE_TABLE="delivery_line_asten_2026",
décision explicite de l'utilisateur le 2026-11-23 : miroir des deux entités RPOS, reliées comme
en SQL classique).

Anti-doublon sur [id réception]/[id ligne] (UUID RPOS, chacun unique dans son entité) via
INSERT ... WHERE NOT EXISTS, une seule transaction par appel (un appel = une tranche de synchro,
cf. run_delivery.py). delivery_line_asten_2026.[id réception] référence
delivery_asten_2026.[id réception] — jointure applicative, pas une vraie FK SQL (les deux tables
peuvent recevoir leurs lignes dans un ordre quelconque selon la pagination RPOS, une FK stricte
romprait l'insertion si une ligne arrive avant son en-tête).

Aucune variable d'environnement n'est lue au niveau module (seulement à l'intérieur des
fonctions), même précaution que db_writer.py/stock_db_writer.py.
"""
import json
import os
from decimal import Decimal, InvalidOperation

from dotenv import load_dotenv

from delivery_csv_writer import _bl_number_from_delivery_name

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))

_delivery_table_ensured = False
_delivery_line_table_ensured = False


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


def _delivery_table_name() -> str:
    raw = os.environ.get("DB_DELIVERY_TABLE", "delivery_asten_2026").strip()
    return "[" + raw.replace("]", "]]") + "]"


def _delivery_line_table_name() -> str:
    raw = os.environ.get("DB_DELIVERY_LINE_TABLE", "delivery_line_asten_2026").strip()
    return "[" + raw.replace("]", "]]") + "]"


def _format_date(raw):
    """Même précaution que db_writer._format_sale_date/stock_db_writer._format_date — jamais
    laisser passer une valeur imbriquée/malformée qui ferait planter toute la tranche."""
    if raw is None:
        return None
    if isinstance(raw, (dict, list)):
        return None
    raw = str(raw).strip()
    return raw if raw else None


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


# --- Table delivery_asten_2026 (en-têtes de réception) -----------------------------------

_DELIVERY_INSERT_SQL_TEMPLATE = """
INSERT INTO {table} (
    [numéro magasin], [nom magasin], [n° bon livraison], [nom réception], [date],
    [date validation], [validé], [créé par], [validé par], [statut commande],
    [quantité totale], [montant total H.T.], [fournisseur], [code fournisseur],
    [n° commande], [nom commande], [date commande], [id réception]
)
SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
WHERE NOT EXISTS (
    SELECT 1 FROM {table}
    WHERE [id réception] = ?
);
"""

_DELIVERY_COUNT_SQL_TEMPLATE = "SELECT COUNT(*) FROM {table} WHERE [numéro magasin] = ?;"

_DELIVERY_CREATE_TABLE_SQL_TEMPLATE = """
IF OBJECT_ID(N'dbo.{table_unquoted}', N'U') IS NULL
BEGIN
    CREATE TABLE {table} (
        id                      BIGINT IDENTITY(1,1) PRIMARY KEY,
        [numéro magasin]        NVARCHAR(20)    NOT NULL,
        [nom magasin]           NVARCHAR(255)   NULL,
        [n° bon livraison]      NVARCHAR(50)    NULL,
        [nom réception]         NVARCHAR(255)   NULL,
        [date]                  DATETIME2       NULL,
        [date validation]       DATETIME2       NULL,
        [validé]                BIT             NULL,
        [créé par]              NVARCHAR(100)   NULL,
        [validé par]            NVARCHAR(100)   NULL,
        [statut commande]       NVARCHAR(100)   NULL,
        [quantité totale]       DECIMAL(18,3)   NULL,
        [montant total H.T.]    DECIMAL(18,4)   NULL,
        [fournisseur]           NVARCHAR(255)   NULL,
        [code fournisseur]      NVARCHAR(50)    NULL,
        [n° commande]           NVARCHAR(50)    NULL,
        [nom commande]          NVARCHAR(255)   NULL,
        [date commande]         DATETIME2       NULL,
        [id réception]          NVARCHAR(50)    NOT NULL,
        inserted_at             DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT UQ_{table_unquoted}_dedup UNIQUE ([id réception])
    );
END;
"""

_DELIVERY_EXPECTED_COLUMNS = {
    "numéro magasin": "NVARCHAR(20) NULL",
    "nom magasin": "NVARCHAR(255) NULL",
    "n° bon livraison": "NVARCHAR(50) NULL",
    "nom réception": "NVARCHAR(255) NULL",
    "date": "DATETIME2 NULL",
    "date validation": "DATETIME2 NULL",
    "validé": "BIT NULL",
    "créé par": "NVARCHAR(100) NULL",
    "validé par": "NVARCHAR(100) NULL",
    "statut commande": "NVARCHAR(100) NULL",
    "quantité totale": "DECIMAL(18,3) NULL",
    "montant total H.T.": "DECIMAL(18,4) NULL",
    "fournisseur": "NVARCHAR(255) NULL",
    "code fournisseur": "NVARCHAR(50) NULL",
    "n° commande": "NVARCHAR(50) NULL",
    "nom commande": "NVARCHAR(255) NULL",
    "date commande": "DATETIME2 NULL",
    "id réception": "NVARCHAR(50) NULL",
}

# --- Table delivery_line_asten_2026 (lignes d'article reçues) ----------------------------

_DELIVERY_LINE_INSERT_SQL_TEMPLATE = """
INSERT INTO {table} (
    [id réception], [n° bon livraison], [EAN], [libellé produit], [département produit],
    [quantité commandée], [quantité livrée], [quantité retournée], [prix vente],
    [prix achat T.T.C.], [prix achat produit], [prix achat H.T.],
    [valorisation H.T.], [valorisation T.T.C.], [id ligne]
)
SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
WHERE NOT EXISTS (
    SELECT 1 FROM {table}
    WHERE [id ligne] = ?
);
"""


_DELIVERY_LINE_CREATE_TABLE_SQL_TEMPLATE = """
IF OBJECT_ID(N'dbo.{table_unquoted}', N'U') IS NULL
BEGIN
    CREATE TABLE {table} (
        id                      BIGINT IDENTITY(1,1) PRIMARY KEY,
        [id réception]          NVARCHAR(50)    NOT NULL,
        [n° bon livraison]      NVARCHAR(50)    NULL,
        [EAN]                   NVARCHAR(50)    NOT NULL,
        [libellé produit]       NVARCHAR(255)   NULL,
        [département produit]  NVARCHAR(255)   NULL,
        [quantité commandée]    DECIMAL(18,3)   NULL,
        [quantité livrée]       DECIMAL(18,3)   NULL,
        [quantité retournée]    DECIMAL(18,3)   NULL,
        [prix vente]            DECIMAL(18,4)   NULL,
        [prix achat T.T.C.]     DECIMAL(18,4)   NULL,
        [prix achat produit]    DECIMAL(18,4)   NULL,
        [prix achat H.T.]       DECIMAL(18,4)   NULL,
        [valorisation H.T.]     DECIMAL(18,4)   NULL,
        [valorisation T.T.C.]   DECIMAL(18,4)   NULL,
        [id ligne]              NVARCHAR(50)    NOT NULL,
        inserted_at             DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT UQ_{table_unquoted}_dedup UNIQUE ([id ligne])
    );
END;
"""

_DELIVERY_LINE_EXPECTED_COLUMNS = {
    "id réception": "NVARCHAR(50) NULL",
    "n° bon livraison": "NVARCHAR(50) NULL",
    "EAN": "NVARCHAR(50) NULL",
    "libellé produit": "NVARCHAR(255) NULL",
    "département produit": "NVARCHAR(255) NULL",
    "quantité commandée": "DECIMAL(18,3) NULL",
    "quantité livrée": "DECIMAL(18,3) NULL",
    "quantité retournée": "DECIMAL(18,3) NULL",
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

# Colonnes monétaires élargies de DECIMAL(18,2) à DECIMAL(18,4) le 2026-11-23 (valeurs RPOS
# arrondies silencieusement par SQL Server sur les tables déjà créées en 2 décimales) — ces
# noms déclenchent un ALTER COLUMN même quand la colonne existe déjà, si son NUMERIC_SCALE
# actuel est inférieur à 4.
_DECIMAL4_COLUMNS = {
    "montant total H.T.", "prix vente", "prix achat T.T.C.", "prix achat produit",
    "prix achat H.T.", "valorisation H.T.", "valorisation T.T.C.",
}


def _add_missing_columns(conn, table_name_fn, table_unquoted: str, expected_columns: dict) -> None:
    cursor = conn.cursor()
    cursor.execute(_EXISTING_COLUMNS_SQL, (table_unquoted,))
    existing = {row[0]: row[1] for row in cursor.fetchall()}
    table = table_name_fn()

    missing = {name: decl for name, decl in expected_columns.items() if name not in existing}
    for name, decl in missing.items():
        cursor.execute(f"ALTER TABLE {table} ADD [{name}] {decl};")

    to_widen = {
        name: expected_columns[name]
        for name in _DECIMAL4_COLUMNS
        if name in existing and existing[name] is not None and existing[name] < 4
    }
    for name, decl in to_widen.items():
        cursor.execute(f"ALTER TABLE {table} ALTER COLUMN [{name}] {decl};")

    if missing or to_widen:
        conn.commit()


def _ensure_delivery_table_exists(conn) -> None:
    global _delivery_table_ensured
    if _delivery_table_ensured:
        return
    table_unquoted = os.environ.get("DB_DELIVERY_TABLE", "delivery_asten_2026").strip()
    sql = _DELIVERY_CREATE_TABLE_SQL_TEMPLATE.format(table=_delivery_table_name(), table_unquoted=table_unquoted)
    cursor = conn.cursor()
    cursor.execute(sql)
    conn.commit()
    _add_missing_columns(conn, _delivery_table_name, table_unquoted, _DELIVERY_EXPECTED_COLUMNS)
    _delivery_table_ensured = True


def _ensure_delivery_line_table_exists(conn) -> None:
    global _delivery_line_table_ensured
    if _delivery_line_table_ensured:
        return
    table_unquoted = os.environ.get("DB_DELIVERY_LINE_TABLE", "delivery_line_asten_2026").strip()
    sql = _DELIVERY_LINE_CREATE_TABLE_SQL_TEMPLATE.format(table=_delivery_line_table_name(), table_unquoted=table_unquoted)
    cursor = conn.cursor()
    cursor.execute(sql)
    conn.commit()
    _add_missing_columns(conn, _delivery_line_table_name, table_unquoted, _DELIVERY_LINE_EXPECTED_COLUMNS)
    _delivery_line_table_ensured = True


def _split_valid_delivery_rows(rows: list) -> tuple:
    valid, skipped = [], 0
    for row in rows:
        if row.get("id"):
            valid.append(row)
        else:
            skipped += 1
    return valid, skipped


def _split_valid_delivery_line_rows(rows: list) -> tuple:
    """Une ligne sans id (clé anti-doublon), sans ean, ou sans son delivery parent (jointure
    vers delivery_asten_2026) n'a pas d'identité fiable en base — exclue de l'insertion DB,
    reste dans le CSV comme avant."""
    valid, skipped = [], 0
    for row in rows:
        delivery = row.get("delivery") or {}
        if row.get("id") and row.get("ean") and delivery.get("id"):
            valid.append(row)
        else:
            skipped += 1
    return valid, skipped


def insert_delivery_rows(shop_reference: str, rows: list) -> int:
    """Insère les en-têtes de réception (dicts bruts RPOS /api/delivery/) pour un magasin
    donné, dans une seule transaction. Retourne le nombre de lignes effectivement insérées (hors
    doublons et hors lignes sans id)."""
    valid_rows, _skipped_invalid = _split_valid_delivery_rows(rows)
    if not valid_rows:
        return 0

    sql = _DELIVERY_INSERT_SQL_TEMPLATE.format(table=_delivery_table_name())
    count_sql = _DELIVERY_COUNT_SQL_TEMPLATE.format(table=_delivery_table_name())
    conn = _connection()
    try:
        _ensure_delivery_table_exists(conn)
        cursor = conn.cursor()
        try:
            cursor.fast_executemany = True
        except AttributeError:
            pass

        cursor.execute(count_sql, (shop_reference,))
        count_before = cursor.fetchone()[0]

        NAME_MAX_LEN = 250
        BL_MAX_LEN = 50
        USER_MAX_LEN = 100
        STATUS_MAX_LEN = 100
        SUPPLIER_CODE_MAX_LEN = 50
        ORDER_REF_MAX_LEN = 50
        DELIVERY_ID_MAX_LEN = 50

        params_list = []
        for row in valid_rows:
            shop = row.get("shop") or {}
            supplier = row.get("supplier") or {}
            order = row.get("order") or {}
            order_status = row.get("order_status")
            # order_status est normalement {value, display_name}, mais RPOS le renvoie parfois
            # comme une simple chaîne directement (confirmé en production le 2026-11-23, cause
            # de "'str' object has no attribute 'get'" sur tous les magasins) — cf. même
            # traitement dans delivery_csv_writer.py (_order_status_label).
            order_status_label = order_status.get("display_name") if isinstance(order_status, dict) else order_status
            delivery_id = _scalar(row.get("id"), max_len=DELIVERY_ID_MAX_LEN)
            params_list.append((
                shop_reference,
                _scalar(shop.get("name"), max_len=NAME_MAX_LEN),
                _scalar(row.get("delivery_number"), max_len=BL_MAX_LEN),
                _scalar(row.get("name"), max_len=NAME_MAX_LEN),
                _format_date(row.get("date")),
                _format_date(row.get("validation_date")),
                row.get("validated"),
                _scalar(row.get("created_by"), max_len=USER_MAX_LEN),
                _scalar(row.get("validated_by"), max_len=USER_MAX_LEN),
                _scalar(order_status_label, max_len=STATUS_MAX_LEN),
                _numeric(row.get("total_quantity")),
                _numeric(row.get("total_buying_price_excl_tax_perf")),
                _scalar(supplier.get("name"), max_len=NAME_MAX_LEN),
                _scalar(supplier.get("code"), max_len=SUPPLIER_CODE_MAX_LEN),
                _scalar(order.get("reference"), max_len=ORDER_REF_MAX_LEN),
                _scalar(order.get("name"), max_len=NAME_MAX_LEN),
                _format_date(order.get("date")),
                delivery_id,
                delivery_id,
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
                        f"Insertion DB échouée sur la ligne {i} (id réception={params[17]!r}, "
                        f"n° BL={params[2]!r}, date={params[4]!r}) : {row_err}"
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


def insert_delivery_line_rows(shop_reference: str, rows: list) -> int:
    """Insère les lignes d'article reçues (dicts bruts RPOS /api/delivery_line/) pour un
    magasin donné, dans une seule transaction. Retourne le nombre de lignes effectivement
    insérées (hors doublons et hors lignes sans id/ean/delivery parent).

    shop_reference n'est pas une colonne de cette table (pas de magasin direct sur une ligne
    d'article — seulement sur sa réception parente), gardé en paramètre uniquement pour
    cohérence d'appel avec insert_delivery_rows/insert_rows des autres flux ; pas utilisé ici."""
    valid_rows, _skipped_invalid = _split_valid_delivery_line_rows(rows)
    if not valid_rows:
        return 0

    sql = _DELIVERY_LINE_INSERT_SQL_TEMPLATE.format(table=_delivery_line_table_name())
    table = _delivery_line_table_name()
    conn = _connection()
    try:
        _ensure_delivery_line_table_exists(conn)
        cursor = conn.cursor()
        try:
            cursor.fast_executemany = True
        except AttributeError:
            pass

        DELIVERY_ID_MAX_LEN = 50
        EAN_MAX_LEN = 50
        LABEL_MAX_LEN = 250
        DEPT_MAX_LEN = 250
        LINE_ID_MAX_LEN = 50

        line_ids = [_scalar(row.get("id"), max_len=LINE_ID_MAX_LEN) for row in valid_rows]
        placeholders = ", ".join("?" for _ in line_ids)
        count_sql = f"SELECT COUNT(*) FROM {table} WHERE [id ligne] IN ({placeholders});"
        cursor.execute(count_sql, line_ids)
        count_before = cursor.fetchone()[0]

        BL_MAX_LEN = 50

        params_list = []
        for row in valid_rows:
            product = row.get("product") or {}
            delivery = row.get("delivery") or {}
            line_id = _scalar(row.get("id"), max_len=LINE_ID_MAX_LEN)
            params_list.append((
                _scalar(delivery.get("id"), max_len=DELIVERY_ID_MAX_LEN),
                _scalar(_bl_number_from_delivery_name(delivery.get("name")), max_len=BL_MAX_LEN),
                _scalar(row.get("ean"), max_len=EAN_MAX_LEN),
                _scalar(row.get("label_1"), max_len=LABEL_MAX_LEN),
                _scalar(product.get("department"), max_len=DEPT_MAX_LEN),
                _numeric(row.get("ordered_quantity")),
                _numeric(row.get("quantity")),
                _numeric(row.get("returned_quantity")),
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
                        f"EAN={params[2]!r}, id réception={params[0]!r}) : {row_err}"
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
