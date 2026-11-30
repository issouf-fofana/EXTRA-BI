"""Écrit les commandes fournisseur RPOS directement en SQL Server, EN PLUS du CSV produit par
supplier_order_csv_writer.py — jamais à sa place. Désactivé par défaut (DB_ENABLED vide/absent),
même configuration .env que db_writer.py/stock_db_writer.py/delivery_db_writer.py
(DB_SERVER/DB_NAME/DB_USER/DB_PASSWORD/DB_DRIVER), mais DEUX tables séparées
(DB_SUPPLIER_ORDER_TABLE="supplier_order_asten_2026" et
DB_SUPPLIER_ORDER_LINE_TABLE="supplier_order_line_asten_2026"), même principe que
delivery_asten_2026/delivery_line_asten_2026.

Upsert sur [id commande]/[id ligne] (UUID RPOS, chacun unique dans son entité) via MERGE (UPDATE
si la clé existe déjà, INSERT sinon) — une commande/ligne réextraite après un changement de
statut, de quantité livrée, etc. est bien mise à jour, pas ignorée. Une seule transaction par
appel (un appel = une tranche de synchro, cf. run_supplier_order.py).
supplier_order_line_asten_2026.[id commande] référence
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

from db_retry import retry_on_deadlock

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
# Schéma renommé en anglais le 2026-11-25 (noms exacts et ordre demandés par l'utilisateur,
# remplace le schéma intermédiaire du commit 792c916) : InstanceId/CreatedAt/Reference/
# ShopReference/OrderDate/ValidationDate/DeliveryDate/SupplierName/SupplierCode. Status/
# ValidatedBy/ExternalRef supprimées du schéma (demande explicite) ; CreatedAt est un
# RENOMMAGE de l'ancienne colonne CreatedBy (valeur created_by inchangée, confirmé avec
# l'utilisateur), pas une nouvelle colonne.

_SUPPLIER_ORDER_INSERT_SQL_TEMPLATE = """
MERGE {table} WITH (HOLDLOCK) AS target
USING (SELECT ? AS [InstanceId]) AS src
ON target.[InstanceId] = src.[InstanceId]
WHEN MATCHED THEN UPDATE SET
    [CreatedAt] = ?, [Reference] = ?, [ShopReference] = ?, [OrderDate] = ?,
    [ValidationDate] = ?, [DeliveryDate] = ?, [SupplierName] = ?, [SupplierCode] = ?
WHEN NOT MATCHED THEN INSERT (
    [InstanceId], [CreatedAt], [Reference], [ShopReference], [OrderDate], [ValidationDate],
    [DeliveryDate], [SupplierName], [SupplierCode]
) VALUES (
    ?, ?, ?, ?, ?, ?, ?, ?, ?
);
"""

_SUPPLIER_ORDER_CREATE_TABLE_SQL_TEMPLATE = """
IF OBJECT_ID(N'dbo.{table_unquoted}', N'U') IS NULL
BEGIN
    CREATE TABLE {table} (
        id                  BIGINT IDENTITY(1,1) PRIMARY KEY,
        [InstanceId]        NVARCHAR(50)    NOT NULL,
        [CreatedAt]         NVARCHAR(100)   NULL,
        [Reference]         NVARCHAR(50)    NULL,
        [ShopReference]     NVARCHAR(20)    NULL,
        [OrderDate]         DATETIME2       NULL,
        [ValidationDate]    DATETIME2       NULL,
        [DeliveryDate]      DATETIME2       NULL,
        [SupplierName]      NVARCHAR(255)   NULL,
        [SupplierCode]      NVARCHAR(50)    NULL,
        inserted_at         DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT UQ_{table_unquoted}_dedup UNIQUE ([InstanceId])
    );
END;
"""

_SUPPLIER_ORDER_EXPECTED_COLUMNS = {
    "InstanceId": "NVARCHAR(50) NULL",
    "CreatedAt": "NVARCHAR(100) NULL",
    "Reference": "NVARCHAR(50) NULL",
    "ShopReference": "NVARCHAR(20) NULL",
    "OrderDate": "DATETIME2 NULL",
    "ValidationDate": "DATETIME2 NULL",
    "DeliveryDate": "DATETIME2 NULL",
    "SupplierName": "NVARCHAR(255) NULL",
    "SupplierCode": "NVARCHAR(50) NULL",
}

# --- Table supplier_order_line_asten_2026 (lignes d'article commandées) ------------------
# Schéma renommé en anglais le 2026-11-25 (noms complets exacts et ordre demandés par
# l'utilisateur, remplace le schéma abrégé du commit 792c916) : InstanceId (clé anti-doublon,
# non listée par l'utilisateur mais indispensable, gardée en premier)/IsDelivered/
# DeliveredQuantity/QuantityToBeDelivered/Valorisation/ValorisationInclTax/EAN/
# BuyingPriceInclTax/ProductBuyingPrice/Quantity/OrderingUnit/ProductOrderingUnit/
# BuyingPriceExclTax/SellingPrice/SupplierReference/OrderReference/CreatedAt/UpdatedAt, plus
# ProductLabel (label_1, demandé en plus de la capture lors d'une session précédente).
# ExternalRef n'a jamais existé sur cette table (uniquement sur supplier_order_asten_2026).

_SUPPLIER_ORDER_LINE_INSERT_SQL_TEMPLATE = """
MERGE {table} WITH (HOLDLOCK) AS target
USING (SELECT ? AS [InstanceId]) AS src
ON target.[InstanceId] = src.[InstanceId]
WHEN MATCHED THEN UPDATE SET
    [IsDelivered] = ?, [DeliveredQuantity] = ?, [QuantityToBeDelivered] = ?, [Valorisation] = ?,
    [ValorisationInclTax] = ?, [EAN] = ?, [ProductLabel] = ?, [BuyingPriceInclTax] = ?,
    [ProductBuyingPrice] = ?, [Quantity] = ?, [OrderingUnit] = ?, [ProductOrderingUnit] = ?,
    [BuyingPriceExclTax] = ?, [SellingPrice] = ?, [SupplierReference] = ?, [OrderReference] = ?,
    [CreatedAt] = ?, [UpdatedAt] = ?
WHEN NOT MATCHED THEN INSERT (
    [InstanceId], [IsDelivered], [DeliveredQuantity], [QuantityToBeDelivered], [Valorisation],
    [ValorisationInclTax], [EAN], [ProductLabel], [BuyingPriceInclTax], [ProductBuyingPrice],
    [Quantity], [OrderingUnit], [ProductOrderingUnit], [BuyingPriceExclTax], [SellingPrice],
    [SupplierReference], [OrderReference], [CreatedAt], [UpdatedAt]
) VALUES (
    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
);
"""
# src.[InstanceId] (1) + SET ... (18) + VALUES (19, [InstanceId] en premier) = 38 placeholders
# au total, matchés par les valeurs construites dans params_list (insert_supplier_order_line_rows).

_SUPPLIER_ORDER_LINE_CREATE_TABLE_SQL_TEMPLATE = """
IF OBJECT_ID(N'dbo.{table_unquoted}', N'U') IS NULL
BEGIN
    CREATE TABLE {table} (
        id                          BIGINT IDENTITY(1,1) PRIMARY KEY,
        [InstanceId]                NVARCHAR(50)    NOT NULL,
        [IsDelivered]               BIT             NULL,
        [DeliveredQuantity]         DECIMAL(18,3)   NULL,
        [QuantityToBeDelivered]     DECIMAL(18,3)   NULL,
        [Valorisation]              DECIMAL(18,4)   NULL,
        [ValorisationInclTax]       DECIMAL(18,4)   NULL,
        [EAN]                       NVARCHAR(50)    NOT NULL,
        [ProductLabel]              NVARCHAR(255)   NULL,
        [BuyingPriceInclTax]        DECIMAL(18,4)   NULL,
        [ProductBuyingPrice]        DECIMAL(18,4)   NULL,
        [Quantity]                  DECIMAL(18,3)   NULL,
        [OrderingUnit]              NVARCHAR(50)    NULL,
        [ProductOrderingUnit]       NVARCHAR(50)    NULL,
        [BuyingPriceExclTax]        DECIMAL(18,4)   NULL,
        [SellingPrice]              DECIMAL(18,4)   NULL,
        [SupplierReference]         NVARCHAR(50)    NULL,
        [OrderReference]            NVARCHAR(50)    NULL,
        [CreatedAt]                 DATETIME2       NULL,
        [UpdatedAt]                 DATETIME2       NULL,
        inserted_at                 DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT UQ_{table_unquoted}_dedup UNIQUE ([InstanceId])
    );
END;
"""

_SUPPLIER_ORDER_LINE_EXPECTED_COLUMNS = {
    "InstanceId": "NVARCHAR(50) NULL",
    "IsDelivered": "BIT NULL",
    "DeliveredQuantity": "DECIMAL(18,3) NULL",
    "QuantityToBeDelivered": "DECIMAL(18,3) NULL",
    "Valorisation": "DECIMAL(18,4) NULL",
    "ValorisationInclTax": "DECIMAL(18,4) NULL",
    "EAN": "NVARCHAR(50) NULL",
    "ProductLabel": "NVARCHAR(255) NULL",
    "BuyingPriceInclTax": "DECIMAL(18,4) NULL",
    "ProductBuyingPrice": "DECIMAL(18,4) NULL",
    "Quantity": "DECIMAL(18,3) NULL",
    "OrderingUnit": "NVARCHAR(50) NULL",
    "ProductOrderingUnit": "NVARCHAR(50) NULL",
    "BuyingPriceExclTax": "DECIMAL(18,4) NULL",
    "SellingPrice": "DECIMAL(18,4) NULL",
    "SupplierReference": "NVARCHAR(50) NULL",
    "OrderReference": "NVARCHAR(50) NULL",
    "CreatedAt": "DATETIME2 NULL",
    "UpdatedAt": "DATETIME2 NULL",
}

_EXISTING_COLUMNS_SQL = (
    "SELECT COLUMN_NAME, NUMERIC_SCALE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = ?;"
)

# Migration automatique (même principe que delivery_db_writer._DELIVERY_LINE_LEGACY_RENAMES,
# commit 1a9d59b) : ces tables avaient déjà été créées une fois avec l'ancien schéma français
# AVANT le renommage du 2026-11-24 (confirmé en production : "numéro magasin" NOT NULL encore
# présente, provoquant un INSERT échoué puisque le nouveau code n'alimente plus cette colonne).
# {ancien nom -> nouveau nom}, exécuté une seule fois par _rename_legacy_columns avant
# _add_missing_columns, pour ne jamais perdre les données déjà en base (sp_rename, pas
# DROP+CREATE) — la contrainte NOT NULL suit la colonne renommée automatiquement. Couvre DEUX
# migrations en chaîne (une table en prod a pu s'arrêter à l'une ou l'autre étape) :
#   1. ancien schéma français (avant le 2026-11-24) -> schéma intermédiaire (commit 792c916)
#   2. schéma intermédiaire -> noms définitifs demandés le 2026-11-25
_SUPPLIER_ORDER_LEGACY_RENAMES = {
    "numéro magasin": "ShopReference",
    "n° commande": "OrderNum",
    "référence externe": "ExternalRef",
    "date": "OrderDate",
    "date validation": "ValidationDate",
    "date livraison prévue": "DeliveryDate",
    "statut": "Status",
    "créé par": "CreatedBy",
    "validé par": "ValidatedBy",
    "fournisseur": "SupplierNam",
    "code fournisseur": "SupplierCod",
    "id commande": "InstanceId",
}

# CreatedAt est un RENOMMAGE de CreatedBy (confirmé avec l'utilisateur le 2026-11-25), pas une
# nouvelle colonne — la valeur created_by existante est conservée telle quelle. Status/
# ValidatedBy/ExternalRef n'ont pas d'équivalent dans le nouveau schéma : laissées en base sans
# être renommées ni supprimées (le nouveau code ne les alimente simplement plus).
_SUPPLIER_ORDER_RENAME_TO_FINAL_NAMES = {
    "OrderNum": "Reference",
    "SupplierNam": "SupplierName",
    "SupplierCod": "SupplierCode",
    "CreatedBy": "CreatedAt",
}

_SUPPLIER_ORDER_LINE_LEGACY_RENAMES = {
    "id ligne": "InstanceId",
    "livré": "IsDelivered",
    "quantité livrée": "DeliveredQu",
    "quantité restant à livrer": "QuantityToB",
    "valorisation H.T.": "Valorisation",
    "valorisation T.T.C.": "ValorisationI",
    "libellé produit": "ProductLabe",
    "prix achat T.T.C.": "BuyingPrice",
    "prix achat produit": "ProductBuyi",
    "quantité commandée": "Quantity",
    "prix achat H.T.": "BuyingPriceI",
    "prix vente": "SellingPrice",
    "n° commande": "OrderRefere",
}

_SUPPLIER_ORDER_LINE_RENAME_TO_FINAL_NAMES = {
    "DeliveredQu": "DeliveredQuantity",
    "QuantityToB": "QuantityToBeDelivered",
    "ValorisationI": "ValorisationInclTax",
    "BuyingPrice": "BuyingPriceInclTax",
    "ProductBuyi": "ProductBuyingPrice",
    "BuyingPriceI": "BuyingPriceExclTax",
    "OrderRefere": "OrderReference",
}


def _rename_legacy_columns(conn, table_unquoted: str, existing: dict, renames: dict) -> bool:
    """Renomme in place (sp_rename, préserve les données) les colonnes de l'ancien schéma
    français vers le nouveau, seulement si l'ancienne existe ET que la nouvelle n'existe pas
    déjà (idempotent)."""
    cursor = conn.cursor()
    renamed_any = False
    for old_name, new_name in renames.items():
        if old_name == new_name:
            continue
        if old_name in existing and new_name not in existing:
            cursor.execute(f"EXEC sp_rename '{table_unquoted}.[{old_name}]', '{new_name}', 'COLUMN';")
            renamed_any = True
    if renamed_any:
        conn.commit()
    return renamed_any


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

    cursor.execute(_EXISTING_COLUMNS_SQL, (table_unquoted,))
    existing = {row[0]: row[1] for row in cursor.fetchall()}
    renamed = _rename_legacy_columns(conn, table_unquoted, existing, _SUPPLIER_ORDER_LEGACY_RENAMES)
    if renamed:
        cursor.execute(_EXISTING_COLUMNS_SQL, (table_unquoted,))
        existing = {row[0]: row[1] for row in cursor.fetchall()}
    _rename_legacy_columns(conn, table_unquoted, existing, _SUPPLIER_ORDER_RENAME_TO_FINAL_NAMES)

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

    cursor.execute(_EXISTING_COLUMNS_SQL, (table_unquoted,))
    existing = {row[0]: row[1] for row in cursor.fetchall()}
    renamed = _rename_legacy_columns(conn, table_unquoted, existing, _SUPPLIER_ORDER_LINE_LEGACY_RENAMES)
    if renamed:
        cursor.execute(_EXISTING_COLUMNS_SQL, (table_unquoted,))
        existing = {row[0]: row[1] for row in cursor.fetchall()}
    _rename_legacy_columns(conn, table_unquoted, existing, _SUPPLIER_ORDER_LINE_RENAME_TO_FINAL_NAMES)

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


@retry_on_deadlock()
def insert_supplier_order_rows(shop_reference: str, rows: list) -> int:
    """Upsert des en-têtes de commande fournisseur (dicts bruts RPOS /api/supplier_order/) pour
    un magasin donné, dans une seule transaction : une ligne déjà en base (même [InstanceId])
    est mise à jour avec les valeurs actuelles de RPOS au lieu d'être ignorée. Retourne le
    nombre de lignes traitées (insérées ou mises à jour), hors lignes sans id.

    @retry_on_deadlock : le MERGE WITH (HOLDLOCK) ci-dessous peut être choisi comme "victime"
    d'un deadlock quand plusieurs magasins écrivent en parallèle (ThreadPoolExecutor) sur cette
    même table — cf. db_retry.py pour le détail, rencontré en production le 2026-11-30."""
    valid_rows, _skipped_invalid = _split_valid_supplier_order_rows(rows)
    if not valid_rows:
        return 0

    sql = _SUPPLIER_ORDER_INSERT_SQL_TEMPLATE.format(table=_supplier_order_table_name())
    conn = _connection()
    try:
        _ensure_supplier_order_table_exists(conn)
        cursor = conn.cursor()
        try:
            cursor.fast_executemany = True
        except AttributeError:
            pass

        REF_MAX_LEN = 50
        USER_MAX_LEN = 100
        SUPPLIER_NAME_MAX_LEN = 255
        SUPPLIER_CODE_MAX_LEN = 50
        ORDER_ID_MAX_LEN = 50

        params_list = []
        for row in valid_rows:
            supplier = row.get("supplier") or {}
            order_id = _scalar(row.get("id"), max_len=ORDER_ID_MAX_LEN)
            common = (
                _scalar(row.get("created_by"), max_len=USER_MAX_LEN),
                _scalar(row.get("reference"), max_len=REF_MAX_LEN),
                shop_reference,
                _format_date(row.get("date")),
                _format_date(row.get("validation_date")),
                _format_date(row.get("delivery_date")),
                _scalar(supplier.get("name"), max_len=SUPPLIER_NAME_MAX_LEN),
                _scalar(supplier.get("code"), max_len=SUPPLIER_CODE_MAX_LEN),
            )
            # src.[InstanceId] (1) + SET ... (8) + VALUES (9, [InstanceId] en premier) = 18.
            params_list.append((order_id,) + common + (order_id,) + common)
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
                        f"Insertion DB échouée sur la ligne {i} (InstanceId={params[0]!r}, "
                        f"Reference={params[2]!r}, OrderDate={params[4]!r}) : {row_err}"
                    ) from batch_err

        conn.commit()
        return len(params_list)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


@retry_on_deadlock()
def insert_supplier_order_line_rows(shop_reference: str, rows: list) -> int:
    """Upsert des lignes d'article commandées (dicts bruts RPOS /api/supplier_order_line/) pour
    un magasin donné, dans une seule transaction : une ligne déjà en base (même [InstanceId])
    est mise à jour avec les valeurs actuelles de RPOS (IsDelivered, DeliveredQuantity, etc.) au
    lieu d'être ignorée. Retourne le nombre de lignes traitées (insérées ou mises à jour), hors
    lignes sans id/ean/order parent.

    shop_reference n'est pas une colonne de cette table (pas de magasin direct sur une ligne
    d'article commandée — seulement sur sa commande parente), gardé en paramètre uniquement pour
    cohérence d'appel avec les autres insert_rows ; pas utilisé ici.

    @retry_on_deadlock : même raison que insert_supplier_order_rows ci-dessus."""
    valid_rows, _skipped_invalid = _split_valid_supplier_order_line_rows(rows)
    if not valid_rows:
        return 0

    sql = _SUPPLIER_ORDER_LINE_INSERT_SQL_TEMPLATE.format(table=_supplier_order_line_table_name())
    conn = _connection()
    try:
        _ensure_supplier_order_line_table_exists(conn)
        cursor = conn.cursor()
        try:
            cursor.fast_executemany = True
        except AttributeError:
            pass

        REF_MAX_LEN = 50
        EAN_MAX_LEN = 50
        LABEL_MAX_LEN = 250
        UNIT_MAX_LEN = 50
        SUPPLIER_REF_MAX_LEN = 50
        LINE_ID_MAX_LEN = 50

        params_list = []
        for row in valid_rows:
            order = row.get("order") or {}
            line_id = _scalar(row.get("id"), max_len=LINE_ID_MAX_LEN)
            common = (
                row.get("is_delivered"),
                _numeric(row.get("delivered_quantity")),
                _numeric(row.get("quantity_to_be_delivered")),
                _numeric(row.get("valorisation")),
                _numeric(row.get("valorisation_incl_tax")),
                _scalar(row.get("ean"), max_len=EAN_MAX_LEN),
                _scalar(row.get("label_1"), max_len=LABEL_MAX_LEN),
                _numeric(row.get("buying_price_incl_tax")),
                _numeric(row.get("product_buying_price")),
                _numeric(row.get("quantity")),
                _scalar(row.get("ordering_unit"), max_len=UNIT_MAX_LEN),
                _scalar(row.get("product_ordering_unit"), max_len=UNIT_MAX_LEN),
                _numeric(row.get("buying_price_excl_tax")),
                _numeric(row.get("selling_price")),
                _scalar(row.get("supplier_reference"), max_len=SUPPLIER_REF_MAX_LEN),
                _scalar(order.get("reference"), max_len=REF_MAX_LEN),
                _format_date(row.get("created_at")),
                _format_date(row.get("updated_at")),
            )
            # src.[InstanceId] (1) + SET ... (18) + VALUES (19, [InstanceId] en premier) = 38.
            params_list.append((line_id,) + common + (line_id,) + common)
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
                        f"Insertion DB échouée sur la ligne {i} (InstanceId={params[0]!r}, "
                        f"EAN={params[6]!r}) : {row_err}"
                    ) from batch_err

        conn.commit()
        return len(params_list)
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
