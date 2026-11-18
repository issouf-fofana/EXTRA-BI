"""Écrit les lignes de vente RPOS directement en SQL Server, EN PLUS du CSV produit par
csv_writer.py — jamais à sa place. Désactivé par défaut (DB_ENABLED vide/absent), aucun impact
sur le comportement existant tant que ce n'est pas explicitement configuré dans .env.

Anti-doublon sur (receipt, ean, shop_reference) via INSERT ... WHERE NOT EXISTS, une seule
transaction par appel à insert_rows() (un appel = une tranche de synchro, cf. run.py) : soit
toutes les lignes de la tranche sont commitées, soit aucune (rollback) — un retry de la même
tranche après échec ne peut donc jamais laisser la base dans un état à moitié écrit, et comme
l'insertion est idempotente, retenter la même tranche ne crée jamais de doublon.

Aucune variable d'environnement n'est lue au niveau module (seulement à l'intérieur des
fonctions) : à la différence de sync_state.py/shop_id_cache.py (config lue une fois à l'import),
ici on reste volontairement insensible à l'ordre d'import par rapport à load_dotenv() de
l'appelant — même précaution que le bug déjà rencontré une fois avec OUTPUT_DIR dans run.py.
"""
import os

from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))

# Mémorise, pour le process en cours, que la table a déjà été vérifiée/créée — évite de refaire
# un IF OBJECT_ID(...) à chaque tranche/magasin (potentiellement des centaines de fois par
# synchro). Remis à zéro à chaque nouveau lancement de run.py (process différent).
_table_ensured = False


def _truthy(raw: str) -> bool:
    return str(raw).strip().lower() in ("1", "true", "yes", "on")


def is_configured() -> bool:
    if not _truthy(os.environ.get("DB_ENABLED", "")):
        return False
    required = ("DB_SERVER", "DB_NAME", "DB_USER", "DB_PASSWORD")
    return all(os.environ.get(name, "").strip() for name in required)


def _connection():
    """Connexion pyodbc fraîche à chaque appel — pas de handle partagé entre tranches/magasins,
    même principe que sync_state.py/shop_id_cache.py qui rouvrent leur fichier à chaque appel."""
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
    """Nom de table entre crochets (convention SQL Server) — DB_TABLE vient de .env, jamais
    d'une entrée utilisateur/API, mais on l'échappe quand même par principe avant de
    l'interpoler dans le SQL (le reste de la requête est entièrement paramétré via ?)."""
    raw = os.environ.get("DB_TABLE", "ventes_asten_2026").strip()
    return "[" + raw.replace("]", "]]") + "]"


_INSERT_SQL_TEMPLATE = """
INSERT INTO {table} (shop_reference, pos_id, receipt, ean, label_1, quantity, total_excl_tax, total_incl_tax, sale_date)
SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?
WHERE NOT EXISTS (
    SELECT 1 FROM {table}
    WHERE receipt = ? AND ean = ? AND shop_reference = ?
);
"""


def _format_sale_date(raw):
    # RPOS renvoie "2026-11-17T10:23:00" — déjà un format que SQL Server/pyodbc accepte tel quel
    # en paramètre pour une colonne DATETIME2, pas besoin de reformater davantage.
    return raw


_CREATE_TABLE_SQL_TEMPLATE = """
IF OBJECT_ID(N'dbo.{table_unquoted}', N'U') IS NULL
BEGIN
    CREATE TABLE {table} (
        id              BIGINT IDENTITY(1,1) PRIMARY KEY,
        shop_reference  NVARCHAR(20)    NOT NULL,
        pos_id          NVARCHAR(20)    NULL,
        receipt         NVARCHAR(50)    NOT NULL,
        ean             NVARCHAR(50)    NOT NULL,
        label_1         NVARCHAR(255)   NULL,
        quantity        DECIMAL(18,3)   NULL,
        total_excl_tax  DECIMAL(18,2)   NULL,
        total_incl_tax  DECIMAL(18,2)   NULL,
        sale_date       DATETIME2       NULL,
        inserted_at     DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT UQ_{table_unquoted}_dedup UNIQUE (receipt, ean, shop_reference)
    );
END;
"""


def _ensure_table_exists(conn) -> None:
    """Crée la table cible si elle n'existe pas déjà (même schéma que le DDL documenté dans le
    README) — pour que `run.py sync` fonctionne dès DB_ENABLED=true sans étape manuelle
    préalable sur le serveur SQL. Ne fait rien si la table existe déjà (IF OBJECT_ID). Vérifié
    une seule fois par lancement de run.py (cf. _table_ensured), pas à chaque tranche."""
    global _table_ensured
    if _table_ensured:
        return
    table_unquoted = os.environ.get("DB_TABLE", "ventes_asten_2026").strip()
    sql = _CREATE_TABLE_SQL_TEMPLATE.format(table=_table_name(), table_unquoted=table_unquoted)
    cursor = conn.cursor()
    cursor.execute(sql)
    conn.commit()
    _table_ensured = True


def insert_rows(shop_reference: str, pos_id: str, rows: list) -> int:
    """Insère `rows` (dicts bruts RPOS : ean, label_1, quantity, total_incl_tax,
    total_excl_tax, date, receipt) pour un magasin donné, dans une seule transaction. Ignore
    silencieusement les lignes déjà présentes (même receipt+ean+shop_reference). Lève une
    exception si l'insertion échoue (connexion, requête, ...) — l'appelant (run.py) doit traiter
    ça comme un échec de tranche ordinaire (retry via chunked_sync). Retourne le nombre de
    lignes effectivement insérées (hors doublons ignorés par le WHERE NOT EXISTS)."""
    if not rows:
        return 0

    sql = _INSERT_SQL_TEMPLATE.format(table=_table_name())
    conn = _connection()
    try:
        _ensure_table_exists(conn)
        cursor = conn.cursor()
        inserted = 0
        for row in rows:
            receipt = row.get("receipt")
            ean = row.get("ean")
            params = (
                shop_reference, pos_id, receipt, ean, row.get("label_1"),
                row.get("quantity"), row.get("total_excl_tax"), row.get("total_incl_tax"),
                _format_sale_date(row.get("date")),
                receipt, ean, shop_reference,
            )
            cursor.execute(sql, params)
            if cursor.rowcount and cursor.rowcount > 0:
                inserted += 1
        conn.commit()
        return inserted
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
