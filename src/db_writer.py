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
import json
import os
from decimal import Decimal, InvalidOperation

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


def check_connection() -> None:
    """Valide la configuration DB en ouvrant puis fermant une connexion réelle — à appeler une
    fois au démarrage de run.py (pas à chaque tranche) pour échouer vite et clairement (driver
    ODBC manquant, mauvais mot de passe, serveur injoignable, DB_DRIVER mal orthographié) plutôt
    que de découvrir le problème au milieu de la première synchro, après avoir déjà interrogé
    RPOS et écrit un CSV pour rien. Lève l'exception telle quelle (message pyodbc déjà clair)."""
    conn = _connection()
    conn.close()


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


# executemany plutôt qu'un execute() par ligne : un aller-retour réseau par ligne rendrait la
# synchro d'un magasin à plusieurs milliers de lignes/jour nettement plus lente que l'écriture
# CSV équivalente (observé en conditions réelles : magasins à 800-1200+ lignes/tranche). pyodbc
# regroupe executemany en un seul batch côté driver quand fast_executemany est activé.
_INSERT_SQL_TEMPLATE = """
INSERT INTO {table} (
    [numéro magasin], [caisse], [n° ticket], [série ticket], [id ticket],
    [code département], [nom département], [caissier], [code caissier], [vendeur], [code vendeur],
    [EAN], [EAN D.L.V. / variante / N° de lot], [EAN saisi], [prix d'origine], [prix forcé], [quantité vendue],
    [CA T.T.C.], [CA H.T.], [total T.V.A.], [taux T.V.A.], [remises], [Libellé produit],
    [carte de fidélité], [motif], [date]
)
SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
WHERE NOT EXISTS (
    SELECT 1 FROM {table}
    WHERE [n° ticket] = ? AND [série ticket] = ? AND [EAN] = ? AND [numéro magasin] = ?
);
"""

_COUNT_SQL_TEMPLATE = "SELECT COUNT(*) FROM {table} WHERE [numéro magasin] = ?;"


def _format_sale_date(raw):
    """RPOS renvoie en principe "2026-11-17T10:23:00", un format que SQL Server/pyodbc accepte
    tel quel en paramètre pour une colonne DATETIME2. Mais une valeur vide, imbriquée (dict) ou
    autrement malformée ferait échouer l'insertion (SQL 22018, "valeur de caractère non valide
    pour la spécification de la casse" — observé en conditions réelles le 2026-11-19, magasin
    110, cause exacte non confirmée). Comme pour _numeric(), on renvoie None (NULL en base,
    colonne nullable) plutôt que de laisser passer une valeur qui ferait planter toute la
    tranche. Le CSV garde toujours la valeur brute d'origine, telle que RPOS l'a renvoyée."""
    if raw is None:
        return None
    if isinstance(raw, (dict, list)):
        return None
    raw = str(raw).strip()
    return raw if raw else None


def _split_receipt(raw):
    """RPOS renvoie "receipt" comme un objet imbriqué {"nb": 25628, "series": 1,
    "id": "5f297169-..."} (confirmé en conditions réelles le 2026-11-19, magasin 417) — jamais
    un numéro de ticket simple. "nb" + "series" sont les champs lisibles/métier (numéro de
    ticket affiché en caisse, cf. export de référence fourni par l'utilisateur : "n° ticket" +
    "série ticket"), "id" est l'UUID interne RPOS, gardé séparément pour traçabilité.

    Retourne (ticket_number, ticket_series, ticket_id) — tous des chaînes ou None. Si "receipt"
    n'est pas un dict (donnée RPOS inattendue, format différent), ticket_number récupère la
    valeur telle quelle et les deux autres restent None, pour ne jamais perdre l'information
    plutôt que de planter."""
    if raw is None:
        return None, None, None
    if isinstance(raw, dict):
        nb = raw.get("nb")
        series = raw.get("series")
        rpos_id = raw.get("id")
        ticket_number = str(nb) if nb is not None else None
        ticket_series = str(series) if series is not None else None
        ticket_id = str(rpos_id) if rpos_id is not None else None
        return ticket_number, ticket_series, ticket_id
    text = str(raw).strip()
    return (text if text else None), None, None


def _split_department(raw):
    """department vient de /api/product_line/ sous forme {"code": ..., "name": ..., ...}
    (confirmé en conditions réelles le 2026-11-19, magasin 417). Retourne (code, name)."""
    if isinstance(raw, dict):
        code = raw.get("code")
        name = raw.get("name")
        return (str(code) if code is not None else None), (str(name) if name is not None else None)
    return None, None


def _receipt_extra_fields(receipt_info: dict):
    """caisse/caissier/carte de fidélité viennent de /api/receipt/ (absents de
    /api/product_line/, confirmé le 2026-11-19 — cf. rpos_client.fetch_receipt_info), appelé une
    fois par ticket côté run.py et transmis ici via receipt_info_by_id. RPOS n'expose qu'un seul
    champ "cashier", pas de "seller" distinct peuplé : vendeur duplique le caissier (décision
    utilisateur 2026-11-19), faute d'une autre source RPOS.

    Retourne (till_code, cashier_name, cashier_code, seller_name, seller_code, loyalty_card)."""
    receipt_info = receipt_info or {}
    pos = receipt_info.get("pos") or {}
    cashier = receipt_info.get("cashier") or {}
    till_code = pos.get("code")
    cashier_name = cashier.get("name")
    cashier_code = cashier.get("code")
    loyalty_card = receipt_info.get("loyalty_card_number")
    return till_code, cashier_name, cashier_code, cashier_name, cashier_code, loyalty_card


def _scalar(value, max_len=None):
    """Convertit une valeur RPOS en quelque chose que pyodbc sait envoyer comme paramètre SQL.
    RPOS imbrique parfois un champ attendu "simple" dans un objet (vu dans d'autres endpoints de
    l'API, ex: supplier -> {"name": ...}) — pyodbc lève "Unknown object type dict during
    describe" sur un dict/list brut (rencontré en conditions réelles le 2026-11-19, magasin 110).
    Un dict/list est sérialisé en JSON compact plutôt que de faire planter toute la tranche.

    max_len, si fourni, tronque le résultat à cette longueur — la colonne cible est NVARCHAR(N)
    et une valeur plus longue fait échouer toute la tranche (SQL "String data, right truncation",
    rencontré en conditions réelles le 2026-11-19 juste après l'ajout de la sérialisation JSON
    ci-dessus, qui peut produire une chaîne plus longue que le champ brut d'origine). Tronquer
    plutôt que planter : on préfère une valeur partielle à un magasin bloqué en boucle de retry ;
    le CSV (sans cette limite) garde toujours la valeur complète."""
    if isinstance(value, (dict, list)):
        value = json.dumps(value, ensure_ascii=False)
    if max_len is not None and isinstance(value, str) and len(value) > max_len:
        value = value[:max_len]
    return value


def _numeric(value):
    """Convertit une valeur RPOS en Decimal pour une colonne DECIMAL, ou None si impossible.
    Rencontré en conditions réelles le 2026-11-19 (magasin 110, PROBIDEVETL02) : "Valeur de
    caractère non valide pour la spécification de la casse" (SQL 22018) — une valeur passée telle
    quelle (chaîne vide, virgule décimale au lieu d'un point, ou autre format RPOS inattendu)
    pour quantity/total_excl_tax/total_incl_tax ne convertit pas proprement vers DECIMAL côté
    SQL Server. None (-> NULL en base, la colonne est NULL-able) plutôt que de laisser passer une
    valeur qui fait planter toute la tranche — le CSV garde toujours la valeur brute d'origine."""
    if value is None:
        return None
    if isinstance(value, Decimal):
        return value
    if isinstance(value, (int, float)):
        return Decimal(str(value))
    if isinstance(value, str):
        raw = value.strip().replace(",", ".")  # RPOS peut renvoyer une virgule décimale (fr)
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
        id                                        BIGINT IDENTITY(1,1) PRIMARY KEY,
        [numéro magasin]                          NVARCHAR(20)    NOT NULL,
        [caisse]                                   NVARCHAR(20)    NULL,
        [n° ticket]                                NVARCHAR(20)    NULL,
        [série ticket]                             NVARCHAR(10)    NULL,
        [id ticket]                                NVARCHAR(50)    NULL,
        [code département]                        NVARCHAR(50)    NULL,
        [nom département]                         NVARCHAR(255)   NULL,
        [caissier]                                 NVARCHAR(255)   NULL,
        [code caissier]                            NVARCHAR(50)    NULL,
        [vendeur]                                  NVARCHAR(255)   NULL,
        [code vendeur]                             NVARCHAR(50)    NULL,
        [EAN]                                      NVARCHAR(50)    NOT NULL,
        [EAN D.L.V. / variante / N° de lot]        NVARCHAR(100)   NULL,
        [EAN saisi]                                NVARCHAR(50)    NULL,
        [prix d'origine]                           DECIMAL(18,2)   NULL,
        [prix forcé]                               DECIMAL(18,2)   NULL,
        [quantité vendue]                          DECIMAL(18,3)   NULL,
        [CA T.T.C.]                                DECIMAL(18,2)   NULL,
        [CA H.T.]                                  DECIMAL(18,2)   NULL,
        [total T.V.A.]                             DECIMAL(18,2)   NULL,
        [taux T.V.A.]                              DECIMAL(9,2)    NULL,
        [remises]                                  DECIMAL(18,2)   NULL,
        [Libellé produit]                          NVARCHAR(255)   NULL,
        [carte de fidélité]                        NVARCHAR(50)    NULL,
        [motif]                                    NVARCHAR(255)   NULL,
        [date]                                     DATETIME2       NULL,
        inserted_at                                DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT UQ_{table_unquoted}_dedup UNIQUE ([n° ticket], [série ticket], [EAN], [numéro magasin])
    );
END;
"""

# Colonnes attendues par insert_rows()/les requêtes de ce module, avec le type à utiliser pour
# un ALTER TABLE ADD si la table existait déjà (créée par un autre moyen, avec un schéma
# incomplet — cas réel rencontré le 2026-11-19 : table ventes_asten_2026 préexistante sans
# [numéro magasin]). Toujours NULL ici, même pour les colonnes NOT NULL du CREATE TABLE neuf :
# SQL Server refuse d'ajouter une colonne NOT NULL sans DEFAULT sur une table qui a déjà des
# lignes, et on ne veut jamais faire échouer un ajout de colonne à cause de ça — mieux vaut une
# colonne NULL ajoutée avec succès qu'un ALTER TABLE qui plante.
_EXPECTED_COLUMNS = {
    "numéro magasin": "NVARCHAR(20) NULL",
    "caisse": "NVARCHAR(20) NULL",
    "n° ticket": "NVARCHAR(20) NULL",
    "série ticket": "NVARCHAR(10) NULL",
    "id ticket": "NVARCHAR(50) NULL",
    "code département": "NVARCHAR(50) NULL",
    "nom département": "NVARCHAR(255) NULL",
    "caissier": "NVARCHAR(255) NULL",
    "code caissier": "NVARCHAR(50) NULL",
    "vendeur": "NVARCHAR(255) NULL",
    "code vendeur": "NVARCHAR(50) NULL",
    "EAN": "NVARCHAR(50) NULL",
    "EAN D.L.V. / variante / N° de lot": "NVARCHAR(100) NULL",
    "EAN saisi": "NVARCHAR(50) NULL",
    "prix d'origine": "DECIMAL(18,2) NULL",
    "prix forcé": "DECIMAL(18,2) NULL",
    "quantité vendue": "DECIMAL(18,3) NULL",
    "CA T.T.C.": "DECIMAL(18,2) NULL",
    "CA H.T.": "DECIMAL(18,2) NULL",
    "total T.V.A.": "DECIMAL(18,2) NULL",
    "taux T.V.A.": "DECIMAL(9,2) NULL",
    "remises": "DECIMAL(18,2) NULL",
    "Libellé produit": "NVARCHAR(255) NULL",
    "carte de fidélité": "NVARCHAR(50) NULL",
    "motif": "NVARCHAR(255) NULL",
    "date": "DATETIME2 NULL",
}

_EXISTING_COLUMNS_SQL = "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME = ?;"


def _add_missing_columns(conn, table_unquoted: str) -> None:
    """Table déjà existante (créée par un autre moyen) : ajoute les colonnes manquantes au lieu
    de supposer que le schéma est déjà complet — sans jamais toucher aux colonnes/lignes déjà
    présentes. N'ajoute PAS la contrainte UNIQUE anti-doublon sur une table préexistante (elle
    pourrait déjà contenir des doublons selon (receipt, ean, shop_reference), ce qui ferait
    échouer l'ajout de la contrainte) — l'anti-doublon reste assuré par le WHERE NOT EXISTS côté
    application dans ce cas, moins robuste que la contrainte serveur mais ne bloque jamais le
    démarrage."""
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
    """Crée la table cible si elle n'existe pas déjà (même schéma que le DDL documenté dans le
    README) — pour que `run.py sync` fonctionne dès DB_ENABLED=true sans étape manuelle
    préalable sur le serveur SQL. Si la table existe déjà (créée par un autre moyen, avec un
    schéma potentiellement incomplet), ajoute les colonnes manquantes plutôt que de la recréer —
    ne supprime et ne modifie jamais de données existantes. Vérifié une seule fois par lancement
    de run.py (cf. _table_ensured), pas à chaque tranche."""
    global _table_ensured
    if _table_ensured:
        return
    table_unquoted = os.environ.get("DB_TABLE", "ventes_asten_2026").strip()
    sql = _CREATE_TABLE_SQL_TEMPLATE.format(table=_table_name(), table_unquoted=table_unquoted)
    cursor = conn.cursor()
    cursor.execute(sql)
    conn.commit()
    _add_missing_columns(conn, table_unquoted)
    _table_ensured = True


def _split_valid_rows(rows: list) -> tuple:
    """Sépare les lignes insérables (receipt ET ean non vides — les deux colonnes sont NOT NULL
    et forment une partie de la clé anti-doublon, une ligne sans l'un des deux n'a pas d'identité
    fiable pour éviter les doublons) des lignes à ignorer côté DB (remises, frais, lignes RPOS
    sans article associé, ...). Ces lignes restent dans le CSV comme avant — seule l'insertion
    DB les exclut, pour ne jamais faire échouer toute une tranche à cause d'une poignée de
    lignes RPOS "sans ticket"."""
    valid, skipped = [], 0
    for row in rows:
        receipt = row.get("receipt")
        ean = row.get("ean")
        if receipt and str(receipt).strip() and ean and str(ean).strip():
            valid.append(row)
        else:
            skipped += 1
    return valid, skipped


def insert_rows(shop_reference: str, rows: list, receipt_info_by_id: dict = None) -> int:
    """Insère `rows` (dicts bruts RPOS : ean, label_1, quantity, total_incl_tax, total_excl_tax,
    date, receipt, department, ...) pour un magasin donné, dans une seule transaction.

    receipt_info_by_id : dict optionnel {ticket_id: receipt_info} (cf.
    rpos_client.fetch_receipt_info, appelé une fois par ticket côté run.py) pour caisse/caissier/
    vendeur/carte de fidélité — absents de /api/product_line/. Ticket manquant du dict -> ces
    colonnes restent NULL plutôt que de faire échouer l'insertion.

    Les lignes sans receipt ou sans ean sont silencieusement exclues de l'insertion DB (cf.
    _split_valid_rows) — elles restent dans le CSV, qui n'a pas cette contrainte. Ignore aussi
    les lignes déjà présentes (même ticket_number+ticket_series+ean+shop_reference). Lève une
    exception si l'insertion échoue pour une autre raison (connexion, requête, ...) — l'appelant
    (run.py) doit traiter ça comme un échec de tranche ordinaire (retry via chunked_sync).
    Retourne le nombre de lignes effectivement insérées (hors doublons et hors lignes exclues)."""
    receipt_info_by_id = receipt_info_by_id or {}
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
            pass  # driver/version sans fast_executemany : fonctionne quand même, juste plus lent

        # Compte avant/après plutôt que cursor.rowcount : rowcount n'est pas fiable pour un
        # INSERT...SELECT...WHERE conditionnel sur tous les drivers ODBC (certains renvoient -1
        # systématiquement), ce qui ferait silencieusement sous-compter les lignes insérées.
        cursor.execute(count_sql, (shop_reference,))
        count_before = cursor.fetchone()[0]

        # Longueurs max volontairement un peu EN DESSOUS du schéma documenté — la table réelle
        # sur un serveur donné peut différer de ce schéma (déjà observé deux fois le 2026-11-19 :
        # colonne manquante, puis colonne plus étroite que prévu, "buffer 100" alors que le
        # schéma documente 50) ; mieux vaut une marge de sécurité que recalibrer à chaque
        # nouvelle surprise de schéma.
        TICKET_NUMBER_MAX_LEN = 20
        TICKET_SERIES_MAX_LEN = 10
        TICKET_ID_MAX_LEN = 50
        TILL_CODE_MAX_LEN = 20
        DEPT_CODE_MAX_LEN = 50
        DEPT_NAME_MAX_LEN = 250
        NAME_MAX_LEN = 250
        CODE_MAX_LEN = 50
        EAN_MAX_LEN = 50
        SERIAL_MAX_LEN = 100
        LABEL_MAX_LEN = 250
        MOTIVE_MAX_LEN = 250

        params_list = []
        for row in valid_rows:
            # receipt est éclaté en 3 colonnes exploitables (ticket_number/ticket_series/
            # ticket_id) plutôt que sérialisé tel quel en JSON — cf. _split_receipt(). La clé
            # anti-doublon (ticket_number, ticket_series, ean, shop_reference) doit être
            # identique entre l'INSERT et le WHERE NOT EXISTS, troncature incluse.
            ticket_number_raw, ticket_series_raw, ticket_id_raw = _split_receipt(row.get("receipt"))
            ticket_number = _scalar(ticket_number_raw, max_len=TICKET_NUMBER_MAX_LEN)
            ticket_series = _scalar(ticket_series_raw, max_len=TICKET_SERIES_MAX_LEN)
            ticket_id = _scalar(ticket_id_raw, max_len=TICKET_ID_MAX_LEN)
            ean = _scalar(row.get("ean"), max_len=EAN_MAX_LEN)

            dept_code_raw, dept_name_raw = _split_department(row.get("department"))
            till_raw, cashier_name_raw, cashier_code_raw, seller_name_raw, seller_code_raw, loyalty_raw = (
                _receipt_extra_fields(receipt_info_by_id.get(ticket_id_raw))
            )

            params_list.append((
                shop_reference,
                _scalar(till_raw, max_len=TILL_CODE_MAX_LEN),
                ticket_number, ticket_series, ticket_id,
                _scalar(dept_code_raw, max_len=DEPT_CODE_MAX_LEN),
                _scalar(dept_name_raw, max_len=DEPT_NAME_MAX_LEN),
                _scalar(cashier_name_raw, max_len=NAME_MAX_LEN),
                _scalar(cashier_code_raw, max_len=CODE_MAX_LEN),
                _scalar(seller_name_raw, max_len=NAME_MAX_LEN),
                _scalar(seller_code_raw, max_len=CODE_MAX_LEN),
                ean,
                _scalar(row.get("serial_number"), max_len=SERIAL_MAX_LEN),
                _scalar(row.get("input_ean"), max_len=EAN_MAX_LEN),
                _numeric(row.get("original_price")), _numeric(row.get("forced_price")),
                _numeric(row.get("quantity")),
                _numeric(row.get("total_incl_tax")), _numeric(row.get("total_excl_tax")),
                _numeric(row.get("total_vat")), _numeric(row.get("vat_rate")),
                _numeric(row.get("discount")),
                _scalar(row.get("label_1"), max_len=LABEL_MAX_LEN),
                _scalar(loyalty_raw, max_len=CODE_MAX_LEN),
                _scalar(row.get("motive_text"), max_len=MOTIVE_MAX_LEN),
                _format_sale_date(row.get("date")),
                ticket_number, ticket_series, ean, shop_reference,
            ))
        try:
            cursor.executemany(sql, params_list)
        except Exception as batch_err:
            # executemany ne dit jamais QUELLE ligne a échoué — rejoue une par une pour
            # identifier précisément la ligne et la valeur fautives (diagnostic demandé le
            # 2026-11-19 après plusieurs itérations à deviner le champ en cause sur le magasin
            # 110). Nécessite un rollback + nouvelle transaction : le batch a pu laisser la
            # connexion dans un état d'erreur selon le driver.
            conn.rollback()
            cursor = conn.cursor()
            for i, params in enumerate(params_list):
                try:
                    cursor.execute(sql, params)
                except Exception as row_err:
                    conn.rollback()
                    raise RuntimeError(
                        f"Insertion DB échouée sur la ligne {i} (ticket_number={params[2]!r}, "
                        f"ticket_series={params[3]!r}, ean={params[11]!r}, quantity={params[16]!r}, "
                        f"total_incl_tax={params[17]!r}, total_excl_tax={params[18]!r}, "
                        f"date={params[-5]!r}) : {row_err}"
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
