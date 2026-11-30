"""Miroir des logs de RunLogger vers une table SQL Server (dbo.JobExecutionLogs) — demande
explicite du 2026-11-30 : les jobs sont lancés via SQL Server Agent (pas de terminal/console
visible), donc le fichier horodaté écrit par run_logger.py dans logs/ n'est pas consultable
facilement. Cette table est consultable depuis SSMS avec un simple SELECT, sans accès au
serveur Windows lui-même.

Même config .env que delivery_db_writer.py/stock_db_writer.py (DB_SERVER/DB_NAME/DB_USER/
DB_PASSWORD/DB_DRIVER, DB_ENABLED) — pas de nouvelle variable à ajouter. Désactivé silencieusement
si DB_ENABLED est vide/false : aucune dépendance dure à pyodbc dans ce cas.

Best-effort : une erreur d'écriture de log en base ne doit JAMAIS faire échouer le job lui-même
— seulement être imprimée sur stderr (donc visible dans le fichier local de run_logger.py)."""
import os
import sys
import threading

from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))

_table_ensured = False
_lock = threading.Lock()


def _truthy(raw: str) -> bool:
    return str(raw).strip().lower() in ("1", "true", "yes", "on")


def is_configured() -> bool:
    if not _truthy(os.environ.get("DB_ENABLED", "")):
        return False
    required = ("DB_SERVER", "DB_NAME", "DB_USER", "DB_PASSWORD")
    return all(os.environ.get(name, "").strip() for name in required)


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
    return pyodbc.connect(conn_str, autocommit=True, timeout=30)


def _ensure_table_exists(cursor) -> None:
    global _table_ensured
    if _table_ensured:
        return
    cursor.execute(
        """
        IF NOT EXISTS (SELECT 1 FROM sys.tables WHERE name = 'JobExecutionLogs' AND schema_id = SCHEMA_ID('dbo'))
        CREATE TABLE dbo.JobExecutionLogs (
            Id INT IDENTITY(1,1) PRIMARY KEY,
            JobName NVARCHAR(100) NOT NULL,
            LogLevel NVARCHAR(10) NOT NULL,
            Message NVARCHAR(MAX) NOT NULL,
            CreatedAt DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()
        );
        """
    )
    _table_ensured = True


def log_message(job_name: str, level: str, message: str) -> None:
    """Insère une ligne de log en base. N'importe quelle erreur (connexion, table, etc.) est
    avalée et imprimée sur stderr — ne doit jamais interrompre le job appelant."""
    if not is_configured():
        return
    try:
        with _lock:
            conn = _connection()
            try:
                cursor = conn.cursor()
                _ensure_table_exists(cursor)
                cursor.execute(
                    "INSERT INTO dbo.JobExecutionLogs (JobName, LogLevel, Message) VALUES (?, ?, ?)",
                    job_name, level, message[:8000],
                )
            finally:
                conn.close()
    except Exception as err:
        print(f"⚠ Échec de l'écriture du log en base (JobExecutionLogs) : {err}", file=sys.stderr)
