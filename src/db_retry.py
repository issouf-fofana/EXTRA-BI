"""Retry générique sur deadlock SQL Server (SQLSTATE 40001, "a été choisie comme victime") —
rencontré en production le 2026-11-30 sur delivery_db_writer.py : plusieurs magasins traités en
parallèle (ThreadPoolExecutor) font chacun un MERGE WITH (HOLDLOCK) sur les mêmes tables
(delivery_asten_2026 etc.), ce qui peut provoquer un verrouillage mutuel entre deux threads —
SQL Server choisit alors l'un des deux comme "victime" et annule sa transaction (erreur 1205).
C'est un comportement normal de SQL Server face à des écritures concurrentes, pas un bug du
MERGE lui-même : la bonne pratique est de retenter la transaction annulée, jamais de la
considérer comme un échec définitif au premier coup.

Utilisé par delivery_db_writer.py/supplier_order_db_writer.py/stock_db_writer.py/db_writer.py —
décore la fonction d'insertion ENTIÈRE (connexion + transaction), pas un seul execute(), pour
repartir sur une connexion fraîche à chaque tentative (une transaction annulée par deadlock ne
peut pas être retentée sur la même connexion)."""
import functools
import time


def _is_deadlock(err: Exception) -> bool:
    """pyodbc expose le SQLSTATE SQL Server comme premier élément de err.args pour une erreur
    pyodbc.Error — '40001' est le code générique "serializable violation / deadlock victim"."""
    args = getattr(err, "args", None)
    if not args:
        return False
    return str(args[0]) == "40001"


def retry_on_deadlock(max_attempts: int = 3, base_delay_seconds: float = 1.0):
    """Décorateur : retente intégralement `fn` jusqu'à max_attempts fois si une erreur avec
    SQLSTATE 40001 est levée (backoff linéaire simple : base_delay * tentative). Toute autre
    erreur remonte immédiatement, sans retry — seul le deadlock est un cas transitoire attendu
    sous forte concurrence."""
    def decorator(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            last_err = None
            for attempt in range(1, max_attempts + 1):
                try:
                    return fn(*args, **kwargs)
                except Exception as err:
                    if not _is_deadlock(err) or attempt == max_attempts:
                        raise
                    last_err = err
                    print(
                        f"⚠ Deadlock SQL Server (tentative {attempt}/{max_attempts}), "
                        f"nouvelle tentative : {err}"
                    )
                    time.sleep(base_delay_seconds * attempt)
            raise last_err  # jamais atteint (la dernière tentative relève toujours), garde defensive
        return wrapper
    return decorator
