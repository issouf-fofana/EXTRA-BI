"""Système de log structuré pour rpos-sales-extractor — demande explicite du 2026-11-17 :
"je dois voir les log aussi... je peux envoyer les log par mail avec Postfix et montré que tout
est ok ou il ya des erreur... je logger tout".

Construit un résumé structuré (magasins OK, magasins en échec, total de lignes, durée) utilisé
ensuite par mailer.py pour l'email d'alerte, et écrit les logs sur disque dans une arborescence
dédiée (demande explicite du 2026-12-01 : "les log il doit fait une ligne par magasin sinon
actu tout es melangé... on ne suit pas bien les log" — plusieurs magasins tournent en parallèle
via ThreadPoolExecutor, donc un seul fichier partagé entrelace leurs lignes) :

  logs/log_<AAAA_MM_JJ>/<mode>_<horodatage>/
      <shop_reference>_log_<mode>_<AAAA_MM_JJ>.txt   — UNIQUEMENT les lignes de ce magasin
      recap_<mode>_<AAAA_MM_JJ>.txt                   — résumé global de toute l'exécution

Un sous-dossier par EXÉCUTION (horodaté) à l'intérieur du dossier du JOUR — jamais deux
exécutions ne s'écrasent, et tout ce qui concerne une journée reste groupé pour l'archivage/le
nettoyage par date.
"""
import os
import re
import sys
import threading
from datetime import datetime, timezone

import job_logger

LOGS_DIR = os.environ.get("LOGS_DIR", os.path.join(os.path.dirname(__file__), "..", "logs"))

# Capture le code magasin en tête de ligne — format déjà utilisé par TOUS les print() existants
# (run.py/run_stock.py/run_delivery.py/run_supplier_order.py/reconcile.py/chunked_sync.py :
# f"[{shop_reference}] ...") — aucune modification de ces scripts n'est nécessaire, le routage
# par magasin se fait uniquement en relisant ce préfixe déjà présent.
_SHOP_PREFIX_RE = re.compile(r"^\[([A-Za-z0-9_]+)\]")


class RunLogger:
    """Capture tout ce qui est imprimé (print) pendant une exécution, EN PLUS de la sortie
    console normale (jamais à la place) — print() continue de fonctionner exactement comme
    avant pour qui regarde le terminal ou un `>> cron.log` existant. En parallèle, route chaque
    ligne vers le fichier du magasin concerné (détecté via son préfixe [XXX]) et vers le récap
    global, sur disque et dans dbo.JobExecutionLogs (cf. job_logger.py).
    """

    def __init__(self, mode: str):
        self.mode = mode
        self.started_at = datetime.now(timezone.utc)
        day_stamp = self.started_at.strftime("%Y_%m_%d")
        run_stamp = self.started_at.strftime("%Y-%m-%dT%H-%M-%S")
        self.day_dir = os.path.join(LOGS_DIR, f"log_{day_stamp}")
        self.run_dir = os.path.join(self.day_dir, f"{mode}_{run_stamp}")
        os.makedirs(self.run_dir, exist_ok=True)

        self.file_path = os.path.join(self.run_dir, f"recap_{mode}_{day_stamp}.txt")
        self._file = open(self.file_path, "w", encoding="utf-8")
        self._day_stamp = day_stamp
        self._shop_files = {}  # shop_reference -> fichier ouvert, un par magasin rencontré
        self._real_stdout = sys.stdout
        self._real_stderr = sys.stderr
        self.ok_shops = []       # [(shop_reference, lignes_total)]
        self.failed_shops = []   # [(shop_reference, message_erreur)]
        # run_stock.py traite désormais plusieurs magasins en parallèle (ThreadPoolExecutor) —
        # protège les appends concurrents à ok_shops/failed_shops (rencontré en conception le
        # 2026-11-22 : list.append() seul n'est pas garanti thread-safe dans tous les cas), et
        # la création paresseuse des fichiers par magasin dans _shop_file().
        self._lock = threading.Lock()

    def _shop_file(self, shop_reference: str):
        """Fichier dédié à CE magasin, créé à la demande (la liste des magasins traités n'est
        connue qu'au fil de l'exécution, jamais à l'avance) — un seul fichier par magasin par
        exécution, jamais réouvert/tronqué en cours de route."""
        f = self._shop_files.get(shop_reference)
        if f is None:
            with self._lock:
                f = self._shop_files.get(shop_reference)
                if f is None:
                    path = os.path.join(self.run_dir, f"{shop_reference}_log_{self.mode}_{self._day_stamp}.txt")
                    f = open(path, "w", encoding="utf-8")
                    self._shop_files[shop_reference] = f
        return f

    def write(self, data: str) -> None:
        # Intercepte tout ce qui passe par print()/sys.stdout — écrit dans le flux d'origine
        # (terminal ou pipe du cron) ET dans le(s) fichier(s) adéquat(s), jamais l'un sans
        # l'autre. Une ligne préfixée [XXX] va UNIQUEMENT dans le fichier de ce magasin (jamais
        # dans le récap, sinon on retrouve le mélange qu'on cherche à éviter) ; une ligne sans
        # préfixe (configuration, email, erreurs globales) va UNIQUEMENT dans le récap.
        self._real_stdout.write(data)
        stripped = data.strip()
        if not stripped:
            return  # bruit (barre de progression \r, lignes vides) — jamais écrit sur disque
        match = _SHOP_PREFIX_RE.match(stripped)
        if match:
            shop_file = self._shop_file(match.group(1))
            shop_file.write(data if data.endswith("\n") else data + "\n")
            shop_file.flush()
        else:
            self._file.write(data if data.endswith("\n") else data + "\n")
            self._file.flush()
        # Miroir best-effort vers dbo.JobExecutionLogs (cf. job_logger.py) — consultable depuis
        # SSMS quand le job est lancé via SQL Server Agent (pas de console visible dans ce cas).
        level = "ERROR" if "ÉCHEC" in stripped or "⚠" in stripped else "INFO"
        job_logger.log_message(self.mode, level, stripped)

    def flush(self) -> None:
        self._real_stdout.flush()
        self._file.flush()
        for f in self._shop_files.values():
            f.flush()

    def __enter__(self):
        sys.stdout = self
        sys.stderr = self
        self._file.write(f"=== Démarrage {self.started_at.isoformat()} ===\n")
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        sys.stdout = self._real_stdout
        sys.stderr = self._real_stderr
        ended_at = datetime.now(timezone.utc)
        duration = (ended_at - self.started_at).total_seconds()
        self._file.write(self._render_summary(ended_at, duration))
        self._file.close()
        for f in self._shop_files.values():
            f.close()
        self._write_shop_summaries_to_db()
        return False  # ne jamais avaler une exception

    def _write_shop_summaries_to_db(self) -> None:
        """Une ligne structurée PAR MAGASIN dans dbo.JobExecutionSummary (cf. job_logger.py) —
        demande explicite du 2026-12-01 : "le log... doit etre simple... pour cahque pos le
        nombre recuperé au total" — jamais le texte brut déjà envoyé à dbo.JobExecutionLogs via
        write(), qui n'est pas pensé pour être lu/filtré directement. Écrit une seule fois, à la
        fin de l'exécution (pas pendant), pour avoir le statut final de chaque magasin."""
        execution_date = self.started_at.date()
        for shop in self.ok_shops:
            job_logger.log_shop_summary(
                self.mode, shop["shop_reference"], "OK",
                total_recupere=shop["total_lines"], total_insere=shop["db_inserted"],
                periode_debut=shop["period_start"], periode_fin=shop["period_end"],
                traitement_debut=shop["shop_started_at"], traitement_fin=shop["shop_ended_at"],
                detail=shop["detail"], execution_date=execution_date,
            )
        for shop_reference, error_message in self.failed_shops:
            job_logger.log_shop_summary(
                self.mode, shop_reference, "ECHEC",
                detail=error_message, execution_date=execution_date,
            )

    def record_shop_ok(self, shop_reference: str, total_lines: int, *, period_start=None,
                        period_end=None, shop_started_at=None, shop_ended_at=None,
                        db_inserted: int = None, detail: str = None) -> None:
        """total_lines/db_inserted : nombre de lignes récupérées depuis RPOS / insérées-mises à
        jour en base pour ce magasin (cf. demande du 2026-11-30 : récap par magasin avec période
        de récupération, nombre récupéré, nombre inséré en base, heures de début/fin).
        period_start/period_end : fenêtre RPOS interrogée (date_start/date_end de sync_shop).
        shop_started_at/shop_ended_at : heures réelles de traitement de CE magasin (pas de
        l'exécution entière — plusieurs magasins tournent en parallèle via ThreadPoolExecutor).
        detail : texte libre pour les flux à plusieurs entités (ex: run_delivery.py, qui a un
        total réceptions ET un total lignes d'article, affichés séparément dans le récap)."""
        with self._lock:
            self.ok_shops.append({
                "shop_reference": shop_reference,
                "total_lines": total_lines,
                "period_start": period_start,
                "period_end": period_end,
                "shop_started_at": shop_started_at,
                "shop_ended_at": shop_ended_at,
                "db_inserted": db_inserted,
                "detail": detail,
            })

    def record_shop_failed(self, shop_reference: str, error_message: str) -> None:
        with self._lock:
            self.failed_shops.append((shop_reference, error_message))

    def has_errors(self) -> bool:
        return len(self.failed_shops) > 0

    @staticmethod
    def _format_dt(value) -> str:
        return value.isoformat() if value is not None else "?"

    def _render_shop_detail(self, shop: dict) -> str:
        """Une ligne détaillée par magasin : période RPOS interrogée, nombre récupéré/inséré en
        base, heures de début/fin réelles du traitement de ce magasin."""
        parts = [f"  - [{shop['shop_reference']}]"]
        parts.append(f"{shop['total_lines']} ligne(s) récupérée(s)")
        if shop["db_inserted"] is not None:
            parts.append(f"{shop['db_inserted']} insérée(s)/mise(s) à jour en base")
        if shop["period_start"] is not None or shop["period_end"] is not None:
            parts.append(
                f"période {self._format_dt(shop['period_start'])} -> {self._format_dt(shop['period_end'])}"
            )
        if shop["shop_started_at"] is not None or shop["shop_ended_at"] is not None:
            parts.append(
                f"traité {self._format_dt(shop['shop_started_at'])} -> {self._format_dt(shop['shop_ended_at'])}"
            )
        line = ", ".join(parts[1:])
        result = f"{parts[0]} {line}"
        if shop["detail"]:
            result += f" ({shop['detail']})"
        return result + "\n"

    def _render_summary(self, ended_at: datetime, duration: float) -> str:
        lines = ["\n=== Résumé ===\n"]
        lines.append(f"Terminé : {ended_at.isoformat()} (durée : {duration:.1f}s)\n")
        total_lines = sum(s["total_lines"] for s in self.ok_shops)
        lines.append(f"Magasins OK : {len(self.ok_shops)} ({total_lines} ligne(s) au total)\n")
        for shop in self.ok_shops:
            lines.append(self._render_shop_detail(shop))
        if self.failed_shops:
            lines.append(f"Magasins EN ÉCHEC : {len(self.failed_shops)}\n")
            for ref, err in self.failed_shops:
                lines.append(f"  - [{ref}] {err}\n")
        else:
            lines.append("Aucun échec.\n")
        return "".join(lines)

    def render_email_body(self) -> str:
        """Résumé compact pour le corps de l'email — envoyé à CHAQUE exécution (succès ou
        échec, demande explicite du 2026-11-17 : "le but est de voir si l'execution est passer
        ou pas"), pas seulement en cas d'erreur. Mêmes infos que _render_summary mais sans
        dépendre de l'état interne du fichier déjà fermé.

        Détail par magasin (demande du 2026-11-30) : nombre récupéré/inséré en base, période
        RPOS interrogée, heures de début/fin réelles du traitement."""
        status = "ÉCHEC" if self.has_errors() else "OK"
        lines = [f"Statut : {status}\n", f"Exécution : {self.started_at.isoformat()}\n\n"]
        total_lines = sum(s["total_lines"] for s in self.ok_shops)
        lines.append(f"Magasins OK : {len(self.ok_shops)} ({total_lines} ligne(s) au total)\n")
        for shop in self.ok_shops:
            lines.append(self._render_shop_detail(shop))
        lines.append(f"Magasins EN ÉCHEC : {len(self.failed_shops)}\n")
        if self.failed_shops:
            lines.append("\n")
            for ref, err in self.failed_shops:
                lines.append(f"  - [{ref}] {err}\n")
        lines.append(f"\nRécap complet : {self.file_path}\n")
        lines.append(f"Logs par magasin : {self.run_dir}\n")
        return "".join(lines)
