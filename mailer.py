"""Envoi d'email d'alerte via Postfix local (commande `sendmail`, déjà installée et configurée
sur le serveur — ce module ne configure RIEN côté Postfix, il suppose qu'un `sendmail` local
fonctionnel existe déjà). Demande explicite du 2026-11-17 : "je peux envoyer les log par mail
avec Postfix et montré que tout est ok ou il ya des erreur".

Destinataire configurable via ALERT_EMAIL_TO dans .env — vide = aucun envoi (comportement par
défaut tant que l'adresse n'est pas renseignée).
"""
import os
import subprocess


def _alert_email_to() -> str:
    return os.environ.get("ALERT_EMAIL_TO", "").strip()


def is_configured() -> bool:
    return bool(_alert_email_to())


def send_alert(subject: str, body: str) -> None:
    """Envoie un email via `sendmail -t` (lit To:/Subject: dans le corps du message, format
    standard RFC 822 minimal). Ne fait rien si ALERT_EMAIL_TO n'est pas configuré. Lève une
    exception si `sendmail` échoue ou n'est pas installé — l'appelant (run.py) doit juste logger
    cette erreur, jamais faire échouer la synchro RPOS à cause d'un souci d'envoi d'email."""
    to_addr = _alert_email_to()
    if not to_addr:
        return

    message = f"To: {to_addr}\nSubject: {subject}\n\n{body}\n"
    result = subprocess.run(
        ["sendmail", "-t"],
        input=message,
        text=True,
        capture_output=True,
        timeout=30,
    )
    if result.returncode != 0:
        raise RuntimeError(f"sendmail a échoué (code {result.returncode}) : {result.stderr.strip()}")
