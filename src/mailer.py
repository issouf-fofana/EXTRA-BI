"""Envoi d'email via SMTP (bibliothèque standard Python `smtplib`, fonctionne identique sur
Linux et Windows — demande explicite du 2026-11-17 : "il faut voir si je peux lancer sur le
windows sans souci", `sendmail`/Postfix n'existant pas nativement sur Windows).

Paramètres SMTP configurables dans .env : SMTP_HOST, SMTP_PORT, SMTP_USER, SMTP_PASSWORD,
SMTP_USE_TLS. Destinataire via ALERT_EMAIL_TO. Vide = aucun envoi (comportement par défaut tant
que ce n'est pas configuré).
"""
import os
import smtplib
from email.message import EmailMessage


def _alert_email_to() -> str:
    return os.environ.get("ALERT_EMAIL_TO", "").strip()


def is_configured() -> bool:
    return bool(_alert_email_to()) and bool(os.environ.get("SMTP_HOST", "").strip())


def send_alert(subject: str, body: str) -> None:
    """Envoie un email via SMTP. Ne fait rien si ALERT_EMAIL_TO ou SMTP_HOST n'est pas
    configuré. Lève une exception si l'envoi échoue (serveur injoignable, identifiants
    refusés...) — l'appelant (run.py) doit juste logger cette erreur, jamais faire échouer la
    synchro RPOS à cause d'un souci d'envoi d'email.
    """
    to_addr = _alert_email_to()
    host = os.environ.get("SMTP_HOST", "").strip()
    if not to_addr or not host:
        return

    port = int(os.environ.get("SMTP_PORT", "587"))
    user = os.environ.get("SMTP_USER", "").strip()
    password = os.environ.get("SMTP_PASSWORD", "")
    use_tls = os.environ.get("SMTP_USE_TLS", "true").strip().lower() not in ("false", "0", "no")
    from_addr = os.environ.get("SMTP_FROM", user or f"rpos-sales-extractor@{host}").strip()

    msg = EmailMessage()
    msg["From"] = from_addr
    msg["To"] = to_addr
    msg["Subject"] = subject
    msg.set_content(body)

    with smtplib.SMTP(host, port, timeout=30) as server:
        if use_tls:
            server.starttls()
        if user:
            server.login(user, password)
        server.send_message(msg)
