"""Vérifie mailer.py (envoi d'email via SMTP — smtplib, bibliothèque standard Python,
fonctionne identique sur Linux et Windows, demande explicite du 2026-11-17 : "il faut voir si je
peux lancer sur le windows sans souci", sendmail/Postfix n'existant pas nativement sur Windows).
smtplib.SMTP est toujours mocké dans ces tests, pour ne jamais envoyer de vrai email.
"""
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import mailer


BASE_SMTP_ENV = {
    "ALERT_EMAIL_TO": "admin@example.com",
    "SMTP_HOST": "smtp.example.com",
    "SMTP_PORT": "587",
    "SMTP_USER": "sender@example.com",
    "SMTP_PASSWORD": "secret",
}


class TestMailer(unittest.TestCase):
    def test_not_configured_without_email_to(self):
        with mock.patch.dict(os.environ, {**BASE_SMTP_ENV, "ALERT_EMAIL_TO": ""}):
            self.assertFalse(mailer.is_configured())

    def test_not_configured_without_smtp_host(self):
        with mock.patch.dict(os.environ, {**BASE_SMTP_ENV, "SMTP_HOST": ""}):
            self.assertFalse(mailer.is_configured())

    def test_configured_with_both(self):
        with mock.patch.dict(os.environ, BASE_SMTP_ENV):
            self.assertTrue(mailer.is_configured())

    def test_not_configured_sends_nothing(self):
        with mock.patch.dict(os.environ, {**BASE_SMTP_ENV, "ALERT_EMAIL_TO": ""}):
            with mock.patch("smtplib.SMTP") as mock_smtp:
                mailer.send_alert("sujet", "corps")
                mock_smtp.assert_not_called()

    def test_configured_sends_via_smtp_with_correct_message(self):
        with mock.patch.dict(os.environ, BASE_SMTP_ENV):
            with mock.patch("smtplib.SMTP") as mock_smtp_cls:
                mock_server = mock.MagicMock()
                mock_smtp_cls.return_value.__enter__.return_value = mock_server

                mailer.send_alert("Erreur sync", "2 magasins en échec")

                mock_smtp_cls.assert_called_once_with("smtp.example.com", 587, timeout=30)
                mock_server.starttls.assert_called_once()
                mock_server.login.assert_called_once_with("sender@example.com", "secret")
                mock_server.send_message.assert_called_once()
                sent_msg = mock_server.send_message.call_args[0][0]
                self.assertEqual(sent_msg["To"], "admin@example.com")
                self.assertEqual(sent_msg["Subject"], "Erreur sync")
                self.assertIn("2 magasins en échec", sent_msg.get_content())

    def test_no_tls_when_disabled(self):
        with mock.patch.dict(os.environ, {**BASE_SMTP_ENV, "SMTP_USE_TLS": "false"}):
            with mock.patch("smtplib.SMTP") as mock_smtp_cls:
                mock_server = mock.MagicMock()
                mock_smtp_cls.return_value.__enter__.return_value = mock_server
                mailer.send_alert("sujet", "corps")
                mock_server.starttls.assert_not_called()

    def test_no_login_when_smtp_user_empty(self):
        with mock.patch.dict(os.environ, {**BASE_SMTP_ENV, "SMTP_USER": ""}):
            with mock.patch("smtplib.SMTP") as mock_smtp_cls:
                mock_server = mock.MagicMock()
                mock_smtp_cls.return_value.__enter__.return_value = mock_server
                mailer.send_alert("sujet", "corps")
                mock_server.login.assert_not_called()

    def test_smtp_failure_raises(self):
        with mock.patch.dict(os.environ, BASE_SMTP_ENV):
            with mock.patch("smtplib.SMTP") as mock_smtp_cls:
                mock_smtp_cls.side_effect = OSError("Connexion refusée")
                with self.assertRaises(OSError):
                    mailer.send_alert("sujet", "corps")


if __name__ == "__main__":
    unittest.main()
