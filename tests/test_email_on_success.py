"""Vérifie bout en bout (vrai sous-processus CLI, comme manual_cli_check.py) qu'un email EST
bien envoyé même quand la synchro réussit entièrement — demande explicite du 2026-11-17 :
"le mail etre en cas de success et echec le but est de voir si l'execution est passer ou pas".
Un faux serveur SMTP minimal tourne en local (socket brut, pas de dépendance externe) pour
capturer l'email sans en envoyer un vrai — remplace l'ancien faux `sendmail` (Unix uniquement)
suite au passage à smtplib pour la compatibilité Windows.
"""
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__)))
from fake_rpos_server import start_fake_server, VALID_USER, VALID_PASSWORD

BASE_DIR = os.path.join(os.path.dirname(__file__), "..")


def make_rows(n: int) -> list:
    return [
        {"ean": f"EAN{i}", "label_1": "TEST", "quantity": "1", "total_excl_tax": "10",
         "total_incl_tax": "12", "date": "2026-11-17T10:00:00"}
        for i in range(n)
    ]


def start_fake_smtp_server():
    """Serveur SMTP minimal (juste assez pour qu'smtplib.SMTP().send_message() réussisse et
    qu'on récupère le corps du message DATA) — tourne dans un thread, sur un port libre.
    Retourne (server_socket, port, received_messages list)."""
    received = []
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    sock.listen(1)
    port = sock.getsockname()[1]

    def handle():
        while True:
            try:
                conn, _ = sock.accept()
            except OSError:
                return
            with conn:
                conn.sendall(b"220 fake-smtp ready\r\n")
                buf = b""
                in_data = False
                data_lines = []
                while True:
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    buf += chunk
                    while b"\r\n" in buf:
                        line, buf = buf.split(b"\r\n", 1)
                        if in_data:
                            if line == b".":
                                in_data = False
                                received.append(b"\r\n".join(data_lines).decode("utf-8", errors="replace"))
                                conn.sendall(b"250 OK\r\n")
                            else:
                                data_lines.append(line)
                            continue
                        cmd = line.decode("utf-8", errors="replace").upper()
                        if cmd.startswith("EHLO") or cmd.startswith("HELO"):
                            conn.sendall(b"250 ok\r\n")
                        elif cmd.startswith("MAIL FROM") or cmd.startswith("RCPT TO"):
                            conn.sendall(b"250 ok\r\n")
                        elif cmd.startswith("DATA"):
                            conn.sendall(b"354 go\r\n")
                            in_data = True
                            data_lines = []
                        elif cmd.startswith("QUIT"):
                            conn.sendall(b"221 bye\r\n")
                            return
                        else:
                            conn.sendall(b"250 ok\r\n")

    thread = threading.Thread(target=handle, daemon=True)
    thread.start()
    return sock, port, received


class TestEmailOnSuccess(unittest.TestCase):
    def test_email_sent_even_when_everything_succeeds(self):
        rpos_server, rpos_base_url = start_fake_server(
            make_rows(2), shops=[{"id": "uuid-test-001", "reference": "TESTOK", "name": "Magasin OK"}]
        )
        smtp_sock, smtp_port, received_messages = start_fake_smtp_server()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                shops_json = os.path.join(tmp, "shops.json")
                with open(shops_json, "w", encoding="utf-8") as f:
                    json.dump([{"pos_id": "posTest", "shop_reference": "TESTOK", "base_url": rpos_base_url}], f)

                env = {
                    **os.environ,
                    "OUTPUT_DIR": os.path.join(tmp, "output"),
                    "SYNC_STATE_FILE": os.path.join(tmp, "sync_state.json"),
                    "SHOP_ID_CACHE_FILE": os.path.join(tmp, "shop_id_cache.json"),
                    "LOGS_DIR": os.path.join(tmp, "logs"),
                    "RPOS_USER": VALID_USER,
                    "RPOS_PASSWORD": VALID_PASSWORD,
                    "ALERT_EMAIL_TO": "test@example.com",
                    "SMTP_HOST": "127.0.0.1",
                    "SMTP_PORT": str(smtp_port),
                    "SMTP_USE_TLS": "false",
                }

                # shops.json doit être à l'emplacement attendu par load_shops() (BASE_DIR/shops.json)
                real_shops_json = os.path.join(BASE_DIR, "shops.json")
                backup = real_shops_json + ".bak-test-email" if os.path.exists(real_shops_json) else None
                if backup:
                    os.rename(real_shops_json, backup)
                try:
                    with open(real_shops_json, "w", encoding="utf-8") as f:
                        json.dump([{"pos_id": "posTest", "shop_reference": "TESTOK", "base_url": rpos_base_url}], f)

                    result = subprocess.run(
                        [sys.executable, os.path.join(BASE_DIR, "src", "run.py"), "sync"],
                        cwd=BASE_DIR, env=env, capture_output=True, text=True, timeout=30,
                    )
                finally:
                    os.remove(real_shops_json)
                    if backup:
                        os.rename(backup, real_shops_json)

                self.assertEqual(result.returncode, 0, f"stdout: {result.stdout}\nstderr: {result.stderr}")
                self.assertEqual(len(received_messages), 1, "Un seul email aurait dû être envoyé, même en cas de succès")

                email_content = received_messages[0]
                self.assertIn("To: test@example.com", email_content)
                self.assertIn("OK", email_content)  # sujet contient "OK" pour un succès
                self.assertIn("Statut : OK", email_content)
                self.assertIn("Magasins EN", email_content)
                self.assertIn("CHEC : 0", email_content)  # "ÉCHEC" peut être encodé en quoted-printable
        finally:
            rpos_server.shutdown()
            smtp_sock.close()


if __name__ == "__main__":
    unittest.main()
