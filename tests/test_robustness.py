"""Vérifie la robustesse de run.py en cas d'échec, pour qu'elle soit au moins équivalente à
REASSORT_AUTO (salesSyncJob.js / salesBackfillService.js) :
  1. un échec EN COURS de pagination ne doit jamais laisser de fichier final partiel/corrompu
  2. un échec transitoire doit être retenté automatiquement (jusqu'à MAX_SHOP_ATTEMPTS fois)
     dans la même exécution, pas seulement au prochain cron
  3. un écart entre le "count" annoncé par RPOS et ce qui a été réellement reçu doit être
     détecté (réconciliation) et ne jamais produire un fichier final silencieusement incomplet
  4. un échec qui persiste après toutes les tentatives ne doit PAS faire avancer l'état de
     synchro (sync_state) — la prochaine exécution doit retenter exactement la même fenêtre
  5. le statut d'échec doit être lisible après coup (équivalent SalesSyncState.lastSyncStatus)
  6. sur une GROSSE période découpée en tranches, un échec définitif sur une tranche tardive ne
     doit JAMAIS faire retélécharger les tranches déjà réussies — la reprise doit repartir
     exactement de la tranche en échec (cf. demande explicite du 2026-11-17 : "si mon api me
     donne 500k ligne pour un mag comment il gere ?")
  7. un échec de copie vers EXPORT_DEST_DIR (destination externe non accessible, ex: partage SMB
     non monté) ne doit JAMAIS faire échouer la tranche RPOS elle-même — le CSV local est déjà
     acquis, seul le transfert externe a échoué.
"""
import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import run as run_module
import chunked_sync
import sync_state
from fake_rpos_server import start_fake_server, VALID_USER, VALID_PASSWORD


def make_rows(n: int) -> list:
    return [
        {"ean": f"EAN{i}", "label_1": "A", "quantity": "1", "total_excl_tax": "10",
         "total_incl_tax": "11", "date": "2026-01-01T00:00:00"}
        for i in range(n)
    ]


class TestRobustness(unittest.TestCase):
    def _isolated(self, tmp):
        return (
            mock.patch.object(sync_state, "STATE_FILE", os.path.join(tmp, "sync_state.json")),
            mock.patch.object(run_module, "OUTPUT_DIR", os.path.join(tmp, "output")),
        )

    def test_failure_mid_pagination_leaves_no_final_file(self):
        # 600 lignes -> 3 pages (PAGE_SIZE=250 côté serveur de test). On coupe après la 2e page :
        # un échec typique "ça a déjà commencé à écrire mais n'a pas fini".
        server, base_url = start_fake_server(make_rows(600), fail_after_page=2)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                with mock.patch.object(run_module, "MAX_SHOP_ATTEMPTS", 1), \
                     self._isolated(tmp)[0], self._isolated(tmp)[1]:
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    with self.assertRaises(Exception):
                        run_module.sync_shop(shop)

                    output_dir = os.path.join(tmp, "output")
                    files = os.listdir(output_dir) if os.path.exists(output_dir) else []
                    # Aucun fichier final (.csv) ne doit exister — seulement, au pire, un .part
                    final_files = [f for f in files if f.endswith(".csv")]
                    self.assertEqual(final_files, [], "Un fichier final existe malgré l'échec en cours de pagination")
        finally:
            server.shutdown()

    def test_retries_and_succeeds_after_transient_failure(self):
        # fail_after_page=0 avec MAX_SHOP_ATTEMPTS=3 : la 1ère tentative échoue intégralement
        # (coupure dès la première requête), la 2e doit réussir si on relève la coupure entre
        # les deux — on simule ça en coupant le réseau seulement pour le premier "cycle complet"
        # de requêtes (shop/ puis product_line/) : ici plus simple, on fait échouer exactement
        # 1 tentative puis on retire la coupure avant la 2e tentative.
        server, base_url = start_fake_server(make_rows(5), fail_after_page=0)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                with self._isolated(tmp)[0], self._isolated(tmp)[1]:
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }

                    # On laisse la 1ère tentative échouer naturellement (coupure dès la 1ère
                    # requête), puis on retire la coupure pendant le délai de backoff de run.py
                    # avant la 2e tentative — qui doit alors réussir normalement.
                    from fake_rpos_server import FakeRposHandler
                    import threading
                    import time as time_module

                    def lift_failure_soon():
                        time_module.sleep(0.3)
                        FakeRposHandler.fail_after_page = None
                    threading.Thread(target=lift_failure_soon, daemon=True).start()

                    run_module.sync_shop(shop)  # ne doit PAS lever : le retry a fini par réussir

                    # Au moins 1 fichier (2 si le test tourne après minuit UTC, la fenêtre d'hier
                    # + aujourd'hui traversant alors la frontière de jour) — l'essentiel ici est
                    # l'absence d'exception et le statut "ok", pas le compte exact de fichiers.
                    output_dir = os.path.join(tmp, "output")
                    files = [f for f in os.listdir(output_dir) if f.endswith(".csv")]
                    self.assertGreaterEqual(len(files), 1)
                    self.assertEqual(sync_state.get_failing_shops(), [])
        finally:
            server.shutdown()

    def test_reconciliation_detects_count_mismatch(self):
        # RPOS annonce 100 lignes mais n'en sert réellement que 5 -> écart détecté, pas de
        # fichier final produit, considéré comme un échec (jamais une synchro "réussie" avec
        # des données manquantes).
        server, base_url = start_fake_server(make_rows(5), fake_reported_count=100)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                with mock.patch.object(run_module, "MAX_SHOP_ATTEMPTS", 1), \
                     self._isolated(tmp)[0], self._isolated(tmp)[1]:
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "110",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    with self.assertRaises(Exception):
                        run_module.sync_shop(shop)

                    output_dir = os.path.join(tmp, "output")
                    files = [f for f in os.listdir(output_dir) if f.endswith(".csv")] if os.path.exists(output_dir) else []
                    self.assertEqual(files, [])
                    self.assertEqual(sync_state.get_failing_shops(), ["110"])
                    self.assertIsNone(sync_state.get_last_synced_until("110"))
        finally:
            server.shutdown()

    def test_reconciliation_tolerates_higher_count_when_period_covers_now(self):
        """Rencontré en conditions réelles le 2026-11-20 (magasin 414, PROBIDEVETL02) : RPOS
        annonçait 1689 lignes, 1725 reçues — le count RPOS avait augmenté EN COURS de pagination
        (ventes en temps réel sur un magasin actif, pour une période couvrant l'instant présent).
        Doit être accepté (total >= reported), pas rejeté comme une vraie anomalie de pagination.

        forced_range se terminant à "maintenant" -> un seul chunk, période récente (comme une
        synchro normale --date aujourd'hui), pour isoler le cas testé sans dépendre de l'historique
        multi-chunks de sync_shop() sans forced_date (hier + aujourd'hui, 2 chunks)."""
        from datetime import datetime, timedelta, timezone
        # fake_reported_count=5 < les 8 lignes réellement servies -> total(8) >= reported(5).
        server, base_url = start_fake_server(make_rows(8), fake_reported_count=5)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                with mock.patch.object(run_module, "MAX_SHOP_ATTEMPTS", 1), \
                     self._isolated(tmp)[0], self._isolated(tmp)[1]:
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "414",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    now = datetime.now(timezone.utc)
                    forced_range = (now - timedelta(hours=1), now)
                    run_module.sync_shop(shop, forced_range=forced_range)  # ne doit PAS lever

                    output_dir = os.path.join(tmp, "output")
                    files = [f for f in os.listdir(output_dir) if f.endswith(".csv")]
                    self.assertEqual(len(files), 1)
                    self.assertEqual(sync_state.get_failing_shops(), [])
        finally:
            server.shutdown()

    def test_reconciliation_still_fails_when_count_lower_even_if_covers_now(self):
        """La tolérance ne doit jamais couvrir le cas inverse (total < reported, une vraie page
        manquée) — même pour une période couvrant l'instant présent."""
        from datetime import datetime, timedelta, timezone
        server, base_url = start_fake_server(make_rows(5), fake_reported_count=100)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                with mock.patch.object(run_module, "MAX_SHOP_ATTEMPTS", 1), \
                     self._isolated(tmp)[0], self._isolated(tmp)[1]:
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "414",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    now = datetime.now(timezone.utc)
                    forced_range = (now - timedelta(hours=1), now)
                    with self.assertRaises(Exception):
                        run_module.sync_shop(shop, forced_range=forced_range)
                    self.assertEqual(sync_state.get_failing_shops(), ["414"])
        finally:
            server.shutdown()

    def test_persistent_failure_does_not_advance_state(self):
        # Coupure permanente : même après MAX_SHOP_ATTEMPTS tentatives, l'état de synchro ne
        # doit jamais avancer (sinon la prochaine exécution sauterait la fenêtre en échec).
        server, base_url = start_fake_server(make_rows(5), fail_after_page=0)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                with mock.patch.object(run_module, "MAX_SHOP_ATTEMPTS", 2), \
                     mock.patch.object(chunked_sync.time, "sleep", lambda *_: None), \
                     self._isolated(tmp)[0], self._isolated(tmp)[1]:
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "412",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    with self.assertRaises(Exception):
                        run_module.sync_shop(shop)

                    self.assertIsNone(sync_state.get_last_synced_until("412"))
                    self.assertEqual(sync_state.get_failing_shops(), ["412"])
        finally:
            server.shutdown()

    def test_chunk_resume_does_not_redownload_succeeded_chunks(self):
        # Backfill de 5 jours -> 5 tranches (CHUNK_DAYS=1). Chaque tranche fait 1 requête
        # /api/product_line/ (pas de 2e page avec 1 ligne). On coupe après la 3e requête
        # réussie (tranches 0, 1, 2 OK) : la tranche 3 échoue, MAX_SHOP_ATTEMPTS=1 -> abandon
        # immédiat. On vérifie que les 3 tranches déjà réussies NE SONT PAS retéléchargées à la
        # requête suivante (la 4e requête servie doit être pour la tranche 3, pas la tranche 0).
        server, base_url = start_fake_server(make_rows(1), fail_after_page=3)
        try:
            with tempfile.TemporaryDirectory() as tmp:
                with mock.patch.object(run_module, "MAX_SHOP_ATTEMPTS", 1), \
                     mock.patch.object(run_module, "CHUNK_DAYS", 1), \
                     self._isolated(tmp)[0], self._isolated(tmp)[1]:
                    from datetime import datetime, timedelta, timezone
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "412",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    now = datetime(2026, 11, 17, tzinfo=timezone.utc)
                    date_start = now - timedelta(days=5)

                    with self.assertRaises(Exception):
                        run_module._sync_or_backfill(shop, date_start, now, "backfill")

                    output_dir = os.path.join(tmp, "output")
                    # Fichiers de TRANCHE (cachés, préfixés ".chunk_") — tant que la période n'a
                    # pas entièrement réussi, aucun fichier final (non caché) ne doit exister.
                    chunk_files_after_first_run = [f for f in os.listdir(output_dir) if f.startswith(".chunk_")]
                    final_files_after_first_run = [f for f in os.listdir(output_dir) if f.endswith(".csv") and not f.startswith(".")]
                    self.assertEqual(len(chunk_files_after_first_run), 3, "Les 3 tranches réussies avant l'échec doivent avoir produit leur fichier de tranche")
                    self.assertEqual(final_files_after_first_run, [], "Aucun fichier final tant que la période n'est pas entièrement réussie")

                    # Lève la coupure : la reprise doit traiter UNIQUEMENT les tranches 3 et 4,
                    # jamais re-demander les tranches 0/1/2 déjà acquises.
                    from fake_rpos_server import FakeRposHandler
                    requests_before_resume = FakeRposHandler.request_count
                    FakeRposHandler.fail_after_page = None

                    run_module._sync_or_backfill(shop, date_start, now, "backfill")

                    requests_during_resume = FakeRposHandler.request_count - requests_before_resume
                    self.assertEqual(requests_during_resume, 2, "La reprise doit faire exactement 2 requêtes (tranches 3 et 4), pas 5")

                    # Une fois les 5 tranches réussies : UN SEUL fichier final, fusionné (demande
                    # explicite du 2026-11-17 : "a la fin je dois avoir un seul fichier").
                    final_files = [f for f in os.listdir(output_dir) if f.endswith(".csv") and not f.startswith(".")]
                    chunk_files_remaining = [f for f in os.listdir(output_dir) if f.startswith(".chunk_")]
                    self.assertEqual(len(final_files), 1, "Un seul fichier final par magasin")
                    self.assertEqual(chunk_files_remaining, [], "Les fichiers de tranche doivent être supprimés après fusion")
                    with open(os.path.join(output_dir, final_files[0]), newline="", encoding="utf-8") as f:
                        content = f.read()
                    self.assertEqual(content.count("EAN0"), 5, "Les 5 lignes (1 par tranche) doivent toutes être dans le fichier final")
                    self.assertEqual(sync_state.get_last_synced_until("412"), now)
                    self.assertIsNone(sync_state.get_chunk_progress(f"412:backfill:{date_start.isoformat()}:{now.isoformat()}"))
        finally:
            server.shutdown()

    def test_export_dest_failure_does_not_fail_the_chunk(self):
        # EXPORT_DEST_DIR pointe vers un chemin inexistant (partage SMB non monté, simulé) : la
        # copie échoue, mais la tranche RPOS elle-même doit rester un SUCCÈS (le CSV local existe
        # déjà) — jamais de retéléchargement RPOS à cause d'un souci de copie locale.
        server, base_url = start_fake_server(make_rows(3))
        try:
            with tempfile.TemporaryDirectory() as tmp:
                with self._isolated(tmp)[0], self._isolated(tmp)[1], \
                     mock.patch.dict(os.environ, {"EXPORT_DEST_DIR": "/chemin/inexistant/partage-non-monte"}):
                    shop = {
                        "pos_id": "posT", "shop_id": "1", "shop_reference": "035",
                        "base_url": base_url, "user": VALID_USER, "password": VALID_PASSWORD,
                    }
                    from datetime import date as date_cls
                    run_module.sync_shop(shop, forced_date=date_cls(2026, 11, 10))

                    # Le CSV local existe bien malgré l'échec de copie externe.
                    output_dir = os.path.join(tmp, "output")
                    files = [f for f in os.listdir(output_dir) if f.endswith(".csv")]
                    self.assertEqual(len(files), 1)
                    # Le statut de synchro reste "ok" : la copie externe n'est pas un critère
                    # d'échec de la synchro RPOS elle-même.
                    self.assertEqual(sync_state.get_failing_shops(), [])
        finally:
            server.shutdown()


if __name__ == "__main__":
    unittest.main()
