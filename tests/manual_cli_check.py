"""Vérification manuelle du vrai point d'entrée CLI (python src/run.py sync), en sous-processus,
contre un faux serveur RPOS démarré dans ce même process. Pas un test unittest — script à lancer
une fois pour vérifier que le CLI tel qu'un utilisateur l'exécuterait fonctionne de bout en bout.
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(__file__))
from fake_rpos_server import start_fake_server, VALID_USER, VALID_PASSWORD

BASE_DIR = os.path.join(os.path.dirname(__file__), "..")

rows = [
    {"ean": f"EAN{i}", "label_1": "TEST", "quantity": "1", "total_excl_tax": "10",
     "total_incl_tax": "12", "date": "2026-11-17T10:00:00"}
    for i in range(3)
]
shops = [{"id": "uuid-test-001", "reference": "TEST", "name": "Magasin de test"}]
server, base_url = start_fake_server(rows, shops=shops)
print("Faux serveur RPOS démarré sur", base_url)

with tempfile.TemporaryDirectory() as tmp:
    shops_json = os.path.join(BASE_DIR, "shops.json")
    backup = shops_json + ".bak" if os.path.exists(shops_json) else None
    if backup:
        shutil.move(shops_json, backup)

    output_dir = os.path.join(tmp, "output")
    try:
        with open(shops_json, "w", encoding="utf-8") as f:
            json.dump([{
                "pos_id": "posTest", "shop_reference": "TEST", "base_url": base_url,
            }], f)

        env = {
            **os.environ,
            "OUTPUT_DIR": output_dir,
            "SYNC_STATE_FILE": os.path.join(tmp, "sync_state.json"),
            "SHOP_ID_CACHE_FILE": os.path.join(tmp, "shop_id_cache.json"),
            "RPOS_USER": VALID_USER,
            "RPOS_PASSWORD": VALID_PASSWORD,
        }
        result = subprocess.run(
            [sys.executable, os.path.join(BASE_DIR, "src", "run.py"), "sync"],
            cwd=BASE_DIR, env=env, capture_output=True, text=True, timeout=30,
        )
        print("--- stdout ---")
        print(result.stdout)
        print("--- stderr ---")
        print(result.stderr)
        print("--- exit code ---", result.returncode)

        files = os.listdir(output_dir) if os.path.exists(output_dir) else []
        print("Fichiers produits :", files)
        assert result.returncode == 0, "Le CLI a échoué"
        # Le 1er lancement de sync couvre hier complet + aujourd'hui jusqu'à maintenant -> 1 ou 2
        # fichiers (2 si la fenêtre traverse la frontière hier/aujourd'hui, ce qui est presque
        # toujours le cas en pratique).
        assert len(files) >= 1, f"Attendu au moins 1 fichier, trouvé {len(files)}"
        all_content = ""
        for fname in files:
            with open(os.path.join(output_dir, fname), encoding="utf-8") as f:
                all_content += f.read()
        assert "EAN0" in all_content and "EAN2" in all_content, "Lignes manquantes dans les CSV produits"
        print("\n✅ Vérification CLI bout en bout : OK")
    finally:
        os.remove(shops_json)
        if backup:
            shutil.move(backup, shops_json)
        server.shutdown()
