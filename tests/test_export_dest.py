"""Vérifie export_dest.py (copie des CSV produits vers une destination externe configurable via
EXPORT_DEST_DIR, ex: partage SMB monté manuellement sur le serveur — demande explicite du
2026-11-17 : "je vais les envoyer dans le dossier smb://... donc la destinaion doit etre
configurable dans le .env aussi je peux change a tout moment").
"""
import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import export_dest


class TestExportDest(unittest.TestCase):
    def test_not_configured_returns_none(self):
        with mock.patch.dict(os.environ, {"EXPORT_DEST_DIR": ""}):
            self.assertFalse(export_dest.is_configured())
            self.assertIsNone(export_dest.copy_to_destination("/tmp/whatever.csv"))

    def test_copies_file_to_configured_destination(self):
        with tempfile.TemporaryDirectory() as src_dir, tempfile.TemporaryDirectory() as dest_dir:
            src_file = os.path.join(src_dir, "035_statvente-lignes_articles_test.csv")
            with open(src_file, "w", encoding="utf-8") as f:
                f.write("EAN;Libellé produit\n1;A\n")

            with mock.patch.dict(os.environ, {"EXPORT_DEST_DIR": dest_dir}):
                self.assertTrue(export_dest.is_configured())
                result = export_dest.copy_to_destination(src_file)

            expected_dest = os.path.join(dest_dir, os.path.basename(src_file))
            self.assertEqual(result, expected_dest)
            self.assertTrue(os.path.exists(expected_dest))
            with open(expected_dest, encoding="utf-8") as f:
                self.assertEqual(f.read(), "EAN;Libellé produit\n1;A\n")
            # Le fichier source reste intact (copie, pas déplacement)
            self.assertTrue(os.path.exists(src_file))

    def test_destination_not_mounted_raises(self):
        # Chemin qui n'existe pas -> équivalent d'un partage SMB non monté sur ce serveur.
        with mock.patch.dict(os.environ, {"EXPORT_DEST_DIR": "/chemin/qui/n/existe/pas"}):
            with self.assertRaises(RuntimeError):
                export_dest.copy_to_destination("/tmp/whatever.csv")

    def test_dest_dir_re_read_at_each_call(self):
        # La destination doit pouvoir changer "à tout moment" sans redémarrer de processus
        # long-vivant -> jamais figée à l'import du module.
        with tempfile.TemporaryDirectory() as dest_a, tempfile.TemporaryDirectory() as dest_b:
            src_dir = tempfile.mkdtemp()
            try:
                src_file = os.path.join(src_dir, "test.csv")
                open(src_file, "w").close()

                with mock.patch.dict(os.environ, {"EXPORT_DEST_DIR": dest_a}):
                    export_dest.copy_to_destination(src_file)
                self.assertTrue(os.path.exists(os.path.join(dest_a, "test.csv")))

                with mock.patch.dict(os.environ, {"EXPORT_DEST_DIR": dest_b}):
                    export_dest.copy_to_destination(src_file)
                self.assertTrue(os.path.exists(os.path.join(dest_b, "test.csv")))
            finally:
                import shutil
                shutil.rmtree(src_dir, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
