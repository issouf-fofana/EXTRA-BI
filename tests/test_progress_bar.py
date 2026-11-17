"""Vérifie progress_bar.py (barre de progression en terminal — demande explicite du
2026-11-17 : "je veux un truc ou je vois la barre de progression"). Les tests forcent
is_interactive() à True via mock, puisque les tests tournent sans vrai TTY.
"""
import io
import os
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import progress_bar


class TestProgressBar(unittest.TestCase):
    def test_non_interactive_renders_nothing(self):
        buf = io.StringIO()
        with mock.patch.object(progress_bar, "is_interactive", return_value=False), \
             mock.patch("sys.stdout", buf):
            progress_bar.render(50, 100, "test ")
            progress_bar.finish()
        self.assertEqual(buf.getvalue(), "")

    def test_renders_bar_with_percentage(self):
        buf = io.StringIO()
        with mock.patch.object(progress_bar, "is_interactive", return_value=True), \
             mock.patch("sys.stdout", buf):
            progress_bar.render(50, 100, "[035] ")
        output = buf.getvalue()
        self.assertIn("50%", output)
        self.assertIn("(50/100)", output)
        self.assertIn("[035]", output)
        self.assertTrue(output.startswith("\r"))

    def test_full_bar_at_100_percent(self):
        buf = io.StringIO()
        with mock.patch.object(progress_bar, "is_interactive", return_value=True), \
             mock.patch("sys.stdout", buf):
            progress_bar.render(100, 100)
        self.assertIn("100%", buf.getvalue())
        self.assertNotIn("░", buf.getvalue())  # barre entièrement remplie

    def test_never_exceeds_100_percent(self):
        # current > total (cas limite, ex: léger désaccord RPOS avant réconciliation finale)
        buf = io.StringIO()
        with mock.patch.object(progress_bar, "is_interactive", return_value=True), \
             mock.patch("sys.stdout", buf):
            progress_bar.render(150, 100)
        self.assertIn("100%", buf.getvalue())

    def test_unknown_total_shows_raw_counter(self):
        buf = io.StringIO()
        with mock.patch.object(progress_bar, "is_interactive", return_value=True), \
             mock.patch("sys.stdout", buf):
            progress_bar.render(250, None)
        output = buf.getvalue()
        self.assertIn("250", output)
        self.assertNotIn("%", output)

    def test_finish_writes_newline_only_if_interactive(self):
        buf = io.StringIO()
        with mock.patch.object(progress_bar, "is_interactive", return_value=True), \
             mock.patch("sys.stdout", buf):
            progress_bar.finish()
        self.assertEqual(buf.getvalue(), "\n")


if __name__ == "__main__":
    unittest.main()
