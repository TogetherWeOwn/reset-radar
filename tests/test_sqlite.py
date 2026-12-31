"""Regression tests for the local SQLite migration harness."""
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path


class MigrationTest(unittest.TestCase):
    def test_failed_upgrade_rolls_back_and_can_be_retried(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "radar.db"
            harness = [sys.executable, "tests/sqlite.py", path]
            subprocess.run([*harness, "2"], input=b"", check=True)
            with closing(sqlite3.connect(path)) as db:
                db.executescript("""
                    INSERT INTO events VALUES (1, 'e', 'codex', 'weekly', 1, '{}');
                    INSERT INTO reports VALUES ('r', 'codex', 1, 0, 1, 'e');
                    CREATE VIEW weekly_sources AS SELECT 1;
                """)
                self.assertEqual(db.execute("PRAGMA user_version").fetchone(), (2,))
            before = path.read_bytes()

            upgrade = [*harness, "3"]
            failed = subprocess.run(upgrade, input=b"", capture_output=True)
            self.assertNotEqual(failed.returncode, 0)
            self.assertIn(b"view weekly_sources already exists", failed.stderr)
            with closing(sqlite3.connect(path)) as db:
                self.assertEqual(db.execute("PRAGMA user_version").fetchone(), (2,))
                self.assertEqual(path.read_bytes(), before)
                db.execute("DROP VIEW weekly_sources")

            subprocess.run(upgrade, input=b"", check=True)
            with closing(sqlite3.connect(path)) as db:
                self.assertEqual(db.execute("PRAGMA user_version").fetchone(), (3,))
                rows = db.execute("SELECT series, topic FROM reports").fetchall()
                self.assertEqual(rows, [("r", "weekly")])
            upgraded = path.read_bytes()
            subprocess.run(upgrade, input=b"", check=True)
            self.assertEqual(path.read_bytes(), upgraded)
