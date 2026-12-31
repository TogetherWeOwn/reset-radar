"""Regression tests for the local SQLite migration harness."""
import shutil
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

    def test_each_later_migration_preserves_outbox_on_failure_and_retry(self):
        migrations = sorted(Path("migrations").glob("*.sql"))
        for version, migration in enumerate(migrations[2:], start=3):
            with self.subTest(migration=migration.name):
                self.check_upgrade(migrations[:version])

    def check_upgrade(self, migrations):
        version = len(migrations)
        migration = migrations[-1]
        harness = Path("tests/sqlite.py").resolve()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "radar.db"
            scripts = root / "migrations"
            scripts.mkdir()
            for prior in migrations[:-1]:
                shutil.copyfile(prior, scripts / prior.name)

            def upgrade(check=True):
                return subprocess.run(
                    [sys.executable, harness, path],
                    cwd=root, input=b"", capture_output=True, check=check,
                )

            def assert_persisted(expected_version):
                with closing(sqlite3.connect(path)) as db:
                    actual = db.execute("PRAGMA user_version").fetchone()
                    self.assertEqual(actual, (expected_version,))
                    rows = db.execute(
                        "SELECT event_id, attempts, due_at, outcome FROM outbox"
                    )
                    self.assertEqual(rows.fetchall(), [("e", 2, 600, None)])

            upgrade()
            with closing(sqlite3.connect(path)) as db:
                db.executescript("""
                    PRAGMA foreign_keys = ON;
                    INSERT INTO events VALUES (1, 'e', 'codex', 'weekly', 1, '{}');
                    INSERT INTO outbox VALUES ('e', 2, 600, NULL);
                """)
            assert_persisted(version - 1)
            before = path.read_bytes()

            # Fail after the real DDL and a write to the pending delivery queue.
            target = scripts / migration.name
            target.write_text(migration.read_text() + """
                DELETE FROM outbox;
                SELECT * FROM injected_migration_failure;
            """)
            failed = upgrade(check=False)
            self.assertNotEqual(failed.returncode, 0)
            self.assertIn(b"no such table: injected_migration_failure", failed.stderr)
            assert_persisted(version - 1)
            self.assertEqual(path.read_bytes(), before)

            shutil.copyfile(migration, target)
            upgrade()
            assert_persisted(version)
            upgraded = path.read_bytes()
            upgrade()
            assert_persisted(version)
            self.assertEqual(path.read_bytes(), upgraded)
