"""Run each batch in one transaction on a private SQLite database."""
import json
import sqlite3
import sys
from pathlib import Path

db = sqlite3.connect(sys.argv[1] if len(sys.argv) > 1 else ":memory:")
db.row_factory = sqlite3.Row
db.execute("PRAGMA foreign_keys = ON")
version = db.execute("PRAGMA user_version").fetchone()[0]
migrations = sorted(Path("migrations").glob("*.sql"))
limit = int(sys.argv[2]) if len(sys.argv) > 2 else len(migrations)
for number, migration in enumerate(migrations[:limit], 1):
    if number > version:
        with db:
            # executescript commits any pending transaction, so begin inside it.
            db.executescript("BEGIN;\n" + migration.read_text())
            db.execute(f"PRAGMA user_version = {number}")
for line in sys.stdin:
    with db:
        for query in json.loads(line):
            args = {str(i): value for i, value in enumerate(query["args"], 1)}
            rows = db.execute(query["sql"], args).fetchall()
    print(json.dumps([dict(row) for row in rows]), flush=True)
