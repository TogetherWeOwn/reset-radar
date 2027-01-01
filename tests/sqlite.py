"""Run each batch in one transaction on a private SQLite database."""
import json
import sqlite3
import sys
from pathlib import Path

db = sqlite3.connect(":memory:")
db.row_factory = sqlite3.Row
db.execute("PRAGMA foreign_keys = ON")
db.executescript(Path("migrations/0001_radar.sql").read_text())
db.executescript(Path("migrations/0002_index.sql").read_text())
db.executescript(Path("migrations/0003_index_alerts.sql").read_text())
for line in sys.stdin:
    with db:
        for query in json.loads(line):
            args = {str(i): value for i, value in enumerate(query["args"], 1)}
            rows = db.execute(query["sql"], args).fetchall()
    print(json.dumps([dict(row) for row in rows]), flush=True)
