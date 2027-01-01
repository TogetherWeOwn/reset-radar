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
index_alerts = Path("migrations/0003_index_alerts.sql").read_text()
if sys.argv[1:] != ["--before-index-alerts"]:
    db.executescript(index_alerts)
for line in sys.stdin:
    queries = json.loads(line)
    if queries == "upgrade_index_alerts":
        db.executescript(index_alerts)
        print("[]", flush=True)
        continue
    with db:
        for query in queries:
            args = {str(i): value for i, value in enumerate(query["args"], 1)}
            rows = db.execute(query["sql"], args).fetchall()
    print(json.dumps([dict(row) for row in rows]), flush=True)
