"""Copie les evenements de l'ancienne base SQLite vers PostgreSQL."""
import json
import sqlite3
import sys

from psycopg.types.json import Jsonb

from app import db

source = sqlite3.connect(sys.argv[1])
rows = source.execute("SELECT event_key,topic,event_type,occurred_at,data,received_at"
                      " FROM events ORDER BY rowid").fetchall()
db.init()
with db.connect() as con:  # une seule transaction : tout ou rien
    for key, topic, kind, occurred, data, received in rows:
        con.execute(
            "INSERT INTO events(event_key,topic,event_type,occurred_at,data,received_at)"
            " VALUES (%s,%s,%s,%s,%s,%s::timestamp AT TIME ZONE 'UTC')"
            " ON CONFLICT (event_key) DO NOTHING",
            (key, topic, kind, occurred, Jsonb(json.loads(data)), received))
    total = con.execute("SELECT COUNT(*) AS n FROM events").fetchone()["n"]
print(f"SQLite : {len(rows)} lignes - PostgreSQL : {total} lignes")
