import json
import sqlite3
from contextlib import contextmanager

from app import config


@contextmanager
def connect():
    con = sqlite3.connect(config.DB_PATH, timeout=10)
    con.row_factory = sqlite3.Row
    try:
        with con:  # commit automatique, rollback en cas d'erreur
            yield con
    finally:
        con.close()


def init():
    with connect() as con:
        con.execute("""CREATE TABLE IF NOT EXISTS events (
            event_key TEXT PRIMARY KEY, topic TEXT, event_type TEXT,
            occurred_at TEXT, data TEXT,
            received_at TEXT DEFAULT CURRENT_TIMESTAMP)""")


def save(e):
    with connect() as con:  # INSERT OR IGNORE = consommation idempotente
        con.execute(
            "INSERT OR IGNORE INTO events(event_key,topic,event_type,occurred_at,data)"
            " VALUES (:event_key,:topic,:event_type,:occurred_at,:data)",
            {**e, "data": json.dumps(e["data"])})


def clear():
    with connect() as con:
        con.execute("DELETE FROM events")


def list_events(event_type=None, topic=None, limit=50):
    with connect() as con:
        rows = con.execute(
            "SELECT * FROM events WHERE (? IS NULL OR event_type=?)"
            " AND (? IS NULL OR topic=?) ORDER BY rowid DESC LIMIT ?",
            (event_type, event_type, topic, topic, limit)).fetchall()
    return [{**dict(r), "data": json.loads(r["data"])} for r in rows]


def summary():
    with connect() as con:
        def counts(col):
            sql = f"SELECT {col}, COUNT(*) FROM events GROUP BY {col}"
            return dict(con.execute(sql).fetchall())

        # CA = commandes ayant un paiement réussi et non annulées
        revenue = con.execute("""
            WITH o AS (
              SELECT json_extract(data,'$.order_id') id,
                     MAX(json_extract(data,'$.total')) total,
                     MAX(json_extract(data,'$.currency')) currency
              FROM events WHERE event_type='OrderCreated' GROUP BY id)
            SELECT currency, ROUND(SUM(total),2) FROM o
            WHERE id IN (SELECT json_extract(data,'$.order_id') FROM events
                         WHERE event_type='PaymentCompleted')
              AND id NOT IN (SELECT json_extract(data,'$.order_id') FROM events
                             WHERE event_type='OrderCancelled')
            GROUP BY currency""").fetchall()
        return {
            "total_events": con.execute("SELECT COUNT(*) FROM events").fetchone()[0],
            "by_type": counts("event_type"),
            "by_topic": counts("topic"),
            "revenue": {c or "UNKNOWN": v for c, v in revenue},
        }
