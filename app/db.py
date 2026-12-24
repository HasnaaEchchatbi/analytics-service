from contextlib import contextmanager

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from app import config


@contextmanager
def connect():
    # "with" : commit automatique, rollback en cas d'erreur, puis fermeture
    with psycopg.connect(config.DATABASE_URL, row_factory=dict_row, connect_timeout=10) as con:
        yield con


def init():
    with connect() as con:
        con.execute("SELECT pg_advisory_xact_lock(1)")  # plusieurs replicas au demarrage
        con.execute("""CREATE TABLE IF NOT EXISTS events (
            seq BIGSERIAL, event_key TEXT PRIMARY KEY, topic TEXT, event_type TEXT,
            occurred_at TEXT, data JSONB,
            received_at TIMESTAMPTZ DEFAULT now())""")


def save(e):
    with connect() as con:  # ON CONFLICT = consommation idempotente
        con.execute(
            "INSERT INTO events(event_key,topic,event_type,occurred_at,data)"
            " VALUES (%(event_key)s,%(topic)s,%(event_type)s,%(occurred_at)s,%(data)s)"
            " ON CONFLICT (event_key) DO NOTHING",
            {**e, "data": Jsonb(e["data"])})


def clear():
    with connect() as con:
        con.execute("DELETE FROM events")


def list_events(event_type=None, topic=None, limit=50):
    with connect() as con:
        return con.execute(
            "SELECT event_key,topic,event_type,occurred_at,data,received_at FROM events"
            " WHERE (%(t)s::text IS NULL OR event_type=%(t)s)"
            " AND (%(p)s::text IS NULL OR topic=%(p)s) ORDER BY seq DESC LIMIT %(n)s",
            {"t": event_type, "p": topic, "n": limit}).fetchall()


def summary():
    with connect() as con:
        def counts(col):
            sql = f"SELECT {col} AS k, COUNT(*) AS n FROM events GROUP BY {col}"
            return {r["k"]: r["n"] for r in con.execute(sql)}

        # CA = commandes ayant un paiement reussi et non annulees
        revenue = con.execute("""
            WITH o AS (
              SELECT data->>'order_id' AS id,
                     MAX((data->>'total')::numeric) AS total,
                     MAX(data->>'currency') AS currency
              FROM events WHERE event_type='OrderCreated' GROUP BY 1)
            SELECT currency, ROUND(SUM(total),2)::float AS total FROM o
            WHERE id IN (SELECT data->>'order_id' FROM events
                         WHERE event_type='PaymentCompleted')
              AND id NOT IN (SELECT data->>'order_id' FROM events
                             WHERE event_type='OrderCancelled'
                               AND data->>'order_id' IS NOT NULL)
            GROUP BY currency""").fetchall()
        return {
            "total_events": con.execute("SELECT COUNT(*) AS n FROM events").fetchone()["n"],
            "by_type": counts("event_type"),
            "by_topic": counts("topic"),
            "revenue": {r["currency"] or "UNKNOWN": r["total"] for r in revenue},
        }
