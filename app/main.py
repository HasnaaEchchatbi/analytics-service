import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Header, HTTPException, Query

from app import config, db
from app.consumer import AnalyticsConsumer

logging.basicConfig(level=logging.INFO)
worker = None


@asynccontextmanager
async def lifespan(app):
    global worker
    db.init()
    worker = AnalyticsConsumer()
    worker.start()
    yield
    worker.stopping.set()
    worker.join(10)


app = FastAPI(title="Analytics Service", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "UP" if worker.is_alive() else "DOWN",
            "kafka_assigned": worker.assigned}


@app.get("/api/analytics/summary")
def summary():
    return db.summary()


@app.get("/api/analytics/events")
def events(event_type: str | None = None, topic: str | None = None,
           limit: int = Query(50, ge=1, le=500)):
    return db.list_events(event_type, topic, limit)


@app.post("/api/analytics/replay", status_code=202)
def replay(x_admin_key: str = Header(default="")):
    if x_admin_key != config.REPLAY_KEY:
        raise HTTPException(403, "Clé admin invalide")
    if not worker.assigned:
        raise HTTPException(409, "Consumer pas encore connecté à Kafka")
    worker.replay_requested.set()
    return {"message": "Replay demandé"}
