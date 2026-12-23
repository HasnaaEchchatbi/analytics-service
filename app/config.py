import os

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19093")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "analytics-service")
DB_PATH = os.getenv("ANALYTICS_DB", "analytics.db")
REPLAY_KEY = os.getenv("REPLAY_KEY", "dev-replay-key")
DLQ_TOPIC = "analytics.dlq.v1"
TOPICS = [
    "auth.user-registered.v1", "catalogue-events", "inventory-events",
    "orders.events.v1", "payments.events.v1", "shipping.events.v1",
]
