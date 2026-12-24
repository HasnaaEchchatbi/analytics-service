import os

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19093")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "analytics-service")
DATABASE_URL = os.getenv("DATABASE_URL",
                         "postgresql://postgres:msoa@localhost:5434/analytics")
REPLAY_KEY = os.getenv("REPLAY_KEY", "dev-replay-key")
DLQ_TOPIC = "analytics.dlq.v1"
TOPICS = [
    "auth.user-registered.v1", "catalogue-events", "inventory-events",
    "orders.events.v1", "payments.events.v1", "shipping.events.v1",
]
