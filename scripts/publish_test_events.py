"""Publie des données de DÉMONSTRATION (les producteurs réels manquent encore)."""
import json
import os

from confluent_kafka import Producer

p = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19093")})


def send(topic, event_id, event_type, **data):
    body = {"event_id": event_id, "event_type": event_type, "data": data}
    p.produce(topic, json.dumps(body).encode())


send("orders.events.v1", "demo-o1", "OrderCreated", order_id="demo-1", total=249.0, currency="MAD")
send("payments.events.v1", "demo-p1", "PaymentCompleted", order_id="demo-1", status="SUCCESS")
send("shipping.events.v1", "demo-s1", "ShipmentDelivered", order_id="demo-1", status="DELIVERED")
left = p.flush(10)
print("OK : 3 événements envoyés" if not left else f"ÉCHEC : {left} non envoyés")
