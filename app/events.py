import json

# Liste blanche : aucune donnée personnelle (email, adresse, token) n'est stockée
ALLOWED = {"user_id", "order_id", "payment_id", "shipment_id", "productId",
           "productName", "price", "total", "currency", "status"}


def normalize(topic, partition, offset, timestamp, raw):
    """Accepte l'enveloppe {event_type, data} et le format plat du Catalogue."""
    body = json.loads(raw.decode("utf-8"))
    if not isinstance(body, dict):
        raise ValueError("le message n'est pas un objet JSON")
    event_type = body.get("event_type") or body.get("eventType")
    if not isinstance(event_type, str) or not event_type:
        raise ValueError("type d'événement manquant")
    data = body.get("data", body)
    if not isinstance(data, dict):
        raise ValueError("'data' doit être un objet")
    return {
        # sans event_id : la position Kafka reste identique lors d'un replay
        "event_key": str(body.get("event_id") or f"{topic}:{partition}:{offset}:{timestamp}"),
        "topic": topic,
        "event_type": event_type,
        "occurred_at": body.get("occurred_at"),
        "data": {k: v for k, v in data.items() if k in ALLOWED},
    }
