import json, os, tempfile, time, unittest

from confluent_kafka import Consumer, Producer

from app import config, db
from app.consumer import AnalyticsConsumer


def wait(condition, timeout=30):
    end = time.time() + timeout
    while time.time() < end:
        if condition():
            return True
        time.sleep(0.2)
    return False


class AnalyticsTest(unittest.TestCase):
    def test_consume_dedup_dlq_replay(self):
        mock = Producer({"test.mock.num.brokers": 1})  # broker Kafka simulé
        broker = next(iter(mock.list_topics(timeout=10).brokers.values()))
        config.BOOTSTRAP = f"{broker.host}:{broker.port}"
        config.DB_PATH = os.path.join(tempfile.mkdtemp(), "t.db")

        def send(topic, body):
            mock.produce(topic, body if isinstance(body, bytes) else json.dumps(body).encode())
            self.assertEqual(mock.flush(10), 0)

        # publiés AVANT le démarrage d'Analytics
        order = {"event_id": "o1", "event_type": "OrderCreated",
                 "data": {"order_id": "1", "total": 100, "currency": "MAD", "email": "x@y.z"}}
        send("orders.events.v1", order)
        send("orders.events.v1", order)  # doublon
        send("payments.events.v1", {"event_id": "p1", "event_type": "PaymentCompleted", "data": {"order_id": "1"}})
        send("catalogue-events", {"eventType": "ProductCreated", "productId": 1, "price": 9})
        send("catalogue-events", b"pas du json")

        db.init()
        worker = AnalyticsConsumer()
        worker.start()
        try:
            self.assertTrue(wait(lambda: db.summary()["total_events"] == 3))
            self.assertEqual(db.summary()["revenue"], {"MAD": 100})
            self.assertNotIn("email", db.list_events("OrderCreated")[0]["data"])

            spy = Consumer({"bootstrap.servers": config.BOOTSTRAP, "group.id": "spy",
                            "auto.offset.reset": "earliest"})
            spy.subscribe([config.DLQ_TOPIC])
            found = []
            self.assertTrue(wait(lambda: (m := spy.poll(0.5)) is not None and not m.error() and not found.append(m)))
            spy.close()

            before = db.summary()
            with db.connect() as con:
                con.execute("DELETE FROM events")  # perte des données simulée
            worker.replay_requested.set()
            self.assertTrue(wait(lambda: not worker.replay_requested.is_set() and db.summary() == before))
        finally:
            worker.stopping.set()
            worker.join(10)


if __name__ == "__main__":
    unittest.main()
