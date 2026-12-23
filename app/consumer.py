import json
import logging
import threading
import time

from confluent_kafka import Consumer, Producer, TopicPartition

from app import config, db
from app.events import normalize

log = logging.getLogger("analytics")


class AnalyticsConsumer(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self.stopping = threading.Event()
        self.replay_requested = threading.Event()
        self.assigned = False

    def run(self):
        consumer = Consumer({
            "bootstrap.servers": config.BOOTSTRAP,
            "group.id": config.GROUP_ID,        # groupe propre à Analytics
            "auto.offset.reset": "earliest",    # lit aussi l'historique
            "enable.auto.commit": False,        # commit après écriture en base
        })
        dlq = Producer({"bootstrap.servers": config.BOOTSTRAP})
        consumer.subscribe(config.TOPICS)
        try:
            while not self.stopping.is_set():
                msg = consumer.poll(0.5)
                self.assigned = bool(consumer.assignment())
                if msg is not None and msg.error():
                    log.warning("Kafka : %s", msg.error())
                    msg = None
                try:
                    if self.replay_requested.is_set() and self.assigned:
                        # le message déjà lu sera relu après le retour au début
                        self._rewind(consumer)
                    elif msg is not None:
                        self._handle(msg, dlq)
                        consumer.commit(message=msg, asynchronous=False)
                except Exception:
                    log.exception("Échec du traitement, nouvel essai")
                    if msg is not None:
                        try:
                            consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
                        except Exception:
                            log.exception("seek impossible")
                    time.sleep(2)
        finally:
            consumer.close()

    def _handle(self, msg, dlq):
        try:
            event = normalize(msg.topic(), msg.partition(), msg.offset(),
                              msg.timestamp()[1], msg.value() or b"")
        except ValueError as error:  # message invalide -> Dead Letter Queue
            dlq.produce(config.DLQ_TOPIC, value=json.dumps({
                "topic": msg.topic(), "partition": msg.partition(),
                "offset": msg.offset(), "error": str(error)}).encode())
            if dlq.flush(10):
                raise RuntimeError("DLQ indisponible")
            return
        db.save(event)

    def _rewind(self, consumer):
        start = []
        for tp in consumer.assignment():
            low, _ = consumer.get_watermark_offsets(tp, timeout=10)
            start.append(TopicPartition(tp.topic, tp.partition, low))
        consumer.commit(offsets=start, asynchronous=False)  # résiste à un redémarrage
        db.clear()
        for tp in start:
            consumer.seek(tp)
        self.replay_requested.clear()
        log.info("Replay démarré")
