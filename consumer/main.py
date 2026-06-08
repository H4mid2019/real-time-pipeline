"""Kafka to Celery bridge.

Reads from the Kafka topic and enqueues one Celery task per event. Offsets are
committed only after the task is enqueued, so a crash re-delivers in-flight
messages (at-least-once).
"""
from __future__ import annotations

import json
import signal
import sys

from confluent_kafka import Consumer, KafkaError, KafkaException

from pipeline import config
from worker.tasks import process_log_event

_running = True


def _stop(*_a) -> None:
    global _running
    _running = False


def main() -> None:
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    consumer = Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "group.id": config.KAFKA_CONSUMER_GROUP,
            "auto.offset.reset": "latest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([config.KAFKA_TOPIC])
    print(
        f"[consumer] <- {config.KAFKA_BOOTSTRAP} topic={config.KAFKA_TOPIC} "
        f"group={config.KAFKA_CONSUMER_GROUP}",
        flush=True,
    )

    dispatched = 0
    try:
        while _running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaException(msg.error())

            try:
                payload = json.loads(msg.value())
            except (ValueError, TypeError) as exc:
                print(f"[consumer] dropping malformed message: {exc}", flush=True)
                consumer.commit(msg, asynchronous=False)
                continue

            # Hand off to a Celery worker; commit the offset once enqueued.
            process_log_event.delay(payload)
            consumer.commit(msg, asynchronous=False)

            dispatched += 1
            if dispatched % 200 == 0:
                print(f"[consumer] dispatched={dispatched}", flush=True)
    finally:
        consumer.close()
        print(f"[consumer] stopped. total dispatched={dispatched}", flush=True)


if __name__ == "__main__":
    sys.exit(main())
