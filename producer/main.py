"""Log producer.

Writes structured log events to a Kafka topic at a configurable rate. Each
service has its own baseline error and latency profile. A service occasionally
enters a short "incident" window where its error rate goes up.
"""
from __future__ import annotations

import random
import signal
import sys
import time
from datetime import UTC, datetime

from confluent_kafka import Producer

from pipeline import config
from pipeline.schema import LogEvent

# Per-service baseline behaviour: (base_error_rate, base_latency_ms).
PROFILES = {
    "gateway": (0.02, 35),
    "auth": (0.03, 60),
    "search": (0.04, 120),
    "checkout": (0.05, 90),
    "payments": (0.06, 150),
    "inventory": (0.03, 70),
}

OK_CODES = [200, 200, 200, 201, 204, 302]
WARN_CODES = [400, 401, 404, 429]
ERROR_CODES = [500, 502, 503, 504]

MESSAGES_OK = ["request completed", "served from cache", "ok"]
MESSAGES_WARN = ["slow downstream", "rate limited", "validation failed", "not found"]
MESSAGES_ERROR = [
    "unhandled exception",
    "downstream timeout",
    "db connection refused",
    "5xx from upstream",
]

_running = True


def _stop(*_a) -> None:
    global _running
    _running = False


def make_event(service: str, incident: bool) -> LogEvent:
    base_err, base_lat = PROFILES.get(service, (0.03, 80))
    err_rate = min(0.6, base_err * (8 if incident else 1))

    roll = random.random()
    if roll < err_rate:
        level, codes, msgs, lat_mult = "ERROR", ERROR_CODES, MESSAGES_ERROR, 2.5
    elif roll < err_rate + 0.10:
        level, codes, msgs, lat_mult = "WARN", WARN_CODES, MESSAGES_WARN, 1.6
    else:
        level, codes, msgs, lat_mult = "INFO", OK_CODES, MESSAGES_OK, 1.0

    latency = max(1.0, random.gauss(base_lat * lat_mult, base_lat * 0.3))
    return LogEvent(
        service=service,
        level=level,
        status_code=random.choice(codes),
        latency_ms=round(latency, 1),
        message=random.choice(msgs),
        timestamp=datetime.now(UTC),
    )


def main() -> None:
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    producer = Producer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "client.id": "log-producer",
            "linger.ms": 50,
        }
    )

    services = [s for s in config.SERVICES if s]
    interval = 1.0 / config.PRODUCER_RATE if config.PRODUCER_RATE > 0 else 0.04
    # Each service independently has a small chance per second of an incident.
    incident_until = {s: 0.0 for s in services}

    print(
        f"[producer] -> {config.KAFKA_BOOTSTRAP} topic={config.KAFKA_TOPIC} "
        f"rate={config.PRODUCER_RATE}/s services={services}",
        flush=True,
    )

    sent = 0
    while _running:
        now = time.time()
        service = random.choice(services)

        if now > incident_until[service] and random.random() < 0.002:
            incident_until[service] = now + random.uniform(8, 20)
            print(f"[producer] !! incident started on '{service}'", flush=True)

        event = make_event(service, incident=now < incident_until[service])
        producer.produce(
            config.KAFKA_TOPIC,
            key=service,
            value=event.model_dump_json(),
        )
        producer.poll(0)
        sent += 1
        if sent % 200 == 0:
            print(f"[producer] sent={sent}", flush=True)
        time.sleep(interval)

    producer.flush(5)
    print(f"[producer] stopped. total sent={sent}", flush=True)


if __name__ == "__main__":
    sys.exit(main())
