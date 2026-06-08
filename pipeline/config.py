"""Configuration read from environment variables.

Defaults assume the services run on localhost. Docker Compose overrides them
per service.
"""
from __future__ import annotations

import os

# Kafka
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "logs")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "log-bridge")

# Redis (Celery broker/backend and live counters)
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
CELERY_BROKER_URL = os.getenv("CELERY_BROKER_URL", REDIS_URL)
CELERY_RESULT_BACKEND = os.getenv("CELERY_RESULT_BACKEND", "redis://localhost:6379/1")

# PostgreSQL
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql+psycopg2://pipeline:pipeline@localhost:5432/pipeline",
)

# Services that emit logs in the stream.
SERVICES = os.getenv(
    "SERVICES",
    "gateway,auth,search,checkout,payments,inventory",
).split(",")

# Events per second the producer emits.
PRODUCER_RATE = float(os.getenv("PRODUCER_RATE", "25"))

# Window in seconds for the live dashboard.
LIVE_WINDOW_SECONDS = int(os.getenv("LIVE_WINDOW_SECONDS", "60"))
