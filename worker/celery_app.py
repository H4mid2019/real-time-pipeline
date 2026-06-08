"""Celery application instance.

Broker and result backend are Redis. Tasks live in worker.tasks and are loaded
via include so the worker and the consumer share the same registered task.
"""
from __future__ import annotations

from celery import Celery

from pipeline import config

app = Celery(
    "pipeline",
    broker=config.CELERY_BROKER_URL,
    backend=config.CELERY_RESULT_BACKEND,
    include=["worker.tasks"],
)

app.conf.update(
    task_default_queue="logs",
    task_acks_late=True,
    worker_prefetch_multiplier=4,
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    result_expires=3600,
    timezone="UTC",
    enable_utc=True,
)
