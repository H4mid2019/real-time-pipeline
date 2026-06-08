"""Celery tasks: turn a raw log event into durable + live aggregates."""
from __future__ import annotations

from sqlalchemy.dialects.postgresql import insert

from pipeline.db import LogMetric, SessionLocal, init_db
from pipeline.metrics import record_live
from pipeline.schema import LogEvent
from worker.celery_app import app

# Ensure the schema exists once per worker process (idempotent).
_db_ready = False


def _ensure_db() -> None:
    global _db_ready
    if not _db_ready:
        init_db()
        _db_ready = True


def metric_delta(event: LogEvent) -> dict:
    """The per-event contribution to its minute bucket.

    No side effects, so it can be tested without Postgres or Redis.
    """
    return {
        "service": event.service,
        "bucket": event.timestamp.replace(second=0, microsecond=0),
        "total": 1,
        "errors": 1 if event.is_error() else 0,
        "warns": 1 if event.is_warn() else 0,
        "sum_latency": event.latency_ms,
    }


@app.task(name="process_log_event", bind=True, max_retries=3, default_retry_delay=2)
def process_log_event(self, payload: dict):
    """Validate, upsert the minute rollup in Postgres, bump Redis live counters."""
    try:
        event = LogEvent(**payload)
        delta = metric_delta(event)

        stmt = insert(LogMetric).values(**delta)
        stmt = stmt.on_conflict_do_update(
            constraint="uq_service_bucket",
            set_={
                "total": LogMetric.total + stmt.excluded.total,
                "errors": LogMetric.errors + stmt.excluded.errors,
                "warns": LogMetric.warns + stmt.excluded.warns,
                "sum_latency": LogMetric.sum_latency + stmt.excluded.sum_latency,
            },
        )

        _ensure_db()
        with SessionLocal() as session:
            session.execute(stmt)
            session.commit()

        record_live(event.service, event.is_error(), event.is_warn(), event.latency_ms)
        return {"service": event.service, "bucket": delta["bucket"].isoformat()}
    except Exception as exc:  # noqa: BLE001 - retry transient DB/Redis errors
        raise self.retry(exc=exc) from exc
