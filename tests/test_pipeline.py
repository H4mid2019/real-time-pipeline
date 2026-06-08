"""Unit tests for the pure pieces of the pipeline (no Kafka/Redis/Postgres needed)."""
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from pipeline.schema import LogEvent
from producer.main import make_event
from worker.tasks import metric_delta


def _event(level="INFO", latency=100.0, when=None):
    return LogEvent(
        service="checkout",
        level=level,
        status_code=200,
        latency_ms=latency,
        message="ok",
        timestamp=when or datetime(2026, 6, 9, 12, 30, 45, tzinfo=UTC),
    )


def test_metric_delta_truncates_bucket_to_minute():
    delta = metric_delta(_event())
    assert delta["bucket"] == datetime(2026, 6, 9, 12, 30, 0, tzinfo=UTC)
    assert delta["total"] == 1


@pytest.mark.parametrize(
    "level,errors,warns",
    [("INFO", 0, 0), ("WARN", 0, 1), ("ERROR", 1, 0)],
)
def test_metric_delta_counts_by_level(level, errors, warns):
    delta = metric_delta(_event(level=level))
    assert delta["errors"] == errors
    assert delta["warns"] == warns


def test_metric_delta_carries_latency():
    delta = metric_delta(_event(latency=250.5))
    assert delta["sum_latency"] == 250.5


def test_log_event_rejects_bad_level():
    with pytest.raises(ValidationError):
        LogEvent(
            service="x", level="DEBUG", status_code=200,
            latency_ms=1, message="m", timestamp=datetime.now(UTC),
        )


def test_log_event_rejects_negative_latency():
    with pytest.raises(ValidationError):
        LogEvent(
            service="x", level="INFO", status_code=200,
            latency_ms=-5, message="m", timestamp=datetime.now(UTC),
        )


def test_make_event_is_valid_and_serializable():
    ev = make_event("payments", incident=False)
    assert ev.service == "payments"
    assert ev.level in {"INFO", "WARN", "ERROR"}
    assert ev.latency_ms >= 0
    # round-trips through JSON like it does over Kafka
    assert LogEvent.model_validate_json(ev.model_dump_json()).service == "payments"


def test_incident_raises_error_likelihood():
    normal = sum(make_event("payments", incident=False).is_error() for _ in range(2000))
    incident = sum(make_event("payments", incident=True).is_error() for _ in range(2000))
    assert incident > normal
