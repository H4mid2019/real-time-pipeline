"""Redis counters for the live dashboard view.

Postgres holds the durable per-minute rollups. For the live view, this keeps one
Redis hash per wall-clock second (live:{epoch}) with a short TTL; the dashboard
sums the last LIVE_WINDOW_SECONDS of them to get throughput and error rate.
"""
from __future__ import annotations

import time

import redis

from pipeline import config

_r = redis.Redis.from_url(config.REDIS_URL, decode_responses=True)

WINDOW = config.LIVE_WINDOW_SECONDS


def record_live(service: str, is_error: bool, is_warn: bool, latency_ms: float) -> None:
    """Increment this-second counters for a processed event."""
    sec = int(time.time())
    key = f"live:{sec}"
    pipe = _r.pipeline()
    pipe.hincrby(key, f"{service}:total", 1)
    if is_error:
        pipe.hincrby(key, f"{service}:errors", 1)
    if is_warn:
        pipe.hincrby(key, f"{service}:warns", 1)
    pipe.hincrbyfloat(key, f"{service}:latency", latency_ms)
    pipe.expire(key, WINDOW + 10)
    pipe.execute()


def live_snapshot() -> dict:
    """Aggregate the last WINDOW seconds into a dashboard-friendly payload."""
    now = int(time.time())
    keys = [f"live:{now - i}" for i in range(WINDOW)]

    pipe = _r.pipeline()
    for k in keys:
        pipe.hgetall(k)
    rows = pipe.execute()

    per_service: dict[str, dict[str, float]] = {}
    for row in rows:
        for field, value in row.items():
            service, metric = field.rsplit(":", 1)
            bucket = per_service.setdefault(
                service, {"total": 0.0, "errors": 0.0, "warns": 0.0, "latency": 0.0}
            )
            bucket[metric] += float(value)

    services = []
    tot_total = tot_errors = tot_warns = tot_latency = 0.0
    for service, b in sorted(per_service.items()):
        total = b["total"]
        services.append(
            {
                "service": service,
                "total": int(total),
                "errors": int(b["errors"]),
                "warns": int(b["warns"]),
                "error_rate": round(b["errors"] / total, 4) if total else 0.0,
                "avg_latency_ms": round(b["latency"] / total, 1) if total else 0.0,
            }
        )
        tot_total += total
        tot_errors += b["errors"]
        tot_warns += b["warns"]
        tot_latency += b["latency"]

    return {
        "window_seconds": WINDOW,
        "events_per_sec": round(tot_total / WINDOW, 1),
        "total": int(tot_total),
        "errors": int(tot_errors),
        "warns": int(tot_warns),
        "error_rate": round(tot_errors / tot_total, 4) if tot_total else 0.0,
        "avg_latency_ms": round(tot_latency / tot_total, 1) if tot_total else 0.0,
        "services": services,
    }
