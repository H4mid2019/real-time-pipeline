"""FastAPI dashboard.

Routes:
    /             HTML dashboard (Server-Sent Events)
    /api/live     current sliding-window snapshot from Redis (JSON)
    /api/history  recent per-minute rollups from Postgres (JSON)
    /stream       SSE stream of the live snapshot, once per second
    /healthz      liveness check
"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, StreamingResponse
from sqlalchemy import select

from pipeline.db import LogMetric, SessionLocal, init_db
from pipeline.metrics import live_snapshot

app = FastAPI(title="real-time-pipeline dashboard")

_TEMPLATE = (Path(__file__).parent / "templates" / "index.html").read_text(encoding="utf-8")


@app.on_event("startup")
def _startup() -> None:
    # Make sure the metrics table exists before the dashboard queries it.
    try:
        init_db()
    except Exception as exc:  # noqa: BLE001 - dashboard should still boot
        print(f"[dashboard] init_db deferred: {exc}", flush=True)


@app.get("/", response_class=HTMLResponse)
def index() -> str:
    return _TEMPLATE


@app.get("/healthz")
def healthz() -> dict:
    return {"status": "ok"}


@app.get("/api/live")
def api_live() -> dict:
    return live_snapshot()


@app.get("/api/history")
def api_history(minutes: int = 30) -> dict:
    """Per-minute totals across all services for the last `minutes` buckets."""
    with SessionLocal() as session:
        rows = session.execute(
            select(LogMetric).order_by(LogMetric.bucket.desc()).limit(minutes * 12)
        ).scalars().all()

    buckets: dict[str, dict] = {}
    for r in rows:
        key = r.bucket.isoformat()
        b = buckets.setdefault(
            key, {"bucket": key, "total": 0, "errors": 0, "warns": 0, "sum_latency": 0.0}
        )
        b["total"] += r.total
        b["errors"] += r.errors
        b["warns"] += r.warns
        b["sum_latency"] += r.sum_latency

    series = sorted(buckets.values(), key=lambda b: b["bucket"])[-minutes:]
    for b in series:
        b["error_rate"] = round(b["errors"] / b["total"], 4) if b["total"] else 0.0
        b["avg_latency_ms"] = round(b["sum_latency"] / b["total"], 1) if b["total"] else 0.0
    return {"series": series}


@app.get("/stream")
async def stream() -> StreamingResponse:
    async def event_gen():
        while True:
            try:
                snapshot = await asyncio.to_thread(live_snapshot)
                yield f"data: {json.dumps(snapshot)}\n\n"
            except Exception as exc:  # noqa: BLE001
                yield f"data: {json.dumps({'error': str(exc)})}\n\n"
            await asyncio.sleep(1.0)

    return StreamingResponse(
        event_gen(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
