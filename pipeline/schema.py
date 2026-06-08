"""The event contract that flows through Kafka -> Celery -> Postgres."""
from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

LogLevel = Literal["INFO", "WARN", "ERROR"]


class LogEvent(BaseModel):
    """A single structured application log line."""

    service: str
    level: LogLevel
    status_code: int
    latency_ms: float = Field(ge=0)
    message: str
    timestamp: datetime

    def is_error(self) -> bool:
        return self.level == "ERROR"

    def is_warn(self) -> bool:
        return self.level == "WARN"
