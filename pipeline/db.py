"""SQLAlchemy models and engine for the metrics store.

Stores per-service, per-minute rollups rather than raw events. Workers upsert
into log_metrics with INSERT ... ON CONFLICT so concurrent workers can update
the same row safely.
"""
from __future__ import annotations

from datetime import datetime

from sqlalchemy import BigInteger, DateTime, Float, String, UniqueConstraint, create_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, sessionmaker

from pipeline import config


class Base(DeclarativeBase):
    pass


class LogMetric(Base):
    """Aggregated counters for one service in one one-minute bucket."""

    __tablename__ = "log_metrics"

    id: Mapped[int] = mapped_column(primary_key=True)
    service: Mapped[str] = mapped_column(String(64), index=True)
    bucket: Mapped[datetime] = mapped_column(DateTime(timezone=True), index=True)
    total: Mapped[int] = mapped_column(BigInteger, default=0)
    errors: Mapped[int] = mapped_column(BigInteger, default=0)
    warns: Mapped[int] = mapped_column(BigInteger, default=0)
    sum_latency: Mapped[float] = mapped_column(Float, default=0.0)

    __table_args__ = (
        UniqueConstraint("service", "bucket", name="uq_service_bucket"),
    )

    @property
    def avg_latency(self) -> float:
        return self.sum_latency / self.total if self.total else 0.0

    @property
    def error_rate(self) -> float:
        return self.errors / self.total if self.total else 0.0


engine = create_engine(config.DATABASE_URL, pool_pre_ping=True, future=True)
SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)


def init_db() -> None:
    """Create tables if they do not exist (idempotent)."""
    Base.metadata.create_all(engine)
