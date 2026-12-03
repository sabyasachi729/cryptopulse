"""SQLAlchemy 2.0 typed declarative models for CryptoPulse.

Portable types only: ``Numeric`` for money, ``DateTime(timezone=True)``,
``sqlalchemy.JSON`` (JSONB on PostgreSQL, TEXT JSON on SQLite), ``String``
and ``Integer``. No PostgreSQL-only types are used, so the same models
run unchanged on SQLite (default) and PostgreSQL.

Tables (7):
    cryptocurrencies, raw_ingestion, crypto_prices, rejected_records,
    pipeline_runs, data_quality_results, pipeline_errors.
"""

from __future__ import annotations

from datetime import datetime
from typing import Optional

from sqlalchemy import (
    JSON,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """Declarative base for all CryptoPulse models."""


class Cryptocurrency(Base):
    """One row per coin ever seen (dimension table)."""

    __tablename__ = "cryptocurrencies"

    id: Mapped[str] = mapped_column(String, primary_key=True)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False)
    name: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    first_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    last_seen_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )


class PipelineRun(Base):
    """One row per pipeline run, tracking status and counts."""

    __tablename__ = "pipeline_runs"

    run_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    finished_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # RUNNING / SUCCESS / PARTIAL_SUCCESS / FAILED
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    coins: Mapped[Optional[list]] = mapped_column(JSON, nullable=True)
    records_extracted: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    records_transformed: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    records_accepted: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    records_rejected: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    duplicates: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    records_inserted: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    duration_seconds: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    error_message: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    config_snapshot: Mapped[Optional[dict]] = mapped_column(JSON, nullable=True)


class RawIngestion(Base):
    """The full original response of one ingestion, preserved verbatim."""

    __tablename__ = "raw_ingestion"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("pipeline_runs.run_id"), nullable=False
    )
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    record_count: Mapped[int] = mapped_column(Integer, nullable=False)
    ingested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    raw_file_path: Mapped[Optional[str]] = mapped_column(String(512), nullable=True)


class CryptoPrice(Base):
    """One normalized price observation. History is never overwritten:
    re-ingesting the same (source, coin_id, observed_at) is a duplicate
    and is skipped, not updated.
    """

    __tablename__ = "crypto_prices"
    __table_args__ = (
        UniqueConstraint("source", "coin_id", "observed_at", name="uq_price_source_coin_observed"),
        Index("ix_crypto_prices_coin_observed", "coin_id", "observed_at"),
        Index("ix_crypto_prices_observed_at", "observed_at"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    coin_id: Mapped[str] = mapped_column(
        String, ForeignKey("cryptocurrencies.id"), nullable=False
    )
    symbol: Mapped[str] = mapped_column(String(32), nullable=False)
    name: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    price: Mapped[Optional[float]] = mapped_column(Numeric(20, 8), nullable=True)
    market_cap: Mapped[Optional[float]] = mapped_column(Numeric(24, 2), nullable=True)
    total_volume: Mapped[Optional[float]] = mapped_column(Numeric(24, 2), nullable=True)
    price_change_24h: Mapped[Optional[float]] = mapped_column(Numeric(20, 8), nullable=True)
    price_change_percentage_24h: Mapped[Optional[float]] = mapped_column(
        Numeric(10, 4), nullable=True
    )
    high_24h: Mapped[Optional[float]] = mapped_column(Numeric(20, 8), nullable=True)
    low_24h: Mapped[Optional[float]] = mapped_column(Numeric(20, 8), nullable=True)
    currency: Mapped[str] = mapped_column(String(16), default="usd", nullable=False)
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    collected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    run_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("pipeline_runs.run_id"), nullable=False
    )


class RejectedRecord(Base):
    """Records rejected by transformation or validation, kept for audit."""

    __tablename__ = "rejected_records"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("pipeline_runs.run_id"), nullable=False
    )
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    coin_id: Mapped[Optional[str]] = mapped_column(String, nullable=True)
    raw_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    reason: Mapped[str] = mapped_column(String, nullable=False)
    rule_id: Mapped[Optional[str]] = mapped_column(String(32), nullable=True)
    detected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )


class DataQualityResult(Base):
    """Per-rule quality counts for one run."""

    __tablename__ = "data_quality_results"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("pipeline_runs.run_id"), nullable=False
    )
    rule_id: Mapped[str] = mapped_column(String(32), nullable=False)
    checked_count: Mapped[int] = mapped_column(Integer, nullable=False)
    failed_count: Mapped[int] = mapped_column(Integer, nullable=False)
    warned_count: Mapped[int] = mapped_column(Integer, nullable=False)


class PipelineError(Base):
    """Unexpected errors encountered during a run, with traceback."""

    __tablename__ = "pipeline_errors"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(
        String(64), ForeignKey("pipeline_runs.run_id"), nullable=False
    )
    stage: Mapped[str] = mapped_column(String(64), nullable=False)
    error_type: Mapped[str] = mapped_column(String(128), nullable=False)
    message: Mapped[str] = mapped_column(String, nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    traceback_text: Mapped[Optional[str]] = mapped_column(String, nullable=True)


__all__ = [
    "Base",
    "Cryptocurrency",
    "PipelineRun",
    "RawIngestion",
    "CryptoPrice",
    "RejectedRecord",
    "DataQualityResult",
    "PipelineError",
]
