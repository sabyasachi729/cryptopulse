"""Database connection helpers for CryptoPulse.

URL precedence: explicit argument > ``DATABASE_URL`` environment variable
> default SQLite file ``data/cryptopulse.db`` under the project root.
Credentials are never written into any shipped file; PostgreSQL use is
via the ``DATABASE_URL`` environment variable only.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from .models import Base, CryptoPrice

# Project root: src/cryptopulse/storage/database.py -> parents[3].
PROJECT_ROOT = Path(__file__).resolve().parents[3]


def default_sqlite_url() -> str:
    """SQLite URL for the default database file under the project root."""
    db_path = PROJECT_ROOT / "data" / "cryptopulse.db"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    return f"sqlite:///{db_path}"


def resolve_database_url(explicit: Optional[str] = None) -> str:
    """Resolve the database URL.

    Precedence: ``explicit`` argument > ``DATABASE_URL`` env var >
    default SQLite file ``data/cryptopulse.db``.
    """
    if explicit:
        return explicit
    env_url = os.environ.get("DATABASE_URL")
    if env_url:
        return env_url
    return default_sqlite_url()


def create_engine_for(url: str) -> Engine:
    """Create a SQLAlchemy engine for ``url``.

    PostgreSQL engines use ``pool_pre_ping=True`` so stale pooled
    connections are detected before use. SQLite uses a single-threaded
    check disabled so the file can be shared across threads (scheduler).
    """
    if url.startswith("postgresql"):
        return create_engine(url, pool_pre_ping=True)
    if url.startswith("sqlite"):
        return create_engine(url, connect_args={"check_same_thread": False})
    return create_engine(url, pool_pre_ping=True)


def init_db(engine: Engine) -> None:
    """Create all CryptoPulse tables (no-op if they already exist)."""
    Base.metadata.create_all(engine)


def prune_prices_older_than(
    session: Session, minutes: int, now: Optional[datetime] = None
) -> int:
    """Delete ``crypto_prices`` rows collected more than ``minutes`` ago.

    This keeps the dataset live: only the latest window of prices is
    kept, so the queries always run on fresh data. It uses
    ``collected_at`` (when we stored the row), not ``observed_at``
    (the API's timestamp, which can lag behind the fetch) — otherwise
    freshly fetched rows could be deleted at once. Returns the number
    of rows deleted. A non-positive ``minutes`` disables pruning (keep
    everything). The caller commits the delete.
    """
    if not minutes or minutes <= 0:
        return 0
    cutoff = (now or datetime.now(timezone.utc)) - timedelta(minutes=minutes)
    deleted = (
        session.query(CryptoPrice)
        .filter(CryptoPrice.collected_at < cutoff)
        .delete(synchronize_session=False)
    )
    return deleted


def session_factory(engine: Engine) -> sessionmaker[Session]:
    """Return a session factory bound to ``engine``."""
    return sessionmaker(bind=engine, expire_on_commit=False)


__all__ = [
    "PROJECT_ROOT",
    "default_sqlite_url",
    "resolve_database_url",
    "create_engine_for",
    "init_db",
    "prune_prices_older_than",
    "session_factory",
]
