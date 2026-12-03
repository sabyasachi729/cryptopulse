"""Shared fixtures for the CryptoPulse test suite.

Rules for every test in this suite:

* Nothing here touches the live CoinGecko API (mocked sessions only).
* Nothing writes into the real project ``data/`` or ``logs/`` dirs —
  every fixture that needs a directory uses ``tmp_path``.
* Timestamps are fixed, seeds are fixed: tests are deterministic.
* The PostgreSQL fixture uses the ``cryptopulse_test`` database and
  SKIPS cleanly with a clear message when PostgreSQL is unreachable.
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url

# Make the src-layout package importable even in a fresh checkout
# without an editable install (e.g. the extracted zip).
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from cryptopulse.config import Settings  # noqa: E402
from cryptopulse.storage.database import init_db  # noqa: E402
from cryptopulse.storage.models import Base  # noqa: E402

FIXED_TIME = datetime(2026, 11, 29, 12, 0, 0, tzinfo=timezone.utc)
FIXED_TIMESTAMP = "2026-11-29T12:00:00Z"

DEFAULT_TEST_PG_URL = "postgresql+psycopg://cryptopulse@localhost:5432/cryptopulse_test"


def mock_api_payload() -> list[dict]:
    """Five fixed CoinGecko-shaped market records (deterministic)."""
    coins = [
        ("bitcoin", "btc", "Bitcoin", 97_000.0, 1_920_000_000_000.0),
        ("ethereum", "eth", "Ethereum", 3_200.0, 385_000_000_000.0),
        ("solana", "sol", "Solana", 185.0, 88_000_000_000.0),
        ("dogecoin", "doge", "Dogecoin", 0.18, 26_000_000_000.0),
        ("ripple", "xrp", "Ripple", 2.10, 120_000_000_000.0),
    ]
    payload = []
    for coin_id, symbol, name, price, mc in coins:
        payload.append(
            {
                "id": coin_id,
                "symbol": symbol,
                "name": name,
                "current_price": price,
                "market_cap": mc,
                "total_volume": mc * 0.03,
                "price_change_24h": price * 0.01,
                "price_change_percentage_24h": 1.0,
                "high_24h": price * 1.02,
                "low_24h": price * 0.98,
                "last_updated": FIXED_TIMESTAMP,
            }
        )
    return payload


def valid_record(**overrides) -> dict:
    """One valid normalized record (post-transform shape)."""
    record = {
        "coin_id": "bitcoin",
        "symbol": "BTC",
        "name": "Bitcoin",
        "price": 97_000.0,
        "market_cap": 1_920_000_000_000.0,
        "total_volume": 57_600_000_000.0,
        "price_change_24h": 970.0,
        "price_change_percentage_24h": 1.0,
        "high_24h": 98_940.0,
        "low_24h": 95_060.0,
        "observed_at": FIXED_TIME,
        "collected_at": FIXED_TIME,
        "source": "coingecko",
        "currency": "usd",
    }
    record.update(overrides)
    return record


@pytest.fixture
def tmp_settings(tmp_path):
    """Settings pointing every directory at tmp_path (never the project)."""
    base = tmp_path / "data"
    return Settings(
        data_dir=base,
        raw_dir=base / "raw",
        synthetic_dir=base / "synthetic",
        processed_dir=base / "processed",
        quarantine_dir=base / "quarantine",
        logs_dir=tmp_path / "logs",
        reports_dir=tmp_path / "reports",
        database_url="sqlite:///:memory:",
    )


@pytest.fixture
def api_payload():
    """Mocked CoinGecko payload: 5 coins, fixed prices and timestamps."""
    return mock_api_payload()


@pytest.fixture
def sqlite_engine():
    """In-memory SQLite engine with all CryptoPulse tables created."""
    engine = create_engine("sqlite:///:memory:")
    init_db(engine)
    yield engine
    engine.dispose()


@pytest.fixture
def postgres_engine():
    """Real PostgreSQL engine on the ``cryptopulse_test`` database.

    The database name is forced to ``cryptopulse_test`` even when
    DATABASE_URL points elsewhere, so tests can never pollute the live
    ``cryptopulse`` database. The connection string comes from the
    ``CRYPTOPULSE_TEST_DATABASE_URL`` or ``DATABASE_URL`` environment
    variable; without one, a password-less localhost URL is tried and
    the tests skip if it cannot connect. If the URL is not a
    PostgreSQL URL at all, the tests skip with a clear message instead
    of silently running against the wrong database. No password is
    stored here.
    """
    url = make_url(
        os.environ.get("CRYPTOPULSE_TEST_DATABASE_URL")
        or os.environ.get("DATABASE_URL")
        or DEFAULT_TEST_PG_URL
    )
    url = url.set(database="cryptopulse_test")
    if not url.drivername.startswith("postgresql"):
        # A non-PostgreSQL DATABASE_URL (e.g. a SQLite one) would
        # otherwise connect fine and run the "PostgreSQL" tests against
        # the wrong database — SQLite does not enforce foreign keys, so
        # test_foreign_key_to_coin_is_enforced_postgres would fail with
        # DID NOT RAISE instead of skipping. Skip with a clear message.
        pytest.skip(
            "PostgreSQL tests need a PostgreSQL DATABASE_URL; got driver "
            f"{url.drivername!r} — set CRYPTOPULSE_TEST_DATABASE_URL or "
            "DATABASE_URL to a postgresql+psycopg URL to run them."
        )
    engine = create_engine(url, pool_pre_ping=True)
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
    except Exception as exc:  # pragma: no cover - environment dependent
        engine.dispose()
        pytest.skip(f"PostgreSQL unavailable, skipping: {exc}")
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


@pytest.fixture
def make_runner(tmp_settings):
    """Factory: PipelineRunner bound to a given engine + tmp settings."""
    from cryptopulse.pipeline.runner import PipelineRunner

    def _make(engine):
        return PipelineRunner(engine=engine, settings=tmp_settings)

    return _make
