"""Storage tests against the REAL local PostgreSQL ``cryptopulse_test``
database. Same core behaviours as the SQLite suite, plus a check that
PostgreSQL enforces the foreign key to ``cryptocurrencies``.

Skips cleanly with a clear message when PostgreSQL is unreachable.
"""

from __future__ import annotations

from datetime import timedelta

import pytest
from sqlalchemy import inspect
from sqlalchemy.exc import IntegrityError

from cryptopulse.storage.database import session_factory
from cryptopulse.storage.models import (
    CryptoPrice,
    Cryptocurrency,
    PipelineRun,
)
from tests.conftest import FIXED_TIME


def _session(engine):
    return session_factory(engine)()


def _seed_run_and_coin(session):
    session.add(
        PipelineRun(
            run_id="run1",
            started_at=FIXED_TIME,
            status="RUNNING",
            source="api",
            coins=["bitcoin"],
        )
    )
    session.add(
        Cryptocurrency(
            id="bitcoin",
            symbol="BTC",
            name="Bitcoin",
            first_seen_at=FIXED_TIME,
            last_seen_at=FIXED_TIME,
        )
    )
    session.commit()


def _add_price(session, observed_at=FIXED_TIME, price=97_000.0, run_id="run1"):
    row = CryptoPrice(
        coin_id="bitcoin",
        symbol="BTC",
        name="Bitcoin",
        price=price,
        market_cap=1_920_000_000_000.0,
        total_volume=57_600_000_000.0,
        price_change_24h=970.0,
        price_change_percentage_24h=1.0,
        high_24h=98_940.0,
        low_24h=95_060.0,
        currency="usd",
        observed_at=observed_at,
        collected_at=FIXED_TIME,
        source="coingecko",
        run_id=run_id,
    )
    session.add(row)
    return row


def test_tables_are_created_postgres(postgres_engine):
    names = set(inspect(postgres_engine).get_table_names())
    assert {
        "cryptocurrencies",
        "raw_ingestion",
        "crypto_prices",
        "rejected_records",
        "pipeline_runs",
        "data_quality_results",
        "pipeline_errors",
    } <= names


def test_successful_insert_and_read_back_postgres(postgres_engine):
    session = _session(postgres_engine)
    _seed_run_and_coin(session)
    _add_price(session)
    session.commit()
    rows = session.query(CryptoPrice).all()
    assert len(rows) == 1
    assert float(rows[0].price) == 97_000.0
    session.close()


def test_duplicate_price_prevented_postgres(postgres_engine):
    session = _session(postgres_engine)
    _seed_run_and_coin(session)
    _add_price(session)
    session.commit()
    _add_price(session)
    with pytest.raises(IntegrityError):
        session.commit()
    session.rollback()
    assert session.query(CryptoPrice).count() == 1
    session.close()


def test_transaction_rollback_postgres(postgres_engine):
    session = _session(postgres_engine)
    _seed_run_and_coin(session)
    _add_price(session)
    session.rollback()
    assert session.query(CryptoPrice).count() == 0
    assert session.query(Cryptocurrency).count() == 1
    session.close()


def test_historical_preservation_postgres(postgres_engine):
    session = _session(postgres_engine)
    _seed_run_and_coin(session)
    _add_price(session, observed_at=FIXED_TIME)
    session.commit()
    _add_price(session, observed_at=FIXED_TIME + timedelta(hours=1), price=98_000.0)
    session.commit()
    rows = session.query(CryptoPrice).order_by(CryptoPrice.observed_at).all()
    assert len(rows) == 2
    assert float(rows[1].price) == 98_000.0
    session.close()


def test_foreign_key_to_coin_is_enforced_postgres(postgres_engine):
    session = _session(postgres_engine)
    session.add(
        PipelineRun(
            run_id="run1",
            started_at=FIXED_TIME,
            status="RUNNING",
            source="api",
            coins=["ghostcoin"],
        )
    )
    session.commit()
    _add_price(session)  # coin_id 'bitcoin' has no cryptocurrencies row
    with pytest.raises(IntegrityError):
        session.commit()
    session.rollback()
    session.close()
