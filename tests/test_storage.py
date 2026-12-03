"""Storage tests against in-memory SQLite.

Covers table creation, inserts, duplicate prevention (unique
constraint), transaction rollback, and historical preservation.
"""

from __future__ import annotations

import pytest
from sqlalchemy import inspect
from sqlalchemy.exc import IntegrityError

from cryptopulse.storage.database import init_db, session_factory
from cryptopulse.storage.models import Base, CryptoPrice, Cryptocurrency
from tests.conftest import FIXED_TIME, valid_record


def _session(engine):
    return session_factory(engine)()


def _add_coin(session, coin_id="bitcoin", symbol="BTC", name="Bitcoin"):
    coin = Cryptocurrency(
        id=coin_id,
        symbol=symbol,
        name=name,
        first_seen_at=FIXED_TIME,
        last_seen_at=FIXED_TIME,
    )
    session.add(coin)
    session.commit()
    return coin


def _add_price(session, run_id="run1", **overrides):
    rec = valid_record(**overrides)
    price = CryptoPrice(
        coin_id=rec["coin_id"],
        symbol=rec["symbol"],
        name=rec["name"],
        price=rec["price"],
        market_cap=rec["market_cap"],
        total_volume=rec["total_volume"],
        price_change_24h=rec["price_change_24h"],
        price_change_percentage_24h=rec["price_change_percentage_24h"],
        high_24h=rec["high_24h"],
        low_24h=rec["low_24h"],
        currency=rec["currency"],
        observed_at=rec["observed_at"],
        collected_at=rec["collected_at"],
        source=rec["source"],
        run_id=run_id,
    )
    session.add(price)
    return price


def test_tables_are_created(sqlite_engine):
    names = set(inspect(sqlite_engine).get_table_names())
    assert names == {
        "cryptocurrencies",
        "raw_ingestion",
        "crypto_prices",
        "rejected_records",
        "pipeline_runs",
        "data_quality_results",
        "pipeline_errors",
    }


def test_successful_insert_and_read_back(sqlite_engine):
    session = _session(sqlite_engine)
    _add_coin(session)
    # A pipeline run row must exist first (foreign key target).
    from cryptopulse.storage.models import PipelineRun

    session.add(
        PipelineRun(
            run_id="run1",
            started_at=FIXED_TIME,
            status="RUNNING",
            source="api",
            coins=["bitcoin"],
        )
    )
    session.commit()
    _add_price(session)
    session.commit()
    rows = session.query(CryptoPrice).all()
    assert len(rows) == 1
    assert float(rows[0].price) == 97_000.0
    assert rows[0].coin_id == "bitcoin"
    session.close()


def test_duplicate_price_is_prevented_by_unique_constraint(sqlite_engine):
    session = _session(sqlite_engine)
    from cryptopulse.storage.models import PipelineRun

    _add_coin(session)
    session.add(
        PipelineRun(
            run_id="run1",
            started_at=FIXED_TIME,
            status="RUNNING",
            source="api",
            coins=["bitcoin"],
        )
    )
    session.commit()
    _add_price(session)
    session.commit()
    _add_price(session)
    with pytest.raises(IntegrityError):
        session.commit()
    session.rollback()
    assert session.query(CryptoPrice).count() == 1
    session.close()


def test_transaction_rollback_discards_uncommitted_rows(sqlite_engine):
    session = _session(sqlite_engine)
    _add_coin(session)
    # Roll back a price insert made in a new transaction.
    _add_price(session, run_id="run1")
    session.rollback()
    assert session.query(CryptoPrice).count() == 0
    assert session.query(Cryptocurrency).count() == 1  # committed coin stays
    session.close()


def test_historical_preservation_keeps_both_observations(sqlite_engine):
    from datetime import timedelta

    from cryptopulse.storage.models import PipelineRun

    session = _session(sqlite_engine)
    _add_coin(session)
    session.add(
        PipelineRun(
            run_id="run1",
            started_at=FIXED_TIME,
            status="RUNNING",
            source="api",
            coins=["bitcoin"],
        )
    )
    session.commit()
    _add_price(session, observed_at=FIXED_TIME)
    session.commit()
    _add_price(
        session,
        observed_at=FIXED_TIME + timedelta(hours=1),
        price=98_000.0,
    )
    session.commit()
    rows = (
        session.query(CryptoPrice)
        .order_by(CryptoPrice.observed_at)
        .all()
    )
    assert len(rows) == 2  # history is never overwritten
    assert float(rows[0].price) == 97_000.0
    assert float(rows[1].price) == 98_000.0
    session.close()


def test_init_db_is_idempotent(sqlite_engine):
    init_db(sqlite_engine)  # second call must be a no-op
    assert session_factory(sqlite_engine)().query(CryptoPrice).count() == 0
