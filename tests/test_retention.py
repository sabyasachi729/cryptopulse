"""Live-data retention tests: prices older than the retention window
are deleted at the end of each run, so the queries always run on fresh
data. No test here touches the live API or the real project dirs: the
API is monkeypatched and every directory is under tmp_path.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from cryptopulse.pipeline.runner import PipelineRunner
from cryptopulse.storage.database import prune_prices_older_than, session_factory
from cryptopulse.storage.models import CryptoPrice, Cryptocurrency, PipelineRun


def _mock_api(monkeypatch, payload):
    monkeypatch.setattr(
        PipelineRunner,
        "_extract_api",
        lambda self, coins, currency, settings: list(payload),
    )


def _seed_price(engine, collected_at, observed_at=None, run_id="seed-run"):
    """Insert one price row collected at ``collected_at`` (plus the
    run and coin rows it references)."""
    session = session_factory(engine)()
    try:
        if session.get(PipelineRun, run_id) is None:
            session.add(
                PipelineRun(
                    run_id=run_id,
                    started_at=collected_at,
                    status="RUNNING",
                    source="api",
                    coins=["bitcoin"],
                )
            )
        if session.get(Cryptocurrency, "bitcoin") is None:
            session.add(
                Cryptocurrency(
                    id="bitcoin",
                    symbol="BTC",
                    name="Bitcoin",
                    first_seen_at=collected_at,
                    last_seen_at=collected_at,
                )
            )
        session.add(
            CryptoPrice(
                coin_id="bitcoin",
                symbol="BTC",
                name="Bitcoin",
                price=97_000.0,
                currency="usd",
                observed_at=observed_at or collected_at,
                collected_at=collected_at,
                source="coingecko",
                run_id=run_id,
            )
        )
        session.commit()
    finally:
        session.close()


def _price_count(engine):
    session = session_factory(engine)()
    try:
        return session.query(CryptoPrice).count()
    finally:
        session.close()


def test_prune_deletes_only_rows_older_than_window(sqlite_engine):
    now = datetime.now(timezone.utc)
    _seed_price(sqlite_engine, now - timedelta(minutes=10))
    _seed_price(sqlite_engine, now - timedelta(minutes=1), run_id="seed-run-2")
    session = session_factory(sqlite_engine)()
    try:
        deleted = prune_prices_older_than(session, 5, now=now)
        session.commit()
    finally:
        session.close()
    assert deleted == 1
    assert _price_count(sqlite_engine) == 1


def test_prune_disabled_when_minutes_zero(sqlite_engine):
    now = datetime.now(timezone.utc)
    _seed_price(sqlite_engine, now - timedelta(minutes=10))
    session = session_factory(sqlite_engine)()
    try:
        deleted = prune_prices_older_than(session, 0, now=now)
        session.commit()
    finally:
        session.close()
    assert deleted == 0
    assert _price_count(sqlite_engine) == 1


def test_pipeline_prunes_old_rows_after_a_run(
    sqlite_engine, make_runner, api_payload, monkeypatch
):
    _mock_api(monkeypatch, api_payload)
    _seed_price(sqlite_engine, datetime.now(timezone.utc) - timedelta(minutes=10))
    runner = make_runner(sqlite_engine)
    summary = runner.run(source="api")
    assert summary.status == "SUCCESS"
    assert summary.counts["inserted"] == 5
    assert summary.counts["pruned"] == 1
    # 5 fresh rows only — the 10-minute-old row is gone.
    assert _price_count(sqlite_engine) == 5


def test_pipeline_does_not_prune_when_nothing_inserted(
    sqlite_engine, make_runner, monkeypatch
):
    _mock_api(monkeypatch, [])
    _seed_price(sqlite_engine, datetime.now(timezone.utc) - timedelta(minutes=10))
    runner = make_runner(sqlite_engine)
    summary = runner.run(source="api")
    assert summary.counts["inserted"] == 0
    assert summary.counts["pruned"] == 0
    # Nothing fresh arrived, so the old row is kept, not deleted.
    assert _price_count(sqlite_engine) == 1


def test_dry_run_prunes_nothing(
    sqlite_engine, make_runner, api_payload, monkeypatch
):
    _mock_api(monkeypatch, api_payload)
    _seed_price(sqlite_engine, datetime.now(timezone.utc) - timedelta(minutes=10))
    runner = make_runner(sqlite_engine)
    summary = runner.run(source="api", dry_run=True)
    assert summary.counts["pruned"] == 0
    assert _price_count(sqlite_engine) == 1


def test_retention_zero_keeps_old_rows(
    sqlite_engine, make_runner, api_payload, monkeypatch
):
    _mock_api(monkeypatch, api_payload)
    _seed_price(sqlite_engine, datetime.now(timezone.utc) - timedelta(minutes=10))
    runner = make_runner(sqlite_engine)
    runner.settings.retention_minutes = 0
    summary = runner.run(source="api")
    assert summary.status == "SUCCESS"
    assert summary.counts["inserted"] == 5
    assert summary.counts["pruned"] == 0
    # Old row kept, plus the 5 fresh ones.
    assert _price_count(sqlite_engine) == 6
