"""End-to-end pipeline tests with a MOCKED API into real PostgreSQL
(``cryptopulse_test``). Rows are checked in the actual tables.

Skips cleanly when PostgreSQL is unreachable. No live API is used.
"""

from __future__ import annotations

from cryptopulse.pipeline.runner import PipelineRunner
from cryptopulse.storage.database import session_factory
from cryptopulse.storage.models import (
    CryptoPrice,
    PipelineRun,
    RawIngestion,
    RejectedRecord,
)


def test_e2e_postgres_success(postgres_engine, make_runner, api_payload, monkeypatch):
    monkeypatch.setattr(
        PipelineRunner,
        "_extract_api",
        lambda self, coins, currency, settings: list(api_payload),
    )
    runner = make_runner(postgres_engine)
    summary = runner.run(source="api")
    assert summary.status == "SUCCESS"
    assert summary.counts["inserted"] == 5

    session = session_factory(postgres_engine)()
    try:
        assert session.query(CryptoPrice).count() == 5
        assert session.query(RawIngestion).count() == 1
        assert session.query(PipelineRun).count() == 1
        run = session.query(PipelineRun).one()
        assert run.status == "SUCCESS"
        assert run.records_inserted == 5
        btc = (
            session.query(CryptoPrice)
            .filter_by(coin_id="bitcoin")
            .one()
        )
        assert float(btc.price) == 97_000.0
        assert btc.source == "coingecko"
    finally:
        session.close()


def test_e2e_postgres_rejected_rows_quarantined(
    postgres_engine, make_runner, api_payload, monkeypatch
):
    bad = dict(api_payload[0])
    bad["id"] = "litecoin"
    bad["symbol"] = "ltc"
    bad["name"] = "Litecoin"
    bad["current_price"] = -10.0
    monkeypatch.setattr(
        PipelineRunner,
        "_extract_api",
        lambda self, coins, currency, settings: list(api_payload) + [bad],
    )
    runner = make_runner(postgres_engine)
    summary = runner.run(source="api")
    assert summary.status == "SUCCESS"
    assert summary.counts["rejected"] == 1

    session = session_factory(postgres_engine)()
    try:
        assert session.query(CryptoPrice).count() == 5
        rejected = session.query(RejectedRecord).all()
        assert len(rejected) == 1
        assert rejected[0].coin_id == "litecoin"
        assert "R005" in rejected[0].reason
        run = session.query(PipelineRun).one()
        assert run.records_rejected == 1
    finally:
        session.close()


def test_e2e_postgres_idempotent_rerun(
    postgres_engine, make_runner, api_payload, monkeypatch
):
    monkeypatch.setattr(
        PipelineRunner,
        "_extract_api",
        lambda self, coins, currency, settings: list(api_payload),
    )
    runner = make_runner(postgres_engine)
    first = runner.run(source="api")
    assert first.counts["inserted"] == 5
    second = runner.run(source="api")
    assert second.status == "SUCCESS"
    assert second.counts["inserted"] == 0
    assert second.counts["duplicates"] == 5

    session = session_factory(postgres_engine)()
    try:
        assert session.query(CryptoPrice).count() == 5
        assert session.query(PipelineRun).count() == 2
    finally:
        session.close()
