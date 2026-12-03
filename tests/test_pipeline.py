"""Full-pipeline tests with a MOCKED API into SQLite.

No test here touches the live CoinGecko API or the real project dirs:
the API is monkeypatched and every directory is under tmp_path.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from cryptopulse.ingestion.coingecko import CoinGeckoAPIError
from cryptopulse.pipeline.runner import PipelineRunner
from cryptopulse.storage.database import session_factory
from cryptopulse.storage.models import (
    CryptoPrice,
    PipelineRun,
    RawIngestion,
    RejectedRecord,
)


def _mock_api(monkeypatch, payload):
    monkeypatch.setattr(
        PipelineRunner,
        "_extract_api",
        lambda self, coins, currency, settings: list(payload),
    )


def _counts(engine):
    session = session_factory(engine)()
    try:
        return {
            "prices": session.query(CryptoPrice).count(),
            "runs": session.query(PipelineRun).count(),
            "raw": session.query(RawIngestion).count(),
            "rejected": session.query(RejectedRecord).count(),
        }
    finally:
        session.close()


def test_full_pipeline_success(sqlite_engine, make_runner, api_payload, monkeypatch):
    _mock_api(monkeypatch, api_payload)
    runner = make_runner(sqlite_engine)
    summary = runner.run(source="api")
    assert summary.status == "SUCCESS"
    assert summary.counts["extracted"] == 5
    assert summary.counts["inserted"] == 5
    assert summary.counts["rejected"] == 0
    counts = _counts(sqlite_engine)
    assert counts["prices"] == 5
    assert counts["runs"] == 1
    assert counts["raw"] == 1  # raw response preserved
    assert counts["rejected"] == 0
    # Quality report files were written (into the tmp reports dir).
    reports = list(Path(runner.settings.reports_dir).glob("*_quality.json"))
    assert len(reports) == 1
    report = json.loads(reports[0].read_text(encoding="utf-8"))
    assert report["status"] == "SUCCESS"
    assert report["counts"]["inserted"] == 5
    assert (Path(runner.settings.reports_dir) / f"{summary.run_id}_quality.md").exists()


def test_mixed_batch_rejects_bad_record_but_succeeds(
    sqlite_engine, make_runner, api_payload, monkeypatch
):
    bad = dict(api_payload[0])
    bad["id"] = "litecoin"
    bad["symbol"] = "ltc"
    bad["name"] = "Litecoin"
    bad["current_price"] = -10.0  # negative price: R005 rejects it
    _mock_api(monkeypatch, api_payload + [bad])
    runner = make_runner(sqlite_engine)
    summary = runner.run(source="api")
    assert summary.status == "SUCCESS"  # quality rejections never make it partial
    assert summary.counts["extracted"] == 6
    assert summary.counts["inserted"] == 5
    assert summary.counts["rejected"] == 1
    counts = _counts(sqlite_engine)
    assert counts["prices"] == 5
    assert counts["rejected"] == 1  # quarantined with a reason
    session = session_factory(sqlite_engine)()
    try:
        row = session.query(RejectedRecord).one()
        assert row.coin_id == "litecoin"
        assert "R005" in row.reason
    finally:
        session.close()


def test_partial_success_when_api_returns_fewer_coins(
    sqlite_engine, make_runner, api_payload, monkeypatch
):
    _mock_api(monkeypatch, api_payload[:4])  # ripple missing
    runner = make_runner(sqlite_engine)
    summary = runner.run(source="api")
    assert summary.status == "PARTIAL_SUCCESS"
    assert summary.counts["inserted"] == 4
    assert _counts(sqlite_engine)["prices"] == 4


def test_complete_failure_when_api_raises(sqlite_engine, make_runner, monkeypatch):
    def _boom(self, coins, currency, settings):
        raise CoinGeckoAPIError("CoinGecko request failed: boom")

    monkeypatch.setattr(PipelineRunner, "_extract_api", _boom)
    runner = make_runner(sqlite_engine)
    summary = runner.run(source="api")
    assert summary.status == "FAILED"
    assert summary.counts["inserted"] == 0
    assert _counts(sqlite_engine)["prices"] == 0


def test_dry_run_writes_nothing(sqlite_engine, make_runner, api_payload, monkeypatch):
    _mock_api(monkeypatch, api_payload)
    runner = make_runner(sqlite_engine)
    summary = runner.run(source="api", dry_run=True)
    assert summary.status == "SUCCESS"
    assert summary.counts["inserted"] == 5  # simulated, not written
    counts = _counts(sqlite_engine)
    assert counts["prices"] == 0
    assert counts["runs"] == 0
    assert counts["raw"] == 0
    # The quality report is still written, marked as a dry run.
    reports = list(Path(runner.settings.reports_dir).glob("*_quality.json"))
    assert len(reports) == 1
    assert json.loads(reports[0].read_text(encoding="utf-8"))["dry_run"] is True


def test_idempotent_rerun_counts_duplicates(
    sqlite_engine, make_runner, api_payload, monkeypatch
):
    _mock_api(monkeypatch, api_payload)
    runner = make_runner(sqlite_engine)
    first = runner.run(source="api")
    assert first.status == "SUCCESS" and first.counts["inserted"] == 5
    second = runner.run(source="api")
    assert second.status == "SUCCESS"  # rerun is still a success
    assert second.counts["inserted"] == 0
    assert second.counts["duplicates"] == 5
    assert _counts(sqlite_engine)["prices"] == 5  # no extra rows


def test_file_source_pipeline(tmp_path, sqlite_engine, make_runner):
    from cryptopulse.generator.messy import generate_messy

    messy = generate_messy(count=10, corruption_pct=0.4, seed=7, output_dir=tmp_path)
    runner = make_runner(sqlite_engine)
    summary = runner.run(source="file", input_file=messy)
    assert summary.status in ("SUCCESS", "PARTIAL_SUCCESS")
    assert summary.counts["extracted"] == 10
    assert summary.counts["rejected"] >= 1  # some messy rows are quarantined
    assert _counts(sqlite_engine)["rejected"] >= 1


def test_empty_input_is_partial_not_success(sqlite_engine, make_runner, monkeypatch):
    _mock_api(monkeypatch, [])
    runner = make_runner(sqlite_engine)
    summary = runner.run(source="api")
    assert summary.status == "PARTIAL_SUCCESS"
    assert summary.counts["extracted"] == 0
    assert summary.counts["inserted"] == 0


def test_all_rejected_is_failed(sqlite_engine, make_runner, api_payload, monkeypatch):
    bad_payload = []
    for rec in api_payload:
        bad = dict(rec)
        bad["current_price"] = -1.0
        bad_payload.append(bad)
    _mock_api(monkeypatch, bad_payload)
    runner = make_runner(sqlite_engine)
    summary = runner.run(source="api")
    assert summary.status == "FAILED"
    assert summary.counts["inserted"] == 0
    assert summary.counts["rejected"] == 5
