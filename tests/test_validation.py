"""Tests for the data-quality validation rules (R001-R014)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from cryptopulse.validation.rules import validate_batch, validate_record
from tests.conftest import FIXED_TIME, valid_record


def test_valid_record_accepts():
    result = validate_record(valid_record())
    assert result.outcome == "ACCEPT"
    assert result.failures == []


@pytest.mark.parametrize(
    "overrides, rule_id",
    [
        ({"coin_id": ""}, "R001"),            # missing coin_id
        ({"coin_id": "Bitcoin"}, "R001"),     # invalid identifier (uppercase)
        ({"symbol": ""}, "R002"),             # missing symbol
        ({"symbol": "btc"}, "R002"),          # lowercase symbol
        ({"symbol": "B"}, "R002"),            # too short
        ({"name": ""}, "R003"),               # missing name
        ({"name": None}, "R003"),
        ({"price": None}, "R004"),            # missing price
        ({"price": "abc"}, "R004"),           # non-numeric price
        ({"price": -5.0}, "R005"),            # negative price
        ({"price": 0.0}, "R005"),             # zero price
        ({"price": float("inf")}, "R006"),    # infinite price
        ({"market_cap": -1.0}, "R007"),       # negative market cap
        ({"total_volume": -1.0}, "R008"),     # negative volume
        (
            {"observed_at": datetime.now(timezone.utc) + timedelta(days=2)},
            "R009",                           # far-future timestamp
        ),
        ({"observed_at": "not-a-date"}, "R009"),  # unparseable timestamp
        ({"observed_at": None}, "R009"),
    ],
)
def test_each_mandatory_rule_rejects(overrides, rule_id):
    result = validate_record(valid_record(**overrides))
    assert result.outcome == "REJECT"
    assert rule_id in {f["rule_id"] for f in result.failures}
    assert any(f["severity"] == "error" for f in result.failures)


def test_duplicate_within_batch_rejects_second():
    records = [valid_record(), valid_record()]
    batch = validate_batch(records)
    assert batch.counts == {"total": 2, "accepted": 1, "rejected": 1, "warned": 0}
    assert batch.rejected[0].failures[0]["rule_id"] == "R010"


def test_suspicious_large_move_warns_but_accepts():
    result = validate_record(valid_record(price_change_percentage_24h=60.0))
    assert result.outcome == "WARN"
    assert any(f["rule_id"] == "R012" for f in result.failures)
    assert all(f["severity"] == "warning" for f in result.failures)


def test_high_below_low_warns():
    result = validate_record(valid_record(high_24h=90_000.0, low_24h=95_000.0))
    assert result.outcome == "WARN"
    assert any(f["rule_id"] == "R011" for f in result.failures)


def test_market_cap_below_price_warns():
    result = validate_record(valid_record(market_cap=100.0))
    assert result.outcome == "WARN"
    assert any(f["rule_id"] == "R013" for f in result.failures)


def test_sign_disagreement_warns():
    result = validate_record(
        valid_record(price_change_24h=970.0, price_change_percentage_24h=-1.0)
    )
    assert result.outcome == "WARN"
    assert any(f["rule_id"] == "R014" for f in result.failures)


def test_mixed_quality_batch_keeps_good_records():
    records = [
        valid_record(),
        valid_record(price=-5.0),  # bad: R005
        valid_record(coin_id="ethereum", symbol="ETH", name="Ethereum"),
    ]
    batch = validate_batch(records)
    assert batch.counts["total"] == 3
    assert batch.counts["accepted"] == 2
    assert batch.counts["rejected"] == 1
    assert batch.rejected[0].record["price"] == -5.0


def test_observed_at_one_hour_future_is_allowed():
    soon = datetime.now(timezone.utc) + timedelta(minutes=30)
    result = validate_record(valid_record(observed_at=soon))
    assert result.outcome == "ACCEPT"


def test_warn_threshold_is_configurable():
    # A 60% move warns at the default 50% threshold but not at 70%.
    assert validate_record(valid_record(price_change_percentage_24h=60.0)).outcome == "WARN"
    result = validate_record(
        valid_record(price_change_percentage_24h=60.0),
        thresholds={"warn_price_change_pct": 70.0},
    )
    assert result.outcome == "ACCEPT"
