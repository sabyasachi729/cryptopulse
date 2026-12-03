"""Tests for the transformation layer (raw dict -> normalized record)."""

from __future__ import annotations

from datetime import datetime, timezone

from cryptopulse.transformation.transform import transform_records

COLLECTED = datetime(2026, 11, 29, 12, 0, 0, tzinfo=timezone.utc)


def test_correct_field_mapping(api_payload):
    result = transform_records(api_payload, "coingecko", "usd", collected_at=COLLECTED)
    assert result.errors == []
    assert len(result.records) == 5
    btc = result.records[0]
    assert btc["coin_id"] == "bitcoin"
    assert btc["symbol"] == "BTC"
    assert btc["name"] == "Bitcoin"
    assert float(btc["price"]) == 97_000.0
    assert float(btc["market_cap"]) == 1_920_000_000_000.0
    assert btc["currency"] == "usd"
    assert btc["source"] == "coingecko"
    assert btc["observed_at"] == COLLECTED
    assert btc["collected_at"] == COLLECTED


def test_string_price_is_converted_to_number():
    raw = [
        {
            "id": "bitcoin",
            "symbol": "btc",
            "name": "Bitcoin",
            "current_price": "65000.50",
            "market_cap": "1200000000000",
            "last_updated": "2026-11-29T12:00:00Z",
        }
    ]
    result = transform_records(raw, "coingecko", collected_at=COLLECTED)
    assert result.errors == []
    assert float(result.records[0]["price"]) == 65_000.50
    assert float(result.records[0]["market_cap"]) == 1_200_000_000_000.0


def test_missing_optional_values_become_none():
    raw = [
        {
            "id": "bitcoin",
            "symbol": "btc",
            "name": "Bitcoin",
            "current_price": 97_000.0,
            "last_updated": "2026-11-29T12:00:00Z",
        }
    ]
    result = transform_records(raw, "coingecko", collected_at=COLLECTED)
    assert result.errors == []
    rec = result.records[0]
    assert rec["market_cap"] is None
    assert rec["total_volume"] is None
    assert rec["high_24h"] is None


def test_missing_price_becomes_none_not_zero():
    raw = [
        {
            "id": "bitcoin",
            "symbol": "btc",
            "name": "Bitcoin",
            "last_updated": "2026-11-29T12:00:00Z",
        }
    ]
    result = transform_records(raw, "coingecko", collected_at=COLLECTED)
    assert result.errors == []
    assert result.records[0]["price"] is None  # validation rejects it, not transform


def test_missing_name_becomes_none():
    raw = [
        {
            "id": "bitcoin",
            "symbol": "btc",
            "current_price": 97_000.0,
            "last_updated": "2026-11-29T12:00:00Z",
        }
    ]
    result = transform_records(raw, "coingecko", collected_at=COLLECTED)
    assert result.errors == []
    assert result.records[0]["name"] is None


def test_invalid_timestamp_is_a_transform_error():
    raw = [
        {
            "id": "bitcoin",
            "symbol": "btc",
            "name": "Bitcoin",
            "current_price": 97_000.0,
            "last_updated": "not-a-date",
        }
    ]
    result = transform_records(raw, "coingecko", collected_at=COLLECTED)
    assert result.records == []
    assert len(result.errors) == 1
    assert "observed_at" in result.errors[0]["error"]


def test_epoch_timestamp_is_parsed():
    raw = [
        {
            "id": "bitcoin",
            "symbol": "btc",
            "name": "Bitcoin",
            "current_price": 97_000.0,
            "last_updated": 1_795_953_600,  # 2026-11-29T12:00:00Z
        }
    ]
    result = transform_records(raw, "coingecko", collected_at=COLLECTED)
    assert result.errors == []
    assert result.records[0]["observed_at"] == COLLECTED


def test_unexpected_fields_are_ignored():
    raw = [
        {
            "id": "bitcoin",
            "symbol": "btc",
            "name": "Bitcoin",
            "current_price": 97_000.0,
            "last_updated": "2026-11-29T12:00:00Z",
            "unexpected_column": "surprise",
            "random_extra_field": 12345,
        }
    ]
    result = transform_records(raw, "coingecko", collected_at=COLLECTED)
    assert result.errors == []
    assert "unexpected_column" not in result.records[0]


def test_non_dict_record_is_a_transform_error():
    result = transform_records(
        ["not a record", ["bitcoin", 12345]], "file", collected_at=COLLECTED
    )
    assert result.records == []
    assert len(result.errors) == 2
    assert all("not a dict" in e["error"] for e in result.errors)


def test_missing_coin_id_is_a_transform_error():
    raw = [
        {
            "symbol": "btc",
            "name": "Bitcoin",
            "current_price": 97_000.0,
            "last_updated": "2026-11-29T12:00:00Z",
        }
    ]
    result = transform_records(raw, "coingecko", collected_at=COLLECTED)
    assert result.records == []
    assert "coin_id" in result.errors[0]["error"]


def test_missing_symbol_is_a_transform_error():
    raw = [
        {
            "id": "bitcoin",
            "name": "Bitcoin",
            "current_price": 97_000.0,
            "last_updated": "2026-11-29T12:00:00Z",
        }
    ]
    result = transform_records(raw, "coingecko", collected_at=COLLECTED)
    assert result.records == []
    assert "symbol" in result.errors[0]["error"]


def test_invalid_numeric_string_becomes_none():
    raw = [
        {
            "id": "bitcoin",
            "symbol": "btc",
            "name": "Bitcoin",
            "current_price": 97_000.0,
            "market_cap": "abc",
            "last_updated": "2026-11-29T12:00:00Z",
        }
    ]
    result = transform_records(raw, "coingecko", collected_at=COLLECTED)
    assert result.errors == []
    assert result.records[0]["market_cap"] is None


def test_empty_input_returns_empty_result():
    result = transform_records([], "coingecko", collected_at=COLLECTED)
    assert result.records == [] and result.errors == []


def test_invalid_source_raises():
    try:
        transform_records([], "nope", collected_at=COLLECTED)
    except ValueError as exc:
        assert "source" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected ValueError for invalid source")
