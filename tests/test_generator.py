"""Tests for the synthetic messy-data generator."""

from __future__ import annotations

import json
from collections import Counter

from cryptopulse.generator.messy import (
    CORRUPTION_TYPES,
    generate_clean_baseline,
    generate_messy,
)
from cryptopulse.transformation.transform import transform_records
from cryptopulse.validation.rules import validate_batch
from tests.conftest import FIXED_TIME


def _load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def _is_corrupt_marker(record) -> bool:
    """True when a record visibly carries one of the 18 corruptions."""
    if not isinstance(record, dict):
        return True
    if "name" not in record or "symbol" not in record:
        return True
    if "current_price" not in record:
        return True
    price = record.get("current_price")
    if isinstance(price, str) or (isinstance(price, (int, float)) and price < 0):
        return True
    if isinstance(price, dict):
        return True
    if record.get("market_cap") == "abc":
        return True
    if "market_cap" not in record or "total_volume" not in record:
        return True
    if "unexpected_column" in record:
        return True
    if record.get("id") in ("Bitcoin", "BTC"):
        return True
    if price in (0.000001, 10_000_000.0):
        return True
    if any(v is None for v in record.values()):
        return True
    ts = record.get("last_updated")
    if isinstance(ts, int):
        return True
    if isinstance(ts, str) and (
        ts.startswith(("1999", "2999"))
        or ts in ("12/03/2024", "2024-03-12 10:00:00")
    ):
        return True
    return False


def test_all_18_types_are_known():
    assert len(CORRUPTION_TYPES) == 18


def test_all_corruption_types_appear_when_requested(tmp_path):
    path = generate_messy(
        count=180, corruption_pct=1.0, seed=1, output_dir=tmp_path
    )
    data = _load(path)
    assert data["source"] == "synthetic"
    assert data["seed"] == 1
    assert data["corrupted_count"] == 180
    records = data["records"]
    assert len(records) == 180
    dicts = [r for r in records if isinstance(r, dict)]

    assert any("name" not in r for r in dicts)              # 1 missing name
    assert any("symbol" not in r for r in dicts)            # 2 missing symbol
    assert any("current_price" not in r for r in dicts)     # 3 missing price
    assert any(
        isinstance(r.get("current_price"), (int, float)) and r["current_price"] < 0
        for r in dicts
    )                                                        # 4 negative price
    assert any(
        isinstance(r.get("current_price"), str)
        and r["current_price"] not in ("Infinity",)
        and r["current_price"].replace(".", "", 1).isdigit()
        for r in dicts
    )                                                        # 5 price as string
    assert any(r.get("market_cap") == "abc" for r in dicts)  # 6 invalid numerics
    assert any(r.get("current_price") == "Infinity" for r in dicts)  # 7 infinite
    seen = Counter(json.dumps(r, sort_keys=True) for r in dicts)
    assert any(c > 1 for c in seen.values())                # 8 duplicates
    assert any(
        isinstance(r.get("last_updated"), str)
        and r["last_updated"].startswith(("1999", "2999"))
        for r in dicts
    )                                                        # 9 incorrect timestamps
    assert any(
        isinstance(r.get("last_updated"), int)
        or r.get("last_updated") in ("12/03/2024", "2024-03-12 10:00:00")
        for r in dicts
    )                                                        # 10 timestamp formats
    assert any("unexpected_column" in r for r in dicts)     # 11 unexpected columns
    assert any("market_cap" not in r for r in dicts)        # 12 missing columns
    assert any(not isinstance(r, dict) for r in records)    # 13 invalid structures
    assert any(r.get("id") in ("Bitcoin", "BTC") for r in dicts)  # 14 bad ids
    assert any(
        r.get("current_price") in (0.000001, 10_000_000.0) for r in dicts
    )                                                        # 15 extreme values
    assert any(isinstance(r.get("current_price"), dict) for r in dicts)  # 16 garbled
    assert any(any(v is None for v in r.values()) for r in dicts)  # 18 nulls


def test_empty_dataset_type(tmp_path):
    path = generate_messy(count=0, seed=5, output_dir=tmp_path)
    data = _load(path)
    assert data["source"] == "synthetic"
    assert data["records"] == []
    assert data["corrupted_count"] == 0


def test_seed_reproducibility(tmp_path):
    first = generate_messy(count=50, corruption_pct=0.4, seed=7, output_dir=tmp_path)
    second = generate_messy(count=50, corruption_pct=0.4, seed=7, output_dir=tmp_path)
    assert first.read_bytes() == second.read_bytes()
    third = generate_messy(count=50, corruption_pct=0.4, seed=8, output_dir=tmp_path)
    assert first.read_bytes() != third.read_bytes()


def test_clean_baseline_has_zero_validation_rejects(tmp_path):
    path = generate_clean_baseline(count=20, seed=3, output_dir=tmp_path)
    data = _load(path)
    assert data["source"] == "synthetic"
    assert data["corrupted_count"] == 0
    result = transform_records(
        data["records"], "synthetic", "usd", collected_at=FIXED_TIME
    )
    assert result.errors == []
    batch = validate_batch(result.records)
    assert batch.counts["rejected"] == 0
    assert batch.counts["accepted"] == 20


def test_corruption_pct_roughly_honoured(tmp_path):
    path = generate_messy(count=100, corruption_pct=0.3, seed=11, output_dir=tmp_path)
    data = _load(path)
    assert data["corrupted_count"] == 30
    marked = sum(1 for r in data["records"] if _is_corrupt_marker(r))
    # Duplicate copies carry the marker of the record they copied, so the
    # count can only be at most the corrupted count; allow a small margin.
    assert 20 <= marked <= 30


def test_zero_corruption_pct_is_clean(tmp_path):
    path = generate_messy(count=20, corruption_pct=0.0, seed=4, output_dir=tmp_path)
    data = _load(path)
    assert data["corrupted_count"] == 0
    result = transform_records(
        data["records"], "synthetic", "usd", collected_at=FIXED_TIME
    )
    assert result.errors == []
    assert validate_batch(result.records).counts["rejected"] == 0


def test_single_type_selection(tmp_path):
    path = generate_messy(
        count=50, corruption_pct=0.4, types=["negative_price"],
        seed=9, output_dir=tmp_path,
    )
    data = _load(path)
    assert data["types_applied"] == ["negative_price"]
    assert data["corrupted_count"] == 20
    assert all(
        isinstance(r, dict)
        and isinstance(r.get("current_price"), (int, float))
        and r["current_price"] < 0
        for r in data["records"]
        if _is_corrupt_marker(r)
    )


def test_unknown_type_raises(tmp_path):
    try:
        generate_messy(count=10, types=["not_a_type"], seed=1, output_dir=tmp_path)
    except ValueError as exc:
        assert "not_a_type" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected ValueError for unknown type")


def test_default_output_dir_is_project_synthetic(tmp_path, monkeypatch):
    # The default directory is the project's data/synthetic; check the
    # file lands there and clean it up afterwards.
    from cryptopulse.generator import messy as messy_mod

    path = generate_messy(count=5, seed=99)
    try:
        assert path.parent.name == "synthetic"
        assert path.name == "messy_99.json"
        assert path.exists()
    finally:
        path.unlink(missing_ok=True)
