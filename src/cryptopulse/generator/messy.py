"""Synthetic messy-data generator for CryptoPulse.

Builds clearly labelled synthetic CoinGecko-shaped records and corrupts
a controlled fraction of them, so the validation rules, quarantine and
quality reports can be exercised without ever touching real market data.

Every file written here is synthetic by construction:

* the top-level JSON carries ``"source": "synthetic"`` (plus the seed,
  the corruption settings and a ``corrupted_count``), and
* the pipeline therefore treats these rows as ``source='synthetic'``,
  never as real observations.

Reproducibility: the same ``seed`` always produces a byte-identical
file. Timestamps are anchored to a fixed synthetic date
(2026-11-29T12:00:00Z) plus a per-record offset, never to the wall
clock, so two runs with the same seed cannot differ. Nothing here
calls the live CoinGecko API.
"""

from __future__ import annotations

import copy
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

from ..config import PROJECT_ROOT

# Fixed synthetic anchor: all generated timestamps derive from this,
# which is what makes output reproducible for a given seed.
ANCHOR = datetime(2026, 11, 29, 12, 0, 0, tzinfo=timezone.utc)

# The five default coins, with plausible (synthetic, not live) prices.
# (coingecko id, symbol, name, plausible price USD, plausible market cap USD)
BASE_COINS: list[tuple[str, str, str, float, float]] = [
    ("bitcoin", "BTC", "Bitcoin", 97_000.0, 1_920_000_000_000.0),
    ("ethereum", "ETH", "Ethereum", 3_200.0, 385_000_000_000.0),
    ("solana", "SOL", "Solana", 185.0, 88_000_000_000.0),
    ("dogecoin", "DOGE", "Dogecoin", 0.18, 26_000_000_000.0),
    ("ripple", "XRP", "Ripple", 2.10, 120_000_000_000.0),
]

#: The 18 corruption types, in the order used by the project brief.
CORRUPTION_TYPES: list[str] = [
    "missing_name",                 # 1
    "missing_symbol",               # 2
    "missing_price",                # 3
    "negative_price",               # 4
    "price_as_string",              # 5
    "invalid_numerics",             # 6
    "infinite_values",              # 7
    "duplicate_records",            # 8
    "incorrect_timestamps",         # 9
    "inconsistent_timestamp_formats",  # 10
    "unexpected_columns",           # 11
    "missing_columns",              # 12
    "invalid_json_structures",      # 13
    "inconsistent_identifiers",     # 14
    "extreme_market_values",        # 15
    "corrupted_records",            # 16
    "empty_dataset",                # 17 (only meaningful with count=0)
    "unexpected_nulls",             # 18
]

# Friendly aliases accepted in the ``types`` argument / CLI --types.
_ALIASES = {
    "missing-name": "missing_name",
    "missing-symbol": "missing_symbol",
    "missing-price": "missing_price",
    "negative-price": "negative_price",
    "price-as-string": "price_as_string",
    "string-price": "price_as_string",
    "invalid-numerics": "invalid_numerics",
    "invalid-numeric": "invalid_numerics",
    "infinite": "infinite_values",
    "inf": "infinite_values",
    "duplicates": "duplicate_records",
    "duplicate": "duplicate_records",
    "bad-timestamps": "incorrect_timestamps",
    "incorrect-timestamps": "incorrect_timestamps",
    "timestamp-formats": "inconsistent_timestamp_formats",
    "inconsistent-timestamp-formats": "inconsistent_timestamp_formats",
    "extra-columns": "unexpected_columns",
    "unexpected-columns": "unexpected_columns",
    "missing-columns": "missing_columns",
    "invalid-json": "invalid_json_structures",
    "invalid-json-structures": "invalid_json_structures",
    "bad-ids": "inconsistent_identifiers",
    "inconsistent-identifiers": "inconsistent_identifiers",
    "extreme-values": "extreme_market_values",
    "extreme-market-values": "extreme_market_values",
    "corrupted": "corrupted_records",
    "corrupted-records": "corrupted_records",
    "empty": "empty_dataset",
    "empty-dataset": "empty_dataset",
    "nulls": "unexpected_nulls",
    "unexpected-nulls": "unexpected_nulls",
}


def _normalise_types(types: Optional[list[str]]) -> list[str]:
    """Normalise requested type names, raising on unknown names."""
    if types is None:
        return list(CORRUPTION_TYPES)
    normalised: list[str] = []
    for raw in types:
        key = str(raw).strip().lower().replace(" ", "_")
        name = _ALIASES.get(key, key)
        if name not in CORRUPTION_TYPES:
            raise ValueError(
                f"unknown corruption type {raw!r}; valid types: "
                + ", ".join(CORRUPTION_TYPES)
            )
        if name not in normalised:
            normalised.append(name)
    return normalised


def _base_record(rng: random.Random, index: int, seed: int = 42) -> dict:
    """One valid CoinGecko-shaped record for the 5 default coins.

    The observation time is the fixed anchor shifted back by
    ``seed % 12`` hours, plus a per-record offset, so different seeds
    are different observations (no false duplicates across seeds)
    while the same seed always gives the same timestamps.
    """
    coin_id, symbol, name, base_price, base_mc = BASE_COINS[index % len(BASE_COINS)]
    price = round(base_price * (1.0 + rng.uniform(-0.05, 0.05)), 8)
    market_cap = round(base_mc * (1.0 + rng.uniform(-0.03, 0.03)), 2)
    total_volume = round(market_cap * rng.uniform(0.01, 0.05), 2)
    pct = round(rng.uniform(-8.0, 8.0), 4)
    change = round(price * pct / 100.0, 8)
    high = round(price * (1.0 + rng.uniform(0.0, 0.03)), 8)
    low = round(price * (1.0 - rng.uniform(0.0, 0.03)), 8)
    observed = ANCHOR - timedelta(hours=int(seed) % 12) + timedelta(seconds=index * 61)
    return {
        "id": coin_id,
        "symbol": symbol.lower(),
        "name": name,
        "current_price": price,
        "market_cap": market_cap,
        "total_volume": total_volume,
        "price_change_24h": change,
        "price_change_percentage_24h": pct,
        "high_24h": high,
        "low_24h": low,
        "last_updated": observed.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def _corrupt(record: dict, corruption: str, rng: random.Random):
    """Apply one corruption type to a copy of ``record`` (in place).

    Returns the (possibly non-dict) corrupted record.
    """
    if corruption == "missing_name":
        record.pop("name", None)
    elif corruption == "missing_symbol":
        record.pop("symbol", None)
    elif corruption == "missing_price":
        record.pop("current_price", None)
    elif corruption == "negative_price":
        record["current_price"] = -round(abs(float(record["current_price"]))
                                         * rng.uniform(0.5, 2.0), 2)
    elif corruption == "price_as_string":
        record["current_price"] = f"{record['current_price']:.2f}"
    elif corruption == "invalid_numerics":
        record["market_cap"] = "abc"
    elif corruption == "infinite_values":
        # The string form keeps the file strict, valid JSON; the
        # transform layer coerces it to a missing (non-finite) price.
        record["current_price"] = "Infinity"
    elif corruption == "incorrect_timestamps":
        record["last_updated"] = rng.choice(
            ["1999-01-01T00:00:00Z", "2999-01-01T00:00:00Z"]
        )
    elif corruption == "inconsistent_timestamp_formats":
        record["last_updated"] = rng.choice(
            [
                1_700_000_000,                    # epoch seconds (int)
                1_700_000_000_000,                # epoch milliseconds (int)
                "12/03/2024",                     # day/month/year
                "2024-03-12 10:00:00",            # space-separated, no zone
            ]
        )
    elif corruption == "unexpected_columns":
        record["unexpected_column"] = "surprise value"
        record["random_extra_field"] = 12345
    elif corruption == "missing_columns":
        record.pop("market_cap", None)
        record.pop("total_volume", None)
    elif corruption == "invalid_json_structures":
        # A bare string / list instead of a dict. Representable inside
        # the JSON file; the transform layer reports it as an error and
        # the pipeline quarantines it.
        return rng.choice(
            ["this is not a record", ["bitcoin", 12_345, "garbled"]]
        )
    elif corruption == "inconsistent_identifiers":
        record["id"] = rng.choice(["Bitcoin", "BTC"])
    elif corruption == "extreme_market_values":
        record["current_price"] = rng.choice([0.000001, 10_000_000.0])
    elif corruption == "corrupted_records":
        # Garbled / mixed-type row: a dict where money should be, an
        # integer where a name should be.
        record["current_price"] = {"amount": 12_345, "currency": "USD"}
        record["name"] = 12_345
    elif corruption == "unexpected_nulls":
        field = rng.choice(
            ["name", "market_cap", "total_volume", "price_change_24h"]
        )
        record[field] = None
    elif corruption == "empty_dataset":
        # Only meaningful when count == 0; a no-op for a single record.
        pass
    return record


def _default_output_dir() -> Path:
    return PROJECT_ROOT / "data" / "synthetic"


def _write_file(payload: dict, output_dir: Path, filename: str) -> Path:
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    path = output_dir / filename
    with path.open("w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2, ensure_ascii=False)
        fh.write("\n")
    return path


def generate_messy(
    count: int = 100,
    corruption_pct: float = 0.3,
    types: Optional[list[str]] = None,
    seed: int = 42,
    output_dir: Optional[str | Path] = None,
) -> Path:
    """Generate a synthetic messy dataset and write it as JSON.

    Args:
        count: Records to generate (0 writes a valid empty file).
        corruption_pct: Fraction of records to corrupt, 0-1.
        types: Corruption types to apply (names from CORRUPTION_TYPES);
            None applies all 18 types in proportion (``empty_dataset``
            only applies when ``count`` is 0).
        seed: Random seed; the same seed gives a byte-identical file.
        output_dir: Directory for the file (default: data/synthetic/).

    Returns:
        Path of the file written (``messy_<seed>.json``).
    """
    if seed is None:
        seed = 42
    if count < 0:
        raise ValueError(f"count must be >= 0, got {count}")
    if not 0.0 <= corruption_pct <= 1.0:
        raise ValueError(f"corruption_pct must be 0-1, got {corruption_pct}")
    requested = _normalise_types(types)
    # Per-record corruption excludes empty_dataset (count == 0 only).
    per_record_types = [t for t in requested if t != "empty_dataset"]

    rng = random.Random(seed)
    records: list = [_base_record(rng, i, seed) for i in range(count)]
    corrupted_count = 0

    if count > 0 and corruption_pct > 0.0 and per_record_types:
        n_corrupt = min(count, int(round(count * corruption_pct)))
        indices = rng.sample(range(count), n_corrupt)
        # Round-robin through the requested types, shuffled so the
        # assignment is not positional.
        cycle = list(per_record_types)
        rng.shuffle(cycle)
        duplicate_indices: list[int] = []
        for k, idx in enumerate(indices):
            corruption = cycle[k % len(cycle)]
            if corruption == "duplicate_records":
                duplicate_indices.append(idx)
                continue
            records[idx] = _corrupt(records[idx], corruption, rng)
            corrupted_count += 1
        # Duplicates last, copying a final record so the pair is exact.
        for idx in duplicate_indices:
            records[idx] = copy.deepcopy(rng.choice(records))
            corrupted_count += 1

    generated_at = (ANCHOR + timedelta(seconds=int(seed))).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    payload = {
        "source": "synthetic",
        "generated_at": generated_at,
        "seed": seed,
        "count": count,
        "corruption_pct": corruption_pct,
        "types_applied": requested,
        "corrupted_count": corrupted_count,
        "records": records,
    }
    out_dir = Path(output_dir) if output_dir is not None else _default_output_dir()
    return _write_file(payload, out_dir, f"messy_{seed}.json")


def generate_clean_baseline(
    count: int = 100,
    seed: int = 42,
    output_dir: Optional[str | Path] = None,
) -> Path:
    """Generate a synthetic clean baseline (zero corruption) as JSON.

    Same valid base records as :func:`generate_messy`, with no corruption
    applied, so the pipeline should accept every record. Same seed gives
    a byte-identical file.

    Returns:
        Path of the file written (``clean_baseline_<seed>.json``).
    """
    if seed is None:
        seed = 42
    if count < 0:
        raise ValueError(f"count must be >= 0, got {count}")
    rng = random.Random(seed)
    records = [_base_record(rng, i, seed) for i in range(count)]
    generated_at = (ANCHOR + timedelta(seconds=int(seed))).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    payload = {
        "source": "synthetic",
        "generated_at": generated_at,
        "seed": seed,
        "count": count,
        "corruption_pct": 0.0,
        "types_applied": [],
        "corrupted_count": 0,
        "records": records,
    }
    out_dir = Path(output_dir) if output_dir is not None else _default_output_dir()
    return _write_file(payload, out_dir, f"clean_baseline_{seed}.json")


__all__ = [
    "ANCHOR",
    "BASE_COINS",
    "CORRUPTION_TYPES",
    "generate_clean_baseline",
    "generate_messy",
]
