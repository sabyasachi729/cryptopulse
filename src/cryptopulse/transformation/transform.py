"""Transformation layer for CryptoPulse.

Converts raw input dicts (CoinGecko market objects, synthetic rows, or CSV
rows) into normalized records with the exact field names the storage layer
depends on. Records that cannot be parsed at all are returned as errors
(for quarantine) and are never silently dropped.
"""

from __future__ import annotations

import math
import numbers
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

import pandas as pd

# CoinGecko field name -> normalized field name.
_FIELD_MAP = {
    "id": "coin_id",
    "symbol": "symbol",
    "name": "name",
    "current_price": "price",
    "market_cap": "market_cap",
    "total_volume": "total_volume",
    "price_change_24h": "price_change_24h",
    "price_change_percentage_24h": "price_change_percentage_24h",
    "high_24h": "high_24h",
    "low_24h": "low_24h",
    "last_updated": "observed_at",
}

# Normalized names are also accepted as input keys (e.g. CSV rows that
# already use the normalized naming).
_NORMALIZED_FIELDS = {
    "coin_id",
    "symbol",
    "name",
    "price",
    "market_cap",
    "total_volume",
    "price_change_24h",
    "price_change_percentage_24h",
    "high_24h",
    "low_24h",
    "observed_at",
}

_NUMERIC_FIELDS = (
    "price",
    "market_cap",
    "total_volume",
    "price_change_24h",
    "price_change_percentage_24h",
    "high_24h",
    "low_24h",
)

# Strings that mean "no value" for optional numerics.
_NULL_STRINGS = {"", "n/a", "na", "null", "none", "nan", "nil", "-"}
# Common non-ISO timestamp formats tried after pd.to_datetime fails.
_COMMON_FORMATS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%d",
    "%d/%m/%Y %H:%M:%S",
    "%d/%m/%Y",
    "%m/%d/%Y %H:%M:%S",
    "%m/%d/%Y",
    "%Y/%m/%d %H:%M:%S",
    "%Y/%m/%d",
    "%d-%m-%Y %H:%M:%S",
    "%d-%m-%Y",
)

VALID_SOURCES = ("coingecko", "synthetic", "file")


@dataclass
class TransformResult:
    """Outcome of transforming a batch of raw records."""

    records: list[dict] = field(default_factory=list)
    errors: list[dict] = field(default_factory=list)
    # Each error: {"record": <original dict>, "error": <message>}.


def _coerce_decimal(value) -> Decimal | None:
    """Coerce a raw value to Decimal, or None if it means 'missing'.

    Never invents a value: unparseable / null-like input returns None and
    missing money values are never filled with 0.
    """
    if value is None:
        return None
    if isinstance(value, bool):
        # Booleans are not money; treat as missing, not as 0/1.
        return None
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    if isinstance(value, numbers.Number):
        # Covers int/float and numpy int64/float64 (pandas coercion output).
        if isinstance(value, numbers.Real) and (
            math.isnan(float(value)) or math.isinf(float(value))
        ):
            return None
        return Decimal(str(value))
    if isinstance(value, str):
        text = value.strip().replace(",", "")
        if text.lower() in _NULL_STRINGS:
            return None
        try:
            return Decimal(text)
        except InvalidOperation:
            return None
    return None


def _parse_timestamp(value) -> datetime | None:
    """Parse a timestamp into a tz-aware UTC datetime, or None.

    Accepts ISO 8601 (with Z or offset), epoch seconds, epoch
    milliseconds, and common human formats. Naive results are assumed UTC.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    if isinstance(value, bool):
        return None
    if isinstance(value, pd.Timestamp):
        dt = value.to_pydatetime()
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    if isinstance(value, (int, float)):
        if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
            return None
        num = float(value)
        # Epoch milliseconds are ~1e12, epoch seconds ~1e9.
        if abs(num) >= 1e12:
            unit = "ms"
        elif abs(num) >= 1e9:
            unit = "s"
        else:
            # Small numbers are not plausible epochs; try as-is anyway.
            unit = "s"
        try:
            ts = pd.to_datetime(num, unit=unit, utc=True)
        except (ValueError, OverflowError, TypeError):
            return None
        if pd.isna(ts):
            return None
        return ts.to_pydatetime()
    if isinstance(value, str):
        text = value.strip()
        if not text or text.lower() in _NULL_STRINGS:
            return None
        # Purely numeric string: epoch seconds or milliseconds.
        if re.fullmatch(r"-?\d+(\.\d+)?", text):
            return _parse_timestamp(float(text))
        try:
            ts = pd.to_datetime(text, utc=True, format="mixed")
        except (ValueError, TypeError):
            ts = pd.NaT
        if pd.isna(ts):
            for fmt in _COMMON_FORMATS:
                try:
                    dt = datetime.strptime(text, fmt)
                    return dt.replace(tzinfo=timezone.utc)
                except ValueError:
                    continue
            return None
        return ts.to_pydatetime()
    return None


def _pick(row: dict, normalized: str, coingecko: str):
    """Return the raw value for a field, preferring the CoinGecko key."""
    if coingecko in row and row[coingecko] is not None:
        return row[coingecko]
    return row.get(normalized)


def transform_records(
    records: list[dict],
    source: str,
    currency: str = "usd",
    collected_at: datetime | None = None,
) -> TransformResult:
    """Normalize a list of raw dicts into storage-ready records.

    Parameters
    ----------
    records:
        Raw dicts: CoinGecko market objects, synthetic rows, or CSV rows.
    source:
        "coingecko" | "synthetic" | "file".
    currency:
        Quote currency, default "usd".
    collected_at:
        Pipeline collection time (tz-aware UTC). Defaults to now.

    Returns
    -------
    TransformResult with `.records` (normalized dicts) and `.errors`
    ({"record": original, "error": message}) for inputs that could not be
    parsed at all. Errors go to quarantine, never silently dropped.
    """
    if source not in VALID_SOURCES:
        raise ValueError(f"source must be one of {VALID_SOURCES}, got {source!r}")
    if collected_at is None:
        collected_at = datetime.now(timezone.utc)
    elif collected_at.tzinfo is None:
        collected_at = collected_at.replace(tzinfo=timezone.utc)

    result = TransformResult()
    if not records:
        return result

    # --- Vectorized numeric cleaning with pandas -------------------------
    # Build a frame of the mapped raw values so numeric coercion happens
    # in bulk (pd.to_numeric with errors="coerce") instead of per row.
    mapped_rows: list[dict] = []
    for rec in records:
        if not isinstance(rec, dict):
            result.errors.append(
                {"record": rec, "error": "record is not a dict"}
            )
            mapped_rows.append(None)
            continue
        row: dict = {}
        for cg_key, norm_key in _FIELD_MAP.items():
            row[norm_key] = _pick(rec, norm_key, cg_key)
        mapped_rows.append(row)

    frame = pd.DataFrame(
        [r if r is not None else {} for r in mapped_rows],
        columns=list(_FIELD_MAP.values()),
    )
    for col in _NUMERIC_FIELDS:
        frame[col] = pd.to_numeric(frame[col], errors="coerce")

    # --- Per-record assembly ---------------------------------------------
    for i, raw in enumerate(records):
        if mapped_rows[i] is None:
            continue  # already recorded as an error above
        row = frame.iloc[i]

        coin_id = row["coin_id"]
        coin_id = str(coin_id).strip() if coin_id is not None and not (
            isinstance(coin_id, float) and math.isnan(coin_id)
        ) else None
        if not coin_id:
            result.errors.append(
                {"record": raw, "error": "missing coin_id: record cannot be identified"}
            )
            continue

        symbol = row["symbol"]
        symbol = (
            str(symbol).strip().upper()
            if symbol is not None
            and not (isinstance(symbol, float) and math.isnan(symbol))
            else None
        )
        if not symbol:
            result.errors.append(
                {"record": raw, "error": "missing symbol: record cannot be identified"}
            )
            continue

        name = row["name"]
        if name is None or (isinstance(name, float) and math.isnan(name)):
            name = None
        else:
            name = str(name).strip() or None

        # observed_at: prefer the raw value (epoch ints/floats survive
        # DataFrame coercion poorly); fall back to the mapped value.
        raw_ts = mapped_rows[i]["observed_at"]
        observed_at = _parse_timestamp(raw_ts)
        if observed_at is None:
            result.errors.append(
                {
                    "record": raw,
                    "error": f"unparseable observed_at timestamp: {raw_ts!r}",
                }
            )
            continue

        normalized = {
            "coin_id": coin_id,
            "symbol": symbol,
            "name": name,
            "price": _coerce_decimal(row["price"])
            if not (isinstance(row["price"], float) and math.isnan(row["price"]))
            else None,
            "market_cap": _coerce_decimal(row["market_cap"])
            if not (isinstance(row["market_cap"], float) and math.isnan(row["market_cap"]))
            else None,
            "total_volume": _coerce_decimal(row["total_volume"])
            if not (isinstance(row["total_volume"], float) and math.isnan(row["total_volume"]))
            else None,
            "price_change_24h": _coerce_decimal(row["price_change_24h"])
            if not (isinstance(row["price_change_24h"], float) and math.isnan(row["price_change_24h"]))
            else None,
            "price_change_percentage_24h": _coerce_decimal(row["price_change_percentage_24h"])
            if not (isinstance(row["price_change_percentage_24h"], float) and math.isnan(row["price_change_percentage_24h"]))
            else None,
            "high_24h": _coerce_decimal(row["high_24h"])
            if not (isinstance(row["high_24h"], float) and math.isnan(row["high_24h"]))
            else None,
            "low_24h": _coerce_decimal(row["low_24h"])
            if not (isinstance(row["low_24h"], float) and math.isnan(row["low_24h"]))
            else None,
            "observed_at": observed_at,
            "collected_at": collected_at,
            "source": source,
            "currency": currency,
        }
        result.records.append(normalized)

    return result
