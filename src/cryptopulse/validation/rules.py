"""Data-quality validation rules for CryptoPulse.

Every rule is explainable: each failure carries its rule id, description,
severity and a human-readable message. Errors REJECT a record, warnings
only flag it (WARN outcome). One bad record never kills a batch.
"""

from __future__ import annotations

import math
import numbers
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Callable

import pandas as pd

DEFAULT_THRESHOLDS = {"warn_price_change_pct": 50.0}

_COIN_ID_RE = re.compile(r"^[a-z0-9][a-z0-9-]*$")
_SYMBOL_RE = re.compile(r"^[A-Z]{2,10}$")


@dataclass
class Rule:
    """A single data-quality rule."""

    id: str
    name: str
    description: str
    severity: str  # "error" | "warning"
    check: Callable[[dict], str | None]  # None = pass, message = fail


@dataclass
class ValidationResult:
    """Outcome of validating one record."""

    record: dict
    outcome: str  # "ACCEPT" | "REJECT" | "WARN"
    failures: list[dict] = field(default_factory=list)
    # Each failure: {"rule_id", "description", "severity", "message"}.


@dataclass
class BatchValidationResult:
    """Outcome of validating a batch of records."""

    accepted: list[ValidationResult] = field(default_factory=list)
    rejected: list[ValidationResult] = field(default_factory=list)
    warned: list[ValidationResult] = field(default_factory=list)

    @property
    def total(self) -> int:
        return len(self.accepted) + len(self.rejected) + len(self.warned)

    @property
    def counts(self) -> dict:
        return {
            "total": self.total,
            "accepted": len(self.accepted),
            "rejected": len(self.rejected),
            "warned": len(self.warned),
        }


# --- Helpers ---------------------------------------------------------------

def _as_decimal(value) -> Decimal | None:
    """Return value as Decimal if it is a real number, else None."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    if isinstance(value, numbers.Number):
        # Covers int/float and numpy int64/float64.
        if isinstance(value, numbers.Real) and (
            math.isnan(float(value)) or math.isinf(float(value))
        ):
            return None
        return Decimal(str(value))
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            d = Decimal(text)
        except Exception:
            return None
        return d if d.is_finite() else None
    return None


def _is_number(value) -> bool:
    return _as_decimal(value) is not None


def _as_datetime(value) -> datetime | None:
    """Return value as a tz-aware UTC datetime, or None if unparseable."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    if isinstance(value, pd.Timestamp):
        dt = value.to_pydatetime()
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            ts = pd.to_datetime(text, utc=True, format="mixed")
        except (ValueError, TypeError):
            return None
        return None if pd.isna(ts) else ts.to_pydatetime()
    return None


# --- Rule checks (each returns None on pass, a message on fail) -----------

def _check_r001(record: dict) -> str | None:
    coin_id = record.get("coin_id")
    if not isinstance(coin_id, str) or not coin_id.strip():
        return "coin_id is missing or empty"
    if not _COIN_ID_RE.match(coin_id.strip()):
        return f"coin_id {coin_id!r} is not a valid identifier (lowercase letters, digits, hyphens)"
    return None


def _check_r002(record: dict) -> str | None:
    symbol = record.get("symbol")
    if not isinstance(symbol, str) or not symbol.strip():
        return "symbol is missing or empty"
    if not _SYMBOL_RE.match(symbol.strip()):
        return f"symbol {symbol!r} must be 2-10 uppercase letters"
    return None


def _check_r003(record: dict) -> str | None:
    name = record.get("name")
    if not isinstance(name, str) or not name.strip():
        return "name is missing or empty"
    return None


def _check_r004(record: dict) -> str | None:
    if not _is_number(record.get("price")):
        return f"price is missing or not numeric: {record.get('price')!r}"
    return None


def _check_r005(record: dict) -> str | None:
    price = _as_decimal(record.get("price"))
    if price is None:
        return None  # R004 already reports a missing/non-numeric price.
    if price <= 0:
        return f"price must be > 0, got {price}"
    return None


def _check_r006(record: dict) -> str | None:
    price = record.get("price")
    if price is None:
        return None  # R004 covers it.
    if isinstance(price, Decimal):
        if not price.is_finite():
            return f"price is not finite: {price}"
        return None
    if isinstance(price, float) and (math.isnan(price) or math.isinf(price)):
        return f"price is not finite: {price}"
    if isinstance(price, str):
        low = price.strip().lower()
        if low in {"inf", "+inf", "-inf", "infinity", "nan"}:
            return f"price is not finite: {price!r}"
    return None


def _check_r007(record: dict) -> str | None:
    mc = _as_decimal(record.get("market_cap"))
    if record.get("market_cap") is None:
        return None
    if mc is None:
        return None  # Not a number at all; not this rule's job.
    if mc < 0:
        return f"market_cap must be >= 0, got {mc}"
    return None


def _check_r008(record: dict) -> str | None:
    vol = _as_decimal(record.get("total_volume"))
    if record.get("total_volume") is None:
        return None
    if vol is None:
        return None
    if vol < 0:
        return f"total_volume must be >= 0, got {vol}"
    return None


def _check_r009(record: dict) -> str | None:
    observed = _as_datetime(record.get("observed_at"))
    if observed is None:
        return f"observed_at is missing or not a valid timestamp: {record.get('observed_at')!r}"
    now = datetime.now(timezone.utc)
    if observed > now + timedelta(hours=1):
        return f"observed_at {observed.isoformat()} is more than 1 hour in the future"
    return None


def _check_r011(record: dict) -> str | None:
    high = _as_decimal(record.get("high_24h"))
    low = _as_decimal(record.get("low_24h"))
    if high is None or low is None:
        return None
    if high < low:
        return f"high_24h ({high}) is less than low_24h ({low})"
    return None


def _make_r012(thresholds: dict) -> Callable[[dict], str | None]:
    limit = float(thresholds.get("warn_price_change_pct", 50.0))

    def check(record: dict) -> str | None:
        pct = _as_decimal(record.get("price_change_percentage_24h"))
        if pct is None:
            return None
        if abs(pct) > Decimal(str(limit)):
            return (
                f"price_change_percentage_24h {pct}% exceeds warning "
                f"threshold of {limit}%"
            )
        return None

    return check


def _check_r013(record: dict) -> str | None:
    mc = _as_decimal(record.get("market_cap"))
    price = _as_decimal(record.get("price"))
    if mc is None or price is None:
        return None
    if mc < price:
        return f"market_cap ({mc}) is less than price ({price})"
    return None


def _check_r014(record: dict) -> str | None:
    change = _as_decimal(record.get("price_change_24h"))
    pct = _as_decimal(record.get("price_change_percentage_24h"))
    if change is None or pct is None or change == 0 or pct == 0:
        return None
    if (change > 0) != (pct > 0):
        return (
            f"price_change_24h ({change}) and price_change_percentage_24h "
            f"({pct}%) disagree in sign"
        )
    return None


def build_rules(thresholds: dict | None = None) -> list[Rule]:
    """Return the full rule set, with thresholds applied to R012."""
    thresholds = {**DEFAULT_THRESHOLDS, **(thresholds or {})}
    return [
        Rule("R001", "coin_id valid",
             "coin_id present and a valid identifier (non-empty, ^[a-z0-9][a-z0-9-]*$)",
             "error", _check_r001),
        Rule("R002", "symbol valid",
             "symbol present, 2-10 uppercase letters",
             "error", _check_r002),
        Rule("R003", "name present",
             "name present and non-empty",
             "error", _check_r003),
        Rule("R004", "price present and numeric",
             "price present and numeric",
             "error", _check_r004),
        Rule("R005", "price positive",
             "price > 0",
             "error", _check_r005),
        Rule("R006", "price finite",
             "price finite (not inf/nan)",
             "error", _check_r006),
        Rule("R007", "market_cap non-negative",
             "market_cap is None or >= 0",
             "error", _check_r007),
        Rule("R008", "total_volume non-negative",
             "total_volume is None or >= 0",
             "error", _check_r008),
        Rule("R009", "observed_at valid and not future",
             "observed_at is a valid timestamp and not more than 1 hour in the future",
             "error", _check_r009),
        # R010 (duplicate within batch) is enforced by validate_batch only;
        # a single record has no batch context, so it is not in this list.
        Rule("R011", "high >= low",
             "high_24h >= low_24h when both present",
             "warning", _check_r011),
        Rule("R012", "large daily move",
             "|price_change_percentage_24h| > warn_price_change_pct threshold",
             "warning", _make_r012(thresholds)),
        Rule("R013", "market_cap >= price",
             "market_cap present and market_cap < price warns",
             "warning", _check_r013),
        Rule("R014", "change sign agreement",
             "price_change_24h and price_change_percentage_24h agree in sign",
             "warning", _check_r014),
    ]


RULES = build_rules()

_DUPLICATE_RULE = Rule(
    "R010", "duplicate within batch",
    "duplicate (source, coin_id, observed_at) within the batch",
    "error",
    lambda record: None,  # enforced by validate_batch, not by a per-record check
)


def _evaluate(record: dict, rules: list[Rule]) -> ValidationResult:
    failures = []
    for rule in rules:
        try:
            message = rule.check(record)
        except Exception as exc:  # one rule failing must not kill validation
            message = f"rule check raised {type(exc).__name__}: {exc}"
        if message is not None:
            failures.append(
                {
                    "rule_id": rule.id,
                    "description": rule.description,
                    "severity": rule.severity,
                    "message": message,
                }
            )
    if any(f["severity"] == "error" for f in failures):
        outcome = "REJECT"
    elif failures:
        outcome = "WARN"
    else:
        outcome = "ACCEPT"
    return ValidationResult(record=record, outcome=outcome, failures=failures)


def validate_record(record: dict, thresholds: dict | None = None) -> ValidationResult:
    """Validate one record (rules R001-R009, R011-R014).

    R010 (duplicate within batch) needs batch context and is only enforced
    by validate_batch.
    """
    return _evaluate(record, build_rules(thresholds))


def validate_batch(
    records: list[dict], thresholds: dict | None = None
) -> BatchValidationResult:
    """Validate a batch. A second record with the same
    (source, coin_id, observed_at) is REJECT (rule R010). One bad record
    never kills the batch.
    """
    rules = build_rules(thresholds)
    batch_result = BatchValidationResult()
    seen: set[tuple] = set()
    for record in records:
        outcome = _evaluate(record, rules)
        key = (
            record.get("source"),
            record.get("coin_id"),
            _as_datetime(record.get("observed_at")),
        )
        if key in seen and key[1] is not None and key[2] is not None:
            outcome.failures.append(
                {
                    "rule_id": _DUPLICATE_RULE.id,
                    "description": _DUPLICATE_RULE.description,
                    "severity": "error",
                    "message": (
                        f"duplicate of an earlier record with source={key[0]!r}, "
                        f"coin_id={key[1]!r}, observed_at={key[2].isoformat()}"
                    ),
                }
            )
            outcome.outcome = "REJECT"
        seen.add(key)
        if outcome.outcome == "ACCEPT":
            batch_result.accepted.append(outcome)
        elif outcome.outcome == "REJECT":
            batch_result.rejected.append(outcome)
        else:
            batch_result.warned.append(outcome)
    return batch_result
