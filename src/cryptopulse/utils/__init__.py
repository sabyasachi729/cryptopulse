"""Small shared helpers: UTC timestamps, run ids, safe JSON handling."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any


def utc_now() -> datetime:
    """Return the current time as a tz-aware UTC datetime."""
    return datetime.now(timezone.utc)


def new_run_id() -> str:
    """Return a new pipeline run id (uuid4 hex, 32 chars)."""
    return uuid.uuid4().hex


def to_jsonable(value: Any) -> Any:
    """Recursively convert a value to something ``json.dumps`` can handle.

    Decimals become strings (no precision loss), datetimes become ISO
    strings, Paths become strings, sets become sorted lists.
    """
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, dict):
        return {str(k): to_jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_jsonable(v) for v in value]
    if isinstance(value, (set, frozenset)):
        return sorted(to_jsonable(v) for v in value)
    return value


def safe_json_dumps(value: Any, **kwargs: Any) -> str:
    """``json.dumps`` that never fails on Decimal/datetime/Path values."""
    return json.dumps(to_jsonable(value), **kwargs)


def safe_json_loads(text: str) -> Any:
    """``json.loads`` wrapper (kept symmetric with :func:`safe_json_dumps`)."""
    return json.loads(text)


__all__ = ["utc_now", "new_run_id", "to_jsonable", "safe_json_dumps", "safe_json_loads"]
