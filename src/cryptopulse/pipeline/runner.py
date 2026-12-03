"""ETL pipeline runner for CryptoPulse.

Runs the 14-step pipeline in order:

    1. init run (``pipeline_runs`` row, RUNNING)
    2. load config
    3. extract
    4. preserve raw (DB ``raw_ingestion`` row + raw JSON file)
    5. verify ingestion integrity (stored count == payload count)
    6. transform
    7. validate
    8. separate accepted / rejected / duplicates
    9. load accepted (batch insert; unique-constraint conflicts count
       as duplicates and are skipped — history is never overwritten)
    10. store rejected
    11. prune prices older than the retention window (live data)
    12. quality report (``reports/<run_id>_quality.json`` and ``.md``)
    13. record metrics (update ``pipeline_runs`` + ``data_quality_results``)
    14. finalize status

Status definitions (exact):

* ``SUCCESS`` = extraction OK, all records processed, load committed,
  zero unexpected errors. Records rejected by quality rules do NOT by
  themselves make a run partial — they are handled by design.
* ``PARTIAL_SUCCESS`` = at least one record was loaded, but something
  failed (e.g. extraction returned fewer coins than requested, a batch
  failed and was rolled back, or zero records were extracted).
* ``FAILED`` = no trustworthy load happened (API unreachable, DB
  unavailable, or every record rejected/errored).

Never report SUCCESS when only part of the required work succeeded.

Dry-run mode runs every step including validation and the quality
report, but commits NOTHING to the database and marks the report
``dry_run=true``.

Re-running the same raw payload is idempotent: the unique constraint
on (source, coin_id, observed_at) makes the rows duplicates, 0 new
rows are inserted, and the run is still SUCCESS.
"""

from __future__ import annotations

import json
import traceback
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Optional

from sqlalchemy.exc import IntegrityError

from ..monitoring.logging_config import get_logger, setup_logging
from ..storage.database import (
    PROJECT_ROOT,
    create_engine_for,
    init_db,
    prune_prices_older_than,
    resolve_database_url,
    session_factory,
)
from ..storage.models import (
    CryptoPrice,
    Cryptocurrency,
    DataQualityResult,
    PipelineError,
    PipelineRun,
    RawIngestion,
    RejectedRecord,
)
from ..utils import new_run_id, safe_json_dumps, to_jsonable, utc_now

logger = get_logger(__name__)

# STATUS DEFINITIONS (see module docstring):
#   SUCCESS = extraction OK, all records processed, load committed,
#             zero unexpected errors (quality rejections do NOT make
#             a run partial — they are handled by design).
#   PARTIAL_SUCCESS = at least one record loaded, but something failed
#             (fewer coins than requested, a batch failed/rolled back,
#             or zero records extracted).
#   FAILED = no trustworthy load happened (API unreachable, DB
#             unavailable, or every record rejected/errored).

VALID_SOURCES = ("api", "synthetic", "file")
# Runner source -> transformation/validation source name.
_TRANSFORM_SOURCE = {"api": "coingecko", "synthetic": "synthetic", "file": "file"}

_NUMERIC_FIELDS = (
    "price",
    "market_cap",
    "total_volume",
    "price_change_24h",
    "price_change_percentage_24h",
    "high_24h",
    "low_24h",
)


@dataclass
class RunSummary:
    """Summary returned by :meth:`PipelineRunner.run`."""

    run_id: str
    status: str  # SUCCESS / PARTIAL_SUCCESS / FAILED
    counts: dict = field(default_factory=dict)
    duration_seconds: float = 0.0
    message: str = ""


@dataclass
class _FallbackSettings:
    """Minimal settings used only if ``cryptopulse.config`` is unavailable."""

    coins: list = field(default_factory=lambda: ["bitcoin", "ethereum"])
    currency: str = "usd"
    api_base_url: str = "https://api.coingecko.com/api/v3"
    timeout_seconds: int = 15
    max_retries: int = 3
    backoff_factor: float = 2.0
    rate_limit_calls_per_minute: int = 30
    database_url: Optional[str] = None
    batch_size: int = 100
    schedule_interval_minutes: int = 5
    retention_minutes: int = 5
    data_dir: Path = PROJECT_ROOT / "data"
    raw_dir: Path = PROJECT_ROOT / "data" / "raw"
    synthetic_dir: Path = PROJECT_ROOT / "data" / "synthetic"
    processed_dir: Path = PROJECT_ROOT / "data" / "processed"
    quarantine_dir: Path = PROJECT_ROOT / "data" / "quarantine"
    logs_dir: Path = PROJECT_ROOT / "logs"
    reports_dir: Path = PROJECT_ROOT / "reports"
    warn_price_change_pct: float = 50.0
    api_key: Optional[str] = None


def load_input_file(path: str | Path) -> list[dict]:
    """Read a JSON file of raw records.

    Accepts a top-level list, a dict with a ``data``/``records``/``results``
    list, or JSON-lines (one object per line).
    """
    path = Path(path)
    text = path.read_text(encoding="utf-8")
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        # Try JSON-lines.
        records = []
        for line in text.splitlines():
            line = line.strip()
            if line:
                records.append(json.loads(line))
        return records
    if isinstance(data, list):
        return data
    if isinstance(data, dict):
        for key in ("data", "records", "results", "payload"):
            if isinstance(data.get(key), list):
                return data[key]
        return [data]
    raise ValueError(f"Unsupported JSON structure in {path}: {type(data).__name__}")


def find_latest_raw_file(raw_dir: str | Path) -> Optional[Path]:
    """Return the most recently modified ``*.json`` file in ``raw_dir``."""
    raw_dir = Path(raw_dir)
    if not raw_dir.exists():
        return None
    files = [p for p in raw_dir.glob("*.json") if p.is_file()]
    if not files:
        return None
    return max(files, key=lambda p: p.stat().st_mtime)


def _as_aware(value: Optional[datetime]) -> Optional[datetime]:
    """Return ``value`` as a tz-aware UTC datetime.

    SQLite does not store timezone info, so datetimes read back from a
    SQLite database come back naive; comparing them with the tz-aware
    datetimes produced by the transform layer raises TypeError. Treat
    naive values read from the DB as UTC.
    """
    if value is None:
        return None
    if value.tzinfo is None:
        from datetime import timezone as _tz

        return value.replace(tzinfo=_tz.utc)
    return value


def _failure_reason(failures: list) -> tuple[str, Optional[str]]:
    """Collapse validation failures into (reason, first rule_id)."""
    parts: list[str] = []
    rule_id: Optional[str] = None
    for failure in failures or []:
        if isinstance(failure, dict):
            if rule_id is None:
                rule_id = failure.get("rule_id")
            parts.append(
                f"{failure.get('rule_id', '?')}: {failure.get('message', failure)}"
            )
        else:
            parts.append(str(failure))
    return ("; ".join(parts) if parts else "rejected", rule_id)


class PipelineRunner:
    """Runs the CryptoPulse ETL pipeline end to end."""

    def __init__(
        self,
        config_path: str | Path | None = None,
        database_url: Optional[str] = None,
        engine=None,
        settings=None,
    ) -> None:
        self.config_path = config_path
        self._explicit_database_url = database_url
        self._engine = engine
        self._settings = settings
        self._session_factory = None
        try:
            logs_dir = self.settings.logs_dir
        except Exception:
            logs_dir = PROJECT_ROOT / "logs"
        try:
            setup_logging(logs_dir)
        except Exception:
            pass

    # -- settings / engine -------------------------------------------------

    @property
    def settings(self):
        """Load settings once (config module, else built-in fallbacks)."""
        if self._settings is None:
            try:
                from ..config import load_config

                self._settings = load_config(self.config_path)
            except Exception as exc:  # config module unavailable/broken
                logger.warning("Could not load config (%s); using defaults.", exc)
                self._settings = _FallbackSettings()
        return self._settings

    def _get_engine(self):
        if self._engine is None:
            url = resolve_database_url(
                self._explicit_database_url or self.settings.database_url
            )
            self._engine = create_engine_for(url)
            init_db(self._engine)
            self._session_factory = session_factory(self._engine)
        if self._session_factory is None:
            self._session_factory = session_factory(self._engine)
        return self._engine

    def _new_session(self):
        self._get_engine()
        return self._session_factory()

    # -- stage helpers ------------------------------------------------------

    def _record_error(self, session, run_id: str, stage: str, exc: BaseException,
                      dry_run: bool) -> None:
        """Persist a pipeline_errors row (skipped in dry-run)."""
        log = get_logger(__name__, run_id)
        log.error("Error in stage %s: %s: %s", stage, type(exc).__name__, exc)
        if dry_run or session is None:
            return
        try:
            session.rollback()
            session.add(
                PipelineError(
                    run_id=run_id,
                    stage=stage,
                    error_type=type(exc).__name__,
                    message=str(exc),
                    occurred_at=utc_now(),
                    traceback_text="".join(
                        traceback.format_exception(type(exc), exc, exc.__traceback__)
                    ),
                )
            )
            session.commit()
        except Exception:
            session.rollback()

    def _extract_api(self, coins: list[str], currency: str, settings) -> list[dict]:
        """Fetch raw market data from CoinGecko."""
        from ..ingestion.coingecko import CoinGeckoClient

        client = CoinGeckoClient(
            base_url=settings.api_base_url,
            timeout=settings.timeout_seconds,
            max_retries=settings.max_retries,
            backoff_factor=settings.backoff_factor,
            api_key=getattr(settings, "api_key", None),
            rate_limit_calls_per_minute=settings.rate_limit_calls_per_minute,
        )
        return client.fetch_markets(coins, currency)

    # -- individual stages (used by the CLI subcommands) --------------------

    def extract_only(self, coins: Optional[list[str]] = None,
                     currency: str = "usd") -> dict:
        """Fetch + preserve raw only (no DB write, no transform).

        Returns {"run_id", "payload", "raw_file", "record_count"}.
        """
        settings = self.settings
        run_id = new_run_id()
        log = get_logger(__name__, run_id)
        coins = coins or list(settings.coins)
        currency = currency or settings.currency
        from ..ingestion.coingecko import save_raw_response

        payload = self._extract_api(coins, currency, settings)
        raw_file = save_raw_response(payload, run_id, "api", settings.raw_dir)
        log.info("Extracted %d records; raw file %s", len(payload), raw_file)
        return {
            "run_id": run_id,
            "payload": payload,
            "raw_file": raw_file,
            "record_count": len(payload),
        }

    def transform_only(self, coins: Optional[list[str]] = None,
                       currency: str = "usd",
                       source: str = "api",
                       input_file: str | Path | None = None) -> dict:
        """Fetch + transform; returns normalized records, no DB write."""
        from ..transformation.transform import transform_records

        settings = self.settings
        coins = coins or list(settings.coins)
        currency = currency or settings.currency
        if source == "api":
            payload = self._extract_api(coins, currency, settings)
        elif input_file is not None:
            payload = load_input_file(input_file)
        else:
            raise ValueError(f"input_file is required for source {source!r}")
        result = transform_records(
            payload, _TRANSFORM_SOURCE[source], currency, collected_at=utc_now()
        )
        return {
            "records": result.records,
            "errors": result.errors,
            "record_count": len(payload),
        }

    def validate_only(self, coins: Optional[list[str]] = None,
                      currency: str = "usd",
                      source: str = "api",
                      input_file: str | Path | None = None) -> dict:
        """Fetch + transform + validate; returns the quality summary, no DB write."""
        from ..validation.rules import validate_batch

        settings = self.settings
        transformed = self.transform_only(coins, currency, source, input_file)
        thresholds = {"warn_price_change_pct": settings.warn_price_change_pct}
        batch = validate_batch(transformed["records"], thresholds=thresholds)
        return {
            "records": transformed["records"],
            "transform_errors": transformed["errors"],
            "accepted": [r.record for r in batch.accepted],
            "warned": [r.record for r in batch.warned],
            "rejected": [
                {"record": r.record, "failures": r.failures} for r in batch.rejected
            ],
            "counts": {
                "extracted": transformed["record_count"],
                "transformed": len(transformed["records"]),
                "transform_errors": len(transformed["errors"]),
                "accepted": len(batch.accepted),
                "warned": len(batch.warned),
                "rejected": len(batch.rejected),
            },
        }

    def load_latest_raw(self, currency: str = "usd", batch_size: int = 100,
                        dry_run: bool = False) -> RunSummary:
        """Load the latest raw JSON file from data/raw/ (transform->validate->load)."""
        settings = self.settings
        latest = find_latest_raw_file(settings.raw_dir)
        if latest is None:
            raise FileNotFoundError(f"No raw JSON files found in {settings.raw_dir}")
        return self.run(
            source="file", currency=currency, batch_size=batch_size,
            dry_run=dry_run, input_file=latest,
        )

    # -- the full pipeline ---------------------------------------------------

    def run(self, source: str = "api", coins: Optional[list[str]] = None,
            currency: str = "usd", batch_size: int = 100,
            dry_run: bool = False, input_file: str | Path | None = None) -> RunSummary:
        """Run the full 14-step pipeline. See the module docstring for
        the exact SUCCESS / PARTIAL_SUCCESS / FAILED definitions.
        """
        if source not in VALID_SOURCES:
            raise ValueError(f"source must be one of {VALID_SOURCES}, got {source!r}")
        if source in ("file", "synthetic") and input_file is None:
            raise ValueError(f"input_file is required for source {source!r}")

        run_id = new_run_id()
        log = get_logger(__name__, run_id)
        started_at = utc_now()
        started_monotonic = datetime.now().timestamp()
        transform_source = _TRANSFORM_SOURCE[source]

        counts = {
            "extracted": 0,
            "transformed": 0,
            "transform_errors": 0,
            "accepted": 0,
            "warned": 0,
            "rejected": 0,
            "duplicates": 0,
            "inserted": 0,
            "pruned": 0,
        }
        unexpected_errors: list[str] = []
        extraction_shortfall = False
        load_errors = 0
        zero_extracted = False
        rejected_detail: list[dict] = []
        warned_detail: list[dict] = []
        quality_by_rule: dict[str, dict[str, int]] = {}

        # Step 2 — load config (needed before any DB work; logged as step 2
        # even though it technically precedes the step-1 DB insert).
        settings = self.settings
        coins = list(coins) if coins else list(settings.coins)
        currency = currency or settings.currency
        batch_size = batch_size or settings.batch_size
        thresholds = {"warn_price_change_pct": settings.warn_price_change_pct}
        log.info(
            "Run %s started: source=%s coins=%s currency=%s dry_run=%s",
            run_id, source, coins, currency, dry_run,
        )

        # Engine / DB availability. A DB failure here means FAILED with
        # no run row to update (there is nowhere trustworthy to record it).
        try:
            engine = self._get_engine()
        except Exception as exc:
            message = f"Database unavailable: {exc}"
            log.error(message)
            duration = datetime.now().timestamp() - started_monotonic
            return RunSummary(run_id, "FAILED", counts, duration, message)
        session = self._new_session()

        # Step 1 — init run (pipeline_runs row, RUNNING).
        run_row = None
        if not dry_run:
            try:
                run_row = PipelineRun(
                    run_id=run_id,
                    started_at=started_at,
                    finished_at=None,
                    status="RUNNING",
                    source=source,
                    coins=coins,
                    records_extracted=0,
                    records_transformed=0,
                    records_accepted=0,
                    records_rejected=0,
                    duplicates=0,
                    records_inserted=0,
                    duration_seconds=None,
                    error_message=None,
                    config_snapshot=to_jsonable(
                        {
                            "coins": coins,
                            "currency": currency,
                            "batch_size": batch_size,
                            "source": source,
                            "warn_price_change_pct": settings.warn_price_change_pct,
                        }
                    ),
                )
                session.add(run_row)
                session.commit()
            except Exception as exc:
                session.rollback()
                self._record_error(session, run_id, "init_run", exc, dry_run)
                unexpected_errors.append(f"init_run: {exc}")
                duration = datetime.now().timestamp() - started_monotonic
                return RunSummary(
                    run_id, "FAILED", counts, duration,
                    f"Could not create pipeline run row: {exc}",
                )

        def finalize(status: str, message: str) -> RunSummary:
            """Step 14 — finalize status (step 13 metrics are written first
            by the caller for the success path; here we only close the run)."""
            duration = datetime.now().timestamp() - started_monotonic
            if not dry_run and run_row is not None:
                try:
                    session.rollback()
                    row = session.get(PipelineRun, run_id)
                    if row is not None:
                        row.finished_at = utc_now()
                        row.status = status
                        row.records_extracted = counts["extracted"]
                        row.records_transformed = counts["transformed"]
                        row.records_accepted = counts["accepted"] + counts["warned"]
                        row.records_rejected = counts["rejected"]
                        row.duplicates = counts["duplicates"]
                        row.records_inserted = counts["inserted"]
                        row.duration_seconds = duration
                        row.error_message = (
                            "; ".join(unexpected_errors) if unexpected_errors else None
                        )
                    session.commit()
                except Exception as exc:  # never let finalization mask the result
                    session.rollback()
                    log.error("Could not finalize run row: %s", exc)
            elif dry_run:
                try:
                    session.rollback()
                except Exception:
                    pass
            log.info(
                "Run %s finished: status=%s duration=%.2fs counts=%s",
                run_id, status, duration, counts,
            )
            return RunSummary(run_id, status, dict(counts), duration, message)

        # Step 3 — extract.
        payload: list[dict] = []
        try:
            if source == "api":
                payload = self._extract_api(coins, currency, settings)
            else:
                payload = load_input_file(input_file)
            counts["extracted"] = len(payload)
        except Exception as exc:
            # API unreachable (or unreadable input file): FAILED, no
            # trustworthy load happened.
            self._record_error(session, run_id, "extract", exc, dry_run)
            unexpected_errors.append(f"extract: {exc}")
            return finalize("FAILED", f"Extraction failed: {exc}")
        if counts["extracted"] == 0:
            zero_extracted = True
        if source == "api" and payload:
            seen_ids = {r.get("id") for r in payload if isinstance(r, dict)}
            missing = [c for c in coins if c not in seen_ids]
            if missing:
                extraction_shortfall = True
                unexpected_errors.append(
                    f"extract: fewer coins returned than requested; missing {missing}"
                )
                log.warning("Extraction shortfall: missing coins %s", missing)

        # Step 4 — preserve raw (DB raw_ingestion row + raw JSON file).
        raw_file: Optional[Path] = None
        try:
            from ..ingestion.coingecko import save_raw_response

            raw_file = save_raw_response(payload, run_id, source, settings.raw_dir)
            if not dry_run:
                session.add(
                    RawIngestion(
                        run_id=run_id,
                        source=source,
                        payload=to_jsonable(payload),
                        record_count=len(payload),
                        ingested_at=utc_now(),
                        raw_file_path=str(raw_file),
                    )
                )
                session.commit()
        except Exception as exc:
            self._record_error(session, run_id, "preserve_raw", exc, dry_run)
            unexpected_errors.append(f"preserve_raw: {exc}")

        # Step 5 — verify ingestion integrity.
        if not dry_run:
            try:
                stored = (
                    session.query(RawIngestion)
                    .filter_by(run_id=run_id)
                    .one_or_none()
                )
                stored_count = stored.record_count if stored is not None else None
                if stored_count != len(payload):
                    raise ValueError(
                        f"ingestion integrity check failed: stored record_count="
                        f"{stored_count}, payload count={len(payload)}"
                    )
            except Exception as exc:
                self._record_error(session, run_id, "verify_ingestion", exc, dry_run)
                unexpected_errors.append(f"verify_ingestion: {exc}")

        # Step 6 — transform.
        normalized: list[dict] = []
        transform_errors: list[dict] = []
        try:
            from ..transformation.transform import transform_records

            result = transform_records(
                payload, transform_source, currency, collected_at=utc_now()
            )
            normalized = list(result.records)
            transform_errors = list(result.errors)
            counts["transformed"] = len(normalized)
            counts["transform_errors"] = len(transform_errors)
        except Exception as exc:
            self._record_error(session, run_id, "transform", exc, dry_run)
            unexpected_errors.append(f"transform: {exc}")
            return finalize("FAILED", f"Transformation failed: {exc}")

        # Step 7 — validate.
        accepted_records: list[dict] = []
        warned_records: list[dict] = []
        rejected_entries: list[dict] = []  # {"record", "reason", "rule_id"}
        try:
            from ..validation.rules import validate_batch

            batch = validate_batch(normalized, thresholds=thresholds)
            counts["accepted"] = len(batch.accepted)
            counts["warned"] = len(batch.warned)
            counts["rejected"] = len(batch.rejected)
            accepted_records = [r.record for r in batch.accepted]
            warned_records = [r.record for r in batch.warned]
            for vr in batch.warned:
                warned_detail.append(
                    {
                        "coin_id": vr.record.get("coin_id"),
                        "failures": to_jsonable(vr.failures),
                    }
                )
            for vr in batch.rejected:
                reason, rule_id = _failure_reason(vr.failures)
                rejected_entries.append(
                    {"record": vr.record, "reason": reason, "rule_id": rule_id}
                )
            # Per-rule quality tallies (errors and warnings separately).
            for vr in list(batch.accepted) + list(batch.warned) + list(batch.rejected):
                for failure in vr.failures or []:
                    if isinstance(failure, dict):
                        entry = quality_by_rule.setdefault(
                            failure.get("rule_id", "?"),
                            {"checked": counts["transformed"], "failed": 0, "warned": 0},
                        )
                        if failure.get("severity") == "error":
                            entry["failed"] += 1
                        else:
                            entry["warned"] += 1
        except Exception as exc:
            self._record_error(session, run_id, "validate", exc, dry_run)
            unexpected_errors.append(f"validate: {exc}")
            return finalize("FAILED", f"Validation failed: {exc}")

        # Transform errors are also rejections (they never reach validation).
        for err in transform_errors:
            record = err.get("record") if isinstance(err, dict) else err
            reason = err.get("error", "transform error") if isinstance(err, dict) else str(err)
            coin_id = record.get("coin_id") if isinstance(record, dict) else None
            rejected_entries.append({"record": record, "reason": reason, "rule_id": None})
            rejected_detail.append(
                {"coin_id": coin_id, "reason": reason, "rule_id": None}
            )
        counts["rejected"] += len(transform_errors)
        for entry in rejected_entries:
            if entry["rule_id"] is None:
                continue
            rejected_detail.append(
                {
                    "coin_id": entry["record"].get("coin_id")
                    if isinstance(entry["record"], dict)
                    else None,
                    "reason": entry["reason"],
                    "rule_id": entry["rule_id"],
                }
            )

        # Step 8 — separate accepted / rejected / duplicates.
        # Loadable = accepted + warned (warnings only flag a record).
        # Duplicates are counted during step 9, at the unique constraint.
        loadable = accepted_records + warned_records
        log.info(
            "Separated batch: accepted=%d warned=%d rejected=%d loadable=%d",
            counts["accepted"], counts["warned"], counts["rejected"], len(loadable),
        )

        # Step 9 — load accepted (batch insert; unique conflicts = duplicates).
        inserted = 0
        duplicates = 0
        if loadable:
            for start in range(0, len(loadable), batch_size):
                chunk = loadable[start:start + batch_size]
                for record in chunk:
                    if dry_run:
                        # Simulate: count what would insert vs. duplicate,
                        # without writing anything.
                        try:
                            existing = (
                                session.query(CryptoPrice)
                                .filter_by(
                                    source=record.get("source"),
                                    coin_id=record.get("coin_id"),
                                    observed_at=record.get("observed_at"),
                                )
                                .one_or_none()
                            )
                            if existing is not None:
                                duplicates += 1
                            else:
                                inserted += 1
                        except Exception as exc:
                            session.rollback()
                            load_errors += 1
                            unexpected_errors.append(f"load(dry-run check): {exc}")
                        continue
                    try:
                        with session.begin_nested():
                            coin_id = record.get("coin_id")
                            coin = session.get(Cryptocurrency, coin_id)
                            observed = record.get("observed_at")
                            collected = record.get("collected_at") or utc_now()
                            if coin is None:
                                session.add(
                                    Cryptocurrency(
                                        id=coin_id,
                                        symbol=record.get("symbol") or "",
                                        name=record.get("name"),
                                        first_seen_at=observed or collected,
                                        last_seen_at=observed or collected,
                                    )
                                )
                                # Flush the coin row BEFORE adding the price
                                # row: a single flush of both does not
                                # reliably order the coin insert first on
                                # PostgreSQL (FK violation), while SQLite
                                # does not enforce FKs and hides the bug.
                                session.flush()
                            else:
                                last_seen = _as_aware(coin.last_seen_at)
                                if observed and last_seen and observed > last_seen:
                                    coin.last_seen_at = observed
                            session.add(
                                CryptoPrice(
                                    coin_id=coin_id,
                                    symbol=record.get("symbol") or "",
                                    name=record.get("name"),
                                    price=record.get("price"),
                                    market_cap=record.get("market_cap"),
                                    total_volume=record.get("total_volume"),
                                    price_change_24h=record.get("price_change_24h"),
                                    price_change_percentage_24h=record.get(
                                        "price_change_percentage_24h"
                                    ),
                                    high_24h=record.get("high_24h"),
                                    low_24h=record.get("low_24h"),
                                    currency=record.get("currency") or currency,
                                    observed_at=observed,
                                    collected_at=collected,
                                    source=record.get("source") or transform_source,
                                    run_id=run_id,
                                )
                            )
                            session.flush()
                        inserted += 1
                    except IntegrityError:
                        # Unique-constraint conflict: duplicate, skip it.
                        # History is never overwritten.
                        duplicates += 1
                    except Exception as exc:
                        # The nested (savepoint) transaction already rolled
                        # this record back; the outer transaction — and the
                        # records loaded before it — is untouched, so do NOT
                        # call session.rollback() here (that would discard
                        # the whole pending batch). Just count and log it;
                        # the error row is recorded after the load loop.
                        load_errors += 1
                        unexpected_errors.append(f"load: {exc}")
                        log.error("Load failed for one record: %s: %s",
                                  type(exc).__name__, exc)
            if not dry_run:
                try:
                    session.commit()
                except Exception as exc:
                    session.rollback()
                    self._record_error(session, run_id, "load_commit", exc, dry_run)
                    unexpected_errors.append(f"load_commit: {exc}")
                    # A failed load commit means nothing trustworthy loaded.
                    inserted = 0
                    return finalize("FAILED", f"Load commit failed: {exc}")
        counts["inserted"] = inserted
        counts["duplicates"] = duplicates
        if load_errors:
            log.warning("Load finished with %d per-record errors.", load_errors)
            # Persist one pipeline_errors row per distinct load error now
            # that the load transaction has committed (a rollback here
            # cannot discard loaded rows).
            if not dry_run:
                for message in sorted(set(unexpected_errors)):
                    if message.startswith("load: "):
                        try:
                            session.add(
                                PipelineError(
                                    run_id=run_id,
                                    stage="load",
                                    error_type="LoadError",
                                    message=message[6:],
                                    occurred_at=utc_now(),
                                    traceback_text=None,
                                )
                            )
                        except Exception:
                            session.rollback()
                try:
                    session.commit()
                except Exception:
                    session.rollback()

        # Step 10 — store rejected.
        if rejected_entries and not dry_run:
            try:
                for entry in rejected_entries:
                    record = entry["record"] if isinstance(entry["record"], dict) else {}
                    session.add(
                        RejectedRecord(
                            run_id=run_id,
                            source=transform_source,
                            coin_id=record.get("coin_id"),
                            raw_payload=to_jsonable(entry["record"]),
                            reason=entry["reason"],
                            rule_id=entry["rule_id"],
                            detected_at=utc_now(),
                        )
                    )
                session.commit()
            except Exception as exc:
                session.rollback()
                self._record_error(session, run_id, "store_rejected", exc, dry_run)
                unexpected_errors.append(f"store_rejected: {exc}")

        # Step 11 — prune prices older than the retention window.
        # Keeps the dataset live: only the latest few minutes of prices
        # are kept, so the queries always run on fresh data. Only when
        # fresh rows were actually inserted: if the API was down and
        # nothing new arrived, deleting old rows would empty the
        # database. Dry-run commits nothing, so pruning is skipped
        # there too. A pruning failure never fails the run — the old
        # rows are simply kept and a warning is logged.
        retention = getattr(settings, "retention_minutes", 0) or 0
        if not dry_run and retention > 0 and counts["inserted"] > 0:
            try:
                counts["pruned"] = prune_prices_older_than(session, retention)
                session.commit()
                log.info("Pruned %d price rows older than %d minutes.",
                         counts["pruned"], retention)
            except Exception as exc:
                session.rollback()
                log.warning("Pruning old prices failed (keeping them): %s", exc)

        # Step 12 — quality report (JSON + Markdown).
        # Determine the status first: the report must carry the final status.
        # Status rules (see module docstring):
        #  * zero records extracted -> PARTIAL_SUCCESS ("0 records extracted")
        #  * something failed but at least one record loaded (or was a known
        #    duplicate) -> PARTIAL_SUCCESS
        #  * inserted == 0 and duplicates == 0 (and records were extracted)
        #    -> FAILED: no trustworthy load happened (e.g. every record
        #    rejected by quality rules)
        #  * all rows duplicates (idempotent rerun) -> SUCCESS: the data is
        #    already loaded, 0 new rows, duplicates handled by design
        #  * otherwise -> SUCCESS. Quality rejections alone never make a
        #    run partial.
        if zero_extracted:
            status = "PARTIAL_SUCCESS"
            message = "0 records extracted"
        elif extraction_shortfall or load_errors or unexpected_errors:
            if counts["inserted"] > 0 or counts["duplicates"] > 0:
                status = "PARTIAL_SUCCESS"
                message = "Run completed with failures: " + "; ".join(unexpected_errors)
            else:
                status = "FAILED"
                message = "No trustworthy load happened: " + "; ".join(unexpected_errors)
        elif counts["inserted"] == 0 and counts["duplicates"] == 0:
            status = "FAILED"
            message = "No trustworthy load happened: 0 records inserted"
        elif counts["inserted"] == 0 and counts["duplicates"] > 0:
            status = "SUCCESS"
            message = (
                f"0 new rows inserted; {counts['duplicates']} duplicate(s) "
                "skipped (already loaded)"
            )
        else:
            status = "SUCCESS"
            message = "Run completed successfully"

        duration = datetime.now().timestamp() - started_monotonic
        report = {
            "run_id": run_id,
            "status": status,
            "source": source,
            "coins": coins,
            "currency": currency,
            "dry_run": dry_run,
            "started_at": started_at.isoformat(),
            "duration_seconds": round(duration, 2),
            "counts": dict(counts),
            "quality_by_rule": quality_by_rule,
            "rejected": rejected_detail,
            "warned": warned_detail,
            "message": message,
        }
        try:
            reports_dir = Path(settings.reports_dir)
            reports_dir.mkdir(parents=True, exist_ok=True)
            json_path = reports_dir / f"{run_id}_quality.json"
            json_path.write_text(
                safe_json_dumps(report, indent=2), encoding="utf-8"
            )
            md_lines = [
                f"# CryptoPulse Quality Report — {run_id}",
                "",
                f"- Status: **{status}**",
                f"- Source: {source}",
                f"- Coins: {', '.join(coins)}",
                f"- Currency: {currency}",
                f"- Dry run: {dry_run}",
                f"- Started: {started_at.isoformat()}",
                f"- Duration: {duration:.2f}s",
                "",
                "## Counts",
                "",
                "| Metric | Count |",
                "|---|---:|",
            ]
            for key, value in counts.items():
                md_lines.append(f"| {key} | {value} |")
            md_lines += ["", "## Quality by rule", ""]
            if quality_by_rule:
                md_lines += ["| Rule | Checked | Failed | Warned |", "|---|---|---:|---:|"]
                for rule_id in sorted(quality_by_rule):
                    q = quality_by_rule[rule_id]
                    md_lines.append(
                        f"| {rule_id} | {q['checked']} | {q['failed']} | {q['warned']} |"
                    )
            else:
                md_lines.append("No rule failures or warnings.")
            md_lines += ["", "## Rejected records", ""]
            if rejected_detail:
                for item in rejected_detail:
                    md_lines.append(
                        f"- {item.get('coin_id')}: {item.get('reason')}"
                    )
            else:
                md_lines.append("None.")
            md_lines += ["", "## Warned records", ""]
            if warned_detail:
                for item in warned_detail:
                    failures = item.get("failures") or []
                    msgs = "; ".join(
                        f.get("message", "") for f in failures if isinstance(f, dict)
                    )
                    md_lines.append(f"- {item.get('coin_id')}: {msgs}")
            else:
                md_lines.append("None.")
            md_path = reports_dir / f"{run_id}_quality.md"
            md_path.write_text("\n".join(md_lines) + "\n", encoding="utf-8")
            log.info("Quality report written to %s and %s", json_path, md_path)
        except Exception as exc:
            self._record_error(session, run_id, "quality_report", exc, dry_run)
            unexpected_errors.append(f"quality_report: {exc}")
            if status == "SUCCESS":
                status = "PARTIAL_SUCCESS"
                message = f"Quality report failed: {exc}"

        # Step 13 — record metrics (data_quality_results rows).
        if not dry_run:
            try:
                session.add(
                    DataQualityResult(
                        run_id=run_id,
                        rule_id="overall",
                        checked_count=counts["transformed"],
                        failed_count=counts["rejected"],
                        warned_count=counts["warned"],
                    )
                )
                for rule_id, q in quality_by_rule.items():
                    session.add(
                        DataQualityResult(
                            run_id=run_id,
                            rule_id=rule_id,
                            checked_count=q["checked"],
                            failed_count=q["failed"],
                            warned_count=q["warned"],
                        )
                    )
                session.commit()
            except Exception as exc:
                session.rollback()
                self._record_error(session, run_id, "record_metrics", exc, dry_run)
                unexpected_errors.append(f"record_metrics: {exc}")

        # Step 14 — finalize status.
        return finalize(status, message)


__all__ = [
    "PipelineRunner",
    "RunSummary",
    "load_input_file",
    "find_latest_raw_file",
    "VALID_SOURCES",
]
