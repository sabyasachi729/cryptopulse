"""Configuration loading for CryptoPulse.

Loads defaults from ``config/config.yaml`` (falling back to the built-in
defaults when the file is absent), then overrides them from environment
variables and a local ``.env`` file at the project root when one exists.
A ``.env`` file is never required.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any, Optional

import yaml
from dotenv import load_dotenv
from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)

# Project root: src/cryptopulse/config.py -> parents[2].
PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "config.yaml"
DEFAULT_ENV_PATH = PROJECT_ROOT / ".env"


class Settings(BaseModel):
    """All CryptoPulse settings with their defaults."""

    coins: list[str] = Field(
        default=["bitcoin", "ethereum", "solana", "dogecoin", "ripple"]
    )
    currency: str = "usd"
    api_base_url: str = "https://api.coingecko.com/api/v3"
    timeout_seconds: int = 15
    max_retries: int = 3
    backoff_factor: float = 2.0
    rate_limit_calls_per_minute: int = 30
    database_url: Optional[str] = None
    batch_size: int = 100
    schedule_interval_minutes: int = 5
    # Live-data window: price rows collected more than this many minutes
    # ago are deleted at the end of each run, so the queries always run
    # on fresh data. 0 keeps everything forever (no pruning).
    retention_minutes: int = 5
    data_dir: Path = PROJECT_ROOT / "data"
    raw_dir: Path = PROJECT_ROOT / "data" / "raw"
    synthetic_dir: Path = PROJECT_ROOT / "data" / "synthetic"
    processed_dir: Path = PROJECT_ROOT / "data" / "processed"
    quarantine_dir: Path = PROJECT_ROOT / "data" / "quarantine"
    logs_dir: Path = PROJECT_ROOT / "logs"
    reports_dir: Path = PROJECT_ROOT / "reports"
    warn_price_change_pct: float = 50.0
    warn_market_cap_below_price: bool = True
    api_key: Optional[str] = None

    @property
    def default_sqlite_url(self) -> str:
        """SQLite URL for the default database file under the project root."""
        return f"sqlite:///{self.data_dir / 'cryptopulse.db'}"

    @property
    def effective_database_url(self) -> str:
        """Configured database URL, or the default SQLite file URL."""
        return self.database_url or self.default_sqlite_url


def _resolve_path(value: Any, base: Path) -> Path:
    """Resolve a config path value relative to the project root."""
    path = Path(str(value))
    if not path.is_absolute():
        path = base / path
    return path


def _load_yaml_defaults(config_path: Path) -> dict[str, Any]:
    """Read defaults from the YAML config file; empty dict if absent."""
    if not config_path.exists():
        logger.debug("Config file %s not found; using built-in defaults.", config_path)
        return {}
    with config_path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh) or {}
    if not isinstance(data, dict):
        raise ValueError(f"Config file {config_path} must contain a mapping.")
    return data


def _apply_env_overrides(values: dict[str, Any]) -> dict[str, Any]:
    """Apply environment-variable overrides on top of the given values."""
    if os.getenv("DATABASE_URL"):
        values["database_url"] = os.environ["DATABASE_URL"]
    if os.getenv("CRYPTOPULSE_COINS"):
        coins = [c.strip() for c in os.environ["CRYPTOPULSE_COINS"].split(",")]
        values["coins"] = [c for c in coins if c]
    if os.getenv("CRYPTOPULSE_CURRENCY"):
        values["currency"] = os.environ["CRYPTOPULSE_CURRENCY"]
    if os.getenv("CRYPTOPULSE_SCHEDULE_MINUTES"):
        values["schedule_interval_minutes"] = int(
            os.environ["CRYPTOPULSE_SCHEDULE_MINUTES"]
        )
    if os.getenv("CRYPTOPULSE_RETENTION_MINUTES"):
        values["retention_minutes"] = int(
            os.environ["CRYPTOPULSE_RETENTION_MINUTES"]
        )
    if os.getenv("CRYPTOPULSE_BATCH_SIZE"):
        values["batch_size"] = int(os.environ["CRYPTOPULSE_BATCH_SIZE"])
    if os.getenv("COINGECKO_API_KEY"):
        values["api_key"] = os.environ["COINGECKO_API_KEY"]
    return values


def load_config(config_path: str | Path | None = None) -> Settings:
    """Load CryptoPulse settings.

    Precedence (lowest to highest): built-in defaults, ``config.yaml``,
    ``.env`` file at the project root (when present), environment variables.
    The ``.env`` file is loaded only to populate the environment; explicit
    environment variables already set take precedence over ``.env`` values.
    """
    path = Path(config_path) if config_path is not None else DEFAULT_CONFIG_PATH

    # Load .env if it exists; never require it. Existing env vars win.
    env_path = DEFAULT_ENV_PATH
    if env_path.exists():
        load_dotenv(env_path, override=False)

    values = _load_yaml_defaults(path)

    # Resolve directory settings relative to the project root.
    dir_keys = (
        "data_dir",
        "raw_dir",
        "synthetic_dir",
        "processed_dir",
        "quarantine_dir",
        "logs_dir",
        "reports_dir",
    )
    for key in dir_keys:
        if key in values and values[key] is not None:
            values[key] = _resolve_path(values[key], PROJECT_ROOT)

    values = _apply_env_overrides(values)
    return Settings(**values)
