"""Structured logging for CryptoPulse.

One ``setup_logging`` call configures console output plus a rotating file
handler under ``logs/cryptopulse.log`` (5 MB per file, 3 backups).
Log lines carry timestamp, level, logger name, run_id when available,
and the message, e.g.::

    2026-11-29 22:00:00,123 INFO cryptopulse.pipeline.runner [run_id=abc...] run started
"""

from __future__ import annotations

import logging
import sys
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Optional

_LOG_FORMAT = (
    "%(asctime)s %(levelname)s %(name)s [run_id=%(run_id)s] %(message)s"
)
_DATE_FORMAT = "%Y-%m-%d %H:%M:%S"  # logging appends ",mmm" milliseconds itself


class _RunIdFilter(logging.Filter):
    """Ensure every record has a ``run_id`` attribute (default "-")."""

    def filter(self, record: logging.LogRecord) -> bool:
        if not hasattr(record, "run_id"):
            record.run_id = "-"
        return True


def setup_logging(log_dir: str | Path, level: str = "INFO") -> logging.Logger:
    """Configure CryptoPulse logging.

    Args:
        log_dir: Directory holding ``cryptopulse.log`` (created if needed).
        level: Log level name, e.g. "INFO" or "DEBUG".

    Returns:
        The ``cryptopulse`` logger.
    """
    log_dir = Path(log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)

    numeric_level = getattr(logging, str(level).upper(), logging.INFO)
    formatter = logging.Formatter(_LOG_FORMAT, datefmt=_DATE_FORMAT)
    run_id_filter = _RunIdFilter()

    root_logger = logging.getLogger("cryptopulse")
    root_logger.setLevel(numeric_level)
    root_logger.propagate = False
    # Remove handlers added by an earlier call so setup is idempotent.
    for handler in list(root_logger.handlers):
        root_logger.removeHandler(handler)
        try:
            handler.close()
        except Exception:
            pass

    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(formatter)
    console.addFilter(run_id_filter)
    root_logger.addHandler(console)

    file_handler = RotatingFileHandler(
        log_dir / "cryptopulse.log",
        maxBytes=5 * 1024 * 1024,
        backupCount=3,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)
    file_handler.addFilter(run_id_filter)
    root_logger.addHandler(file_handler)

    return root_logger


def get_logger(name: str, run_id: Optional[str] = None) -> logging.LoggerAdapter:
    """Return a logger (adapter) for ``name``, tagging lines with ``run_id``.

    When ``run_id`` is None the adapter still works and logs ``run_id=-``.
    """
    logger = logging.getLogger(name)
    return logging.LoggerAdapter(logger, {"run_id": run_id or "-"})


__all__ = ["setup_logging", "get_logger"]
