"""CoinGecko API client and raw-response storage.

Fetches market data from the public CoinGecko ``/coins/markets`` endpoint
and preserves the exact raw JSON payloads on disk for auditability.

The client retries only on timeouts, HTTP 429 (rate limiting, honouring the
``Retry-After`` header when present) and 5xx responses, with exponential
backoff. It also enforces a minimum interval between requests so the free
tier (~10-30 calls/minute) is respected. A ``requests``-compatible session
can be injected for unit testing.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from pathlib import Path
from typing import Any, Optional

import requests

logger = logging.getLogger(__name__)


class CoinGeckoAPIError(Exception):
    """Base error for CoinGecko API failures."""


class CoinGeckoTimeoutError(CoinGeckoAPIError):
    """Raised when a CoinGecko request times out (including after retries)."""


class CoinGeckoRateLimitError(CoinGeckoAPIError):
    """Raised on HTTP 429 (rate limited), including after retries."""


class CoinGeckoResponseError(CoinGeckoAPIError):
    """Raised on non-200 responses, invalid JSON, or a non-list payload."""


class CoinGeckoClient:
    """Client for the CoinGecko ``/coins/markets`` endpoint.

    Args:
        base_url: CoinGecko API base URL, e.g. ``https://api.coingecko.com/api/v3``.
        timeout: Per-request timeout in seconds.
        max_retries: Number of retries after a retryable failure.
        backoff_factor: Sleep ``backoff_factor ** attempt`` seconds between
            retries (attempt starts at 0, so 1s, 2s, 4s, ... for factor 2.0).
        api_key: Optional CoinGecko demo/pro API key. When set it is sent as
            the ``x-cg-demo-api-key`` header; the free tier needs no key.
        session: Optional ``requests``-compatible session (injectable for tests).
        rate_limit_calls_per_minute: Minimum spacing between requests is
            ``60 / rate_limit_calls_per_minute`` seconds.
    """

    def __init__(
        self,
        base_url: str,
        timeout: int = 15,
        max_retries: int = 3,
        backoff_factor: float = 2.0,
        api_key: Optional[str] = None,
        session: Any = None,
        rate_limit_calls_per_minute: int = 30,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self.api_key = api_key
        self.session = session if session is not None else requests.Session()
        self.min_interval = 60.0 / max(rate_limit_calls_per_minute, 1)
        self._lock = threading.Lock()
        self._last_request_at: float = 0.0

    def _wait_for_rate_limit(self) -> None:
        """Block until the minimum interval since the last request has passed."""
        with self._lock:
            now = time.monotonic()
            elapsed = now - self._last_request_at
            if elapsed < self.min_interval:
                time.sleep(self.min_interval - elapsed)
            self._last_request_at = time.monotonic()

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        if self.api_key:
            headers["x-cg-demo-api-key"] = self.api_key
        return headers

    def fetch_markets(self, coins: list[str], currency: str = "usd") -> list[dict]:
        """Fetch market data for ``coins`` in ``currency``.

        Returns the raw list of dicts exactly as the API returned it
        (no mutation, no fabrication). An empty list is returned as-is.
        Retries only on timeout, HTTP 429 and 5xx, up to ``max_retries``,
        then raises the corresponding error.
        """
        url = f"{self.base_url}/coins/markets"
        params = {
            "vs_currency": currency,
            "ids": ",".join(coins),
            "per_page": len(coins),
            "page": 1,
        }

        last_error: Optional[Exception] = None
        for attempt in range(self.max_retries + 1):
            self._wait_for_rate_limit()
            try:
                response = self.session.get(
                    url, params=params, timeout=self.timeout, headers=self._headers()
                )
            except requests.exceptions.Timeout as exc:
                last_error = CoinGeckoTimeoutError(
                    f"CoinGecko request timed out after {self.timeout}s: {exc}"
                )
                logger.warning("CoinGecko request timed out (attempt %d).", attempt)
            except requests.exceptions.RequestException as exc:
                # Network-level failure (DNS, connection reset, ...): not
                # retryable per contract; surface it as a base API error.
                raise CoinGeckoAPIError(f"CoinGecko request failed: {exc}") from exc
            else:
                if response.status_code == 429:
                    retry_after = response.headers.get("Retry-After")
                    wait = None
                    if retry_after is not None:
                        try:
                            wait = float(retry_after)
                        except ValueError:
                            wait = None
                    last_error = CoinGeckoRateLimitError(
                        "CoinGecko rate limit hit (HTTP 429)."
                    )
                    logger.warning(
                        "CoinGecko rate limited (attempt %d, Retry-After=%s).",
                        attempt,
                        retry_after,
                    )
                    if attempt < self.max_retries:
                        time.sleep(
                            wait if wait is not None else self.backoff_factor**attempt
                        )
                        continue
                    raise last_error
                if 500 <= response.status_code < 600:
                    last_error = CoinGeckoResponseError(
                        f"CoinGecko server error: HTTP {response.status_code}."
                    )
                    logger.warning(
                        "CoinGecko server error %s (attempt %d).",
                        response.status_code,
                        attempt,
                    )
                elif response.status_code != 200:
                    raise CoinGeckoResponseError(
                        f"CoinGecko request failed: HTTP {response.status_code}."
                    )
                else:
                    try:
                        payload = response.json()
                    except ValueError as exc:
                        raise CoinGeckoResponseError(
                            f"CoinGecko returned invalid JSON: {exc}"
                        ) from exc
                    if not isinstance(payload, list):
                        raise CoinGeckoResponseError(
                            "CoinGecko returned a non-list payload; "
                            f"expected a list, got {type(payload).__name__}."
                        )
                    if not payload:
                        logger.warning(
                            "CoinGecko returned an empty list for coins=%s.",
                            coins,
                        )
                    return payload

            # Retryable failure (timeout or 5xx): back off, then try again.
            if attempt < self.max_retries:
                time.sleep(self.backoff_factor**attempt)

        # Retries exhausted.
        assert last_error is not None  # guaranteed: loop always sets it
        raise last_error


def save_raw_response(
    payload: Any, run_id: str, source: str, raw_dir: Path
) -> Path:
    """Persist a raw API payload as ``<raw_dir>/<run_id>_<source>.json``.

    Never overwrites an existing file: if the target name exists, a numeric
    suffix (``_1``, ``_2``, ...) is appended before the extension.
    Returns the path of the file actually written.
    """
    raw_dir = Path(raw_dir)
    raw_dir.mkdir(parents=True, exist_ok=True)
    base_name = f"{run_id}_{source}"
    candidate = raw_dir / f"{base_name}.json"
    counter = 1
    while candidate.exists():
        candidate = raw_dir / f"{base_name}_{counter}.json"
        counter += 1
    with candidate.open("w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2, ensure_ascii=False)
    logger.info("Saved raw response to %s", candidate)
    return candidate
