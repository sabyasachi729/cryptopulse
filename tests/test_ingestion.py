"""Tests for the CoinGecko ingestion client.

All HTTP is mocked (injected fake sessions) — no test here touches the
live CoinGecko API.
"""

from __future__ import annotations

import requests
from cryptopulse.ingestion import coingecko as cg
from cryptopulse.ingestion.coingecko import (
    CoinGeckoClient,
    CoinGeckoRateLimitError,
    CoinGeckoResponseError,
    CoinGeckoTimeoutError,
)


class FakeResponse:
    """Minimal requests-like response."""

    def __init__(self, status_code=200, payload=None, headers=None, json_error=False):
        self.status_code = status_code
        self._payload = payload
        self.headers = headers or {}
        self._json_error = json_error

    def json(self):
        if self._json_error:
            raise ValueError("No JSON object could be decoded")
        return self._payload


class FakeSession:
    """Session returning a scripted list of responses / exceptions."""

    def __init__(self, script):
        self.script = list(script)
        self.calls = []

    def get(self, url, params=None, timeout=None, headers=None):
        self.calls.append({"url": url, "params": params, "timeout": timeout})
        if not self.script:
            raise AssertionError("FakeSession ran out of scripted responses")
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def make_client(session, max_retries=2):
    return CoinGeckoClient(
        base_url="https://api.coingecko.com/api/v3",
        timeout=5,
        max_retries=max_retries,
        backoff_factor=0.01,
        rate_limit_calls_per_minute=60_000,  # ~no spacing between calls
        session=session,
    )


def test_success_returns_payload_unchanged(api_payload, monkeypatch):
    monkeypatch.setattr(cg.time, "sleep", lambda *_: None)
    session = FakeSession([FakeResponse(200, api_payload)])
    client = make_client(session)
    result = client.fetch_markets(["bitcoin", "ethereum"], "usd")
    assert result == api_payload
    assert len(session.calls) == 1
    assert session.calls[0]["params"]["ids"] == "bitcoin,ethereum"
    assert session.calls[0]["params"]["vs_currency"] == "usd"


def test_timeout_raises_after_retries(monkeypatch):
    monkeypatch.setattr(cg.time, "sleep", lambda *_: None)
    session = FakeSession(
        [requests.exceptions.Timeout("timed out")] * 3
    )
    client = make_client(session, max_retries=2)
    try:
        client.fetch_markets(["bitcoin"])
    except CoinGeckoTimeoutError as exc:
        assert "timed out" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected CoinGeckoTimeoutError")
    assert len(session.calls) == 3  # 1 try + 2 retries


def test_429_retries_and_honours_retry_after(api_payload, monkeypatch):
    sleeps: list[float] = []
    monkeypatch.setattr(cg.time, "sleep", lambda s: sleeps.append(s))
    session = FakeSession(
        [
            FakeResponse(429, None, headers={"Retry-After": "5"}),
            FakeResponse(200, api_payload),
        ]
    )
    client = make_client(session, max_retries=2)
    result = client.fetch_markets(["bitcoin"])
    assert result == api_payload
    assert len(session.calls) == 2
    assert 5.0 in sleeps  # the Retry-After value was honoured


def test_429_exhausted_raises_rate_limit_error(monkeypatch):
    monkeypatch.setattr(cg.time, "sleep", lambda *_: None)
    session = FakeSession([FakeResponse(429, None, headers={})] * 3)
    client = make_client(session, max_retries=2)
    try:
        client.fetch_markets(["bitcoin"])
    except CoinGeckoRateLimitError:
        pass
    else:  # pragma: no cover
        raise AssertionError("expected CoinGeckoRateLimitError")
    assert len(session.calls) == 3


def test_invalid_json_raises_response_error(monkeypatch):
    monkeypatch.setattr(cg.time, "sleep", lambda *_: None)
    session = FakeSession([FakeResponse(200, None, json_error=True)])
    client = make_client(session)
    try:
        client.fetch_markets(["bitcoin"])
    except CoinGeckoResponseError as exc:
        assert "invalid JSON" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected CoinGeckoResponseError")


def test_non_200_raises_response_error(monkeypatch):
    monkeypatch.setattr(cg.time, "sleep", lambda *_: None)
    session = FakeSession([FakeResponse(404, {"error": "not found"})])
    client = make_client(session)
    try:
        client.fetch_markets(["bitcoin"])
    except CoinGeckoResponseError as exc:
        assert "404" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected CoinGeckoResponseError")
    assert len(session.calls) == 1  # 4xx is not retried


def test_non_list_payload_raises_response_error(monkeypatch):
    monkeypatch.setattr(cg.time, "sleep", lambda *_: None)
    session = FakeSession([FakeResponse(200, {"id": "bitcoin"})])
    client = make_client(session)
    try:
        client.fetch_markets(["bitcoin"])
    except CoinGeckoResponseError as exc:
        assert "non-list" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected CoinGeckoResponseError")


def test_empty_response_returns_empty_list(monkeypatch):
    monkeypatch.setattr(cg.time, "sleep", lambda *_: None)
    session = FakeSession([FakeResponse(200, [])])
    client = make_client(session)
    assert client.fetch_markets(["bitcoin"]) == []


def test_500_retries_then_succeeds(api_payload, monkeypatch):
    monkeypatch.setattr(cg.time, "sleep", lambda *_: None)
    session = FakeSession(
        [FakeResponse(500, None), FakeResponse(200, api_payload)]
    )
    client = make_client(session, max_retries=2)
    assert client.fetch_markets(["bitcoin"]) == api_payload
    assert len(session.calls) == 2


def test_500_exhausted_raises_response_error(monkeypatch):
    monkeypatch.setattr(cg.time, "sleep", lambda *_: None)
    session = FakeSession([FakeResponse(503, None)] * 3)
    client = make_client(session, max_retries=2)
    try:
        client.fetch_markets(["bitcoin"])
    except CoinGeckoResponseError as exc:
        assert "503" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected CoinGeckoResponseError")


def test_api_key_sent_as_header(monkeypatch):
    monkeypatch.setattr(cg.time, "sleep", lambda *_: None)
    seen: dict = {}

    class HeaderSession(FakeSession):
        def get(self, url, params=None, timeout=None, headers=None):
            seen.update(headers or {})
            return super().get(url, params=params, timeout=timeout, headers=headers)

    client = CoinGeckoClient(
        base_url="https://api.coingecko.com/api/v3",
        timeout=5,
        max_retries=0,
        api_key="demo-key-123",
        session=HeaderSession([FakeResponse(200, [])]),
        rate_limit_calls_per_minute=60_000,
    )
    client.fetch_markets(["bitcoin"])
    assert seen.get("x-cg-demo-api-key") == "demo-key-123"


def test_save_raw_response_writes_file_and_never_overwrites(tmp_path, api_payload):
    from cryptopulse.ingestion.coingecko import save_raw_response

    first = save_raw_response(api_payload, "run1", "api", tmp_path)
    second = save_raw_response(api_payload, "run1", "api", tmp_path)
    assert first != second
    assert first.exists() and second.exists()
    assert second.name == "run1_api_1.json"
