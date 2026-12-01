"""The SentiSense adapter: fixed host, allowlist, no redirect, no retry, byte cap. Network-free."""
from __future__ import annotations

import httpx
import pytest

from providers.sentisense import client

KEY = "ss_live_TESTKEYNOTREAL000000"


@pytest.fixture
def settings(monkeypatch):
    class S:
        sentisense_api_key = KEY
    monkeypatch.setattr(client, "get_settings", lambda: S())


def mock(monkeypatch, handler):
    calls = []

    def wrapped(request):
        calls.append(request)
        return handler(request)

    monkeypatch.setattr(client, "_transport", lambda: httpx.MockTransport(wrapped))
    return calls


def test_a_read_sends_the_key_only_in_the_header_and_returns_receipt_time(settings, monkeypatch):
    calls = mock(monkeypatch, lambda r: httpx.Response(200, json={"ok": 1}))
    out = client.rating("NVDA")
    assert out["payload"] == {"ok": 1}
    assert out["received_at"].endswith("+00:00")
    req = calls[0]
    assert str(req.url) == "https://app.sentisense.ai/api/v1/rating/NVDA"
    assert req.headers["X-SentiSense-API-Key"] == KEY
    assert KEY not in str(req.url)


@pytest.mark.parametrize("status", [401, 403, 429])
def test_a_refusal_stops_with_no_retry(settings, monkeypatch, status):
    calls = mock(monkeypatch, lambda r: httpx.Response(status, json={"error": "x"}))
    with pytest.raises(client.SentisenseStopped):
        client.rating("NVDA")
    assert len(calls) == 1


def test_a_redirect_is_refused_and_not_followed(settings, monkeypatch):
    calls = mock(monkeypatch, lambda r: httpx.Response(302, headers={"Location": "https://evil.test/"}))
    with pytest.raises(client.SentisenseError) as err:
        client.rating("NVDA")
    assert err.value.reason == "redirect_refused"
    assert len(calls) == 1


def test_a_body_over_the_cap_is_refused(settings, monkeypatch):
    mock(monkeypatch, lambda r: httpx.Response(200, content=b"x" * (client.MAX_BYTES + 1)))
    with pytest.raises(client.SentisenseError) as err:
        client.rating("NVDA")
    assert err.value.reason == "body_too_large"


def test_a_network_error_names_no_url_and_no_key(settings, monkeypatch):
    def boom(request):
        raise httpx.ConnectError(f"failed {request.url}")
    mock(monkeypatch, boom)
    with pytest.raises(client.SentisenseError) as err:
        client.rating("NVDA")
    assert err.value.reason == "provider_unreachable"
    assert "sentisense.ai" not in str(err.value)
    assert KEY not in str(err.value)


def test_invalid_json_is_a_typed_error(settings, monkeypatch):
    mock(monkeypatch, lambda r: httpx.Response(200, content=b"<html>"))
    with pytest.raises(client.SentisenseError) as err:
        client.rating("NVDA")
    assert err.value.reason == "invalid_json"


def test_a_ticker_outside_the_shape_makes_no_request(settings, monkeypatch):
    calls = mock(monkeypatch, lambda r: httpx.Response(200, json={}))
    with pytest.raises(client.SentisenseError):
        client.rating("../admin")
    assert calls == []


def test_a_path_outside_the_allowlist_makes_no_request(settings, monkeypatch):
    calls = mock(monkeypatch, lambda r: httpx.Response(200, json={}))
    with pytest.raises(client.SentisenseError) as err:
        client._read("/api/v1/insights/generate", {})
    assert err.value.reason == "path_refused"
    assert calls == []


def test_no_key_makes_no_request(monkeypatch):
    class S:
        sentisense_api_key = None
    monkeypatch.setattr(client, "get_settings", lambda: S())
    calls = mock(monkeypatch, lambda r: httpx.Response(200, json={}))
    assert client.enabled() is False
    with pytest.raises(client.SentisenseDisabled):
        client.rating("NVDA")
    assert calls == []


def test_each_read_uses_the_measured_path(settings, monkeypatch):
    calls = mock(monkeypatch, lambda r: httpx.Response(200, json={}))
    client.consensus_history("EXA", "2026-08-01", "2026-11-01")
    client.estimates("EXA")
    client.insider_trades("EXA")
    client.fundamentals_history("EXA")
    client.holders("EXA")
    client.metric("EXA", "sentisense", 1, 2)
    client.calendar_for("EXA", "2026-07-01", "2026-12-31")
    client.calendar_next_week()
    client.institutional_quarters()
    client.etf_holdings("QQQ")
    client.etf_aggregate("QQQ", "sentiment")
    paths = [r.url.path for r in calls]
    assert paths == [
        "/api/v1/analyst/EXA/consensus/history", "/api/v1/analyst/EXA/estimates", "/api/v1/insider/trades/EXA",
        "/api/v1/stocks/fundamentals/history", "/api/v1/institutional/holders/EXA",
        "/api/v2/metrics/entity/EXA/metric/sentisense", "/api/v1/calendar/earnings", "/api/v1/calendar/earnings",
        "/api/v1/institutional/quarters", "/api/v1/etfs/QQQ/holdings", "/api/v1/etfs/QQQ/aggregates/sentiment"]
