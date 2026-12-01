"""OANDA v20 candles read for spot forex bars.

Network-free: the adapter runs through `httpx.MockTransport` with the documented candle shape, and
settings are a stub. No token, no vendor call.
"""

from __future__ import annotations

import json
import types

import httpx
import pytest

from providers.oanda import candles as oc
from services import oanda_candles as svc

NOW = 1_763_100_000  # a fixed read time


def _settings(monkeypatch, **kw):
    base = {"oanda_api_token": "tok", "oanda_account_id": "acct", "oanda_env": "practice"}
    base.update(kw)
    monkeypatch.setattr(oc, "get_settings", lambda: types.SimpleNamespace(**base))


def _candle(t: str, o="1.08450", h="1.08510", lo="1.08400", c="1.08495", complete=True, volume=42):
    return {"time": t, "volume": volume, "complete": complete, "mid": {"o": o, "h": h, "l": lo, "c": c}}


def _transport(seen: list[httpx.Request], status: int = 200, body: object = None) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        payload = body if body is not None else {"instrument": "EUR_USD", "granularity": "M15", "candles": []}
        return httpx.Response(status, content=json.dumps(payload).encode())
    return httpx.MockTransport(handler)


def test_the_request_names_the_pair_midpoints_the_granularity_and_no_end_time(monkeypatch):
    _settings(monkeypatch)
    seen: list[httpx.Request] = []
    out = svc.bars("EURUSD", "15m", 72, now_s=NOW, transport=_transport(seen))
    assert out["ok"] is True
    req = seen[0]
    assert req.url.host == "api-fxpractice.oanda.com"
    assert req.url.path == "/v3/instruments/EUR_USD/candles"
    q = dict(req.url.params)
    assert q["price"] == "M" and q["granularity"] == "M15"
    assert q["from"] == str(NOW - 72 * 3600) and q["count"] == str(72 * 4 + 1)
    assert "to" not in q and q["includeFirst"] == "true"
    assert q["alignmentTimezone"] == "UTC" and q["dailyAlignment"] == "0"
    assert req.headers["Authorization"] == "Bearer tok"


def test_live_env_reads_the_live_host(monkeypatch):
    _settings(monkeypatch, oanda_env="live")
    seen: list[httpx.Request] = []
    svc.bars("GBPUSD", "1h", 24, now_s=NOW, transport=_transport(seen))
    assert seen[0].url.host == "api-fxtrade.oanda.com"


def test_complete_is_closed_and_usable_and_incomplete_is_forming(monkeypatch):
    _settings(monkeypatch)
    body = {"candles": [_candle("2025-11-14T05:00:00.000000000Z"),
                        _candle("2025-11-14T05:15:00.000000000Z", complete=False)]}
    out = svc.bars("EURUSD", "15m", 72, now_s=NOW, transport=_transport([], body=body))
    a, b = out["bars"]
    assert (a["status"], a["usable"], b["status"], b["usable"]) == ("closed", True, "forming", False)
    assert a["end_s"] - a["start_s"] == 900
    assert a["open"] == "1.08450" and a["close"] == "1.08495"  # the vendor's own text, decimals kept
    assert a["source"] == "oanda-rest" and out["usable"] == 1


def test_a_missing_price_is_invalid_never_zero(monkeypatch):
    _settings(monkeypatch)
    body = {"candles": [_candle("2025-11-14T05:00:00Z", h=None), _candle("2025-11-14T05:15:00Z", c="0")]}
    out = svc.bars("EURUSD", "15m", 72, now_s=NOW, transport=_transport([], body=body))
    for bar in out["bars"]:
        assert bar["status"] == "invalid" and bar["usable"] is False
        assert bar["open"] is bar["high"] is bar["low"] is bar["close"] is None
    assert out["usable"] == 0


def test_a_complete_flag_that_is_not_a_boolean_is_not_closed(monkeypatch):
    _settings(monkeypatch)
    body = {"candles": [_candle("2025-11-14T05:00:00Z", complete="true")]}
    out = svc.bars("EURUSD", "15m", 72, now_s=NOW, transport=_transport([], body=body))
    assert out["bars"][0]["status"] == "forming" and out["bars"][0]["usable"] is False


def test_numeric_prices_are_read_too():
    rows = oc.parse_candles({"candles": [_candle("2025-11-14T05:00:00Z", o=1.1, h=1.2, lo=1.0, c=1.15)]})
    assert rows[0]["open"] == "1.1" and rows[0]["close"] == "1.15"


@pytest.mark.parametrize("raw", ["1_0", "1e5", "nan", "-1.2", " ", "0.0", "\u0661.\u0662"])
def test_a_price_that_is_not_a_plain_positive_decimal_is_missing(raw):
    rows = oc.parse_candles({"candles": [_candle("2025-11-14T05:00:00Z", o=raw)]})
    assert rows[0]["open"] is None


@pytest.mark.parametrize("body", [[], {}, {"candles": "x"}, "not json"])
def test_an_unreadable_answer_is_a_failed_read_not_an_empty_one(monkeypatch, body):
    _settings(monkeypatch)

    def handler(request):
        text = body if isinstance(body, str) else json.dumps(body)
        return httpx.Response(200, content=text.encode())
    out = svc.bars("EURUSD", "15m", 72, now_s=NOW, transport=httpx.MockTransport(handler))
    assert out == {"ok": False, "reason": "the OANDA candles answer was not readable"}


def test_a_genuine_empty_answer_is_ok_with_no_bars(monkeypatch):
    _settings(monkeypatch)
    out = svc.bars("EURUSD", "15m", 72, now_s=NOW, transport=_transport([], body={"candles": []}))
    assert out["ok"] is True and out["bars"] == [] and out["usable"] == 0


def test_an_entry_that_is_not_an_object_is_an_invalid_bar_not_dropped(monkeypatch):
    _settings(monkeypatch)
    body = {"candles": ["x", _candle("2025-11-14T05:00:00Z")]}
    out = svc.bars("EURUSD", "15m", 72, now_s=NOW, transport=_transport([], body=body))
    assert [b["status"] for b in out["bars"]] == ["invalid", "closed"]


@pytest.mark.parametrize("kw,reason", [({"oanda_api_token": ""}, "no OANDA_API_TOKEN"),
                                       ({"oanda_env": "demo"}, "OANDA_ENV must be practice or live")])
def test_an_unconfigured_read_says_why_and_calls_nothing(monkeypatch, kw, reason):
    _settings(monkeypatch, **kw)
    seen: list[httpx.Request] = []
    out = svc.bars("EURUSD", "15m", 72, now_s=NOW, transport=_transport(seen))
    assert out == {"ok": False, "reason": reason} and seen == []


def test_a_vendor_refusal_names_only_the_status(monkeypatch):
    _settings(monkeypatch)
    out = svc.bars("EURUSD", "15m", 72, now_s=NOW, transport=_transport([], status=401, body={"errorMessage": "x"}))
    assert out == {"ok": False, "reason": "OANDA HTTP 401"}


def test_a_transport_failure_degrades_with_the_class_name_only(monkeypatch):
    _settings(monkeypatch)

    def boom(request):
        raise httpx.ConnectError("secret host detail")
    out = svc.bars("EURUSD", "15m", 72, now_s=NOW, transport=httpx.MockTransport(boom))
    assert out == {"ok": False, "reason": "OANDA candles read failed (ConnectError)"}


@pytest.mark.parametrize("args,reason", [
    (("EURUSD", "2m", 24), "interval must be one of 1m, 5m, 15m, 30m, 1h, 4h, 1d"),
    (("EURUSD", "15m", 0), "hours is 1..240"),
    (("EURUSD", "15m", 241), "hours is 1..240"),
    (("EUR", "15m", 24), "symbol must be a six-letter spot pair, base then quote"),
])
def test_bad_arguments_are_refused_before_any_call(monkeypatch, args, reason):
    _settings(monkeypatch)
    seen: list[httpx.Request] = []
    assert svc.bars(*args, now_s=NOW, transport=_transport(seen)) == {"ok": False, "reason": reason}
    assert seen == []


@pytest.mark.parametrize("interval,hours", [(i, h) for i in ("1m", "15m", "4h", "1d") for h in (1, 70, 71, 240)])
def test_the_window_covers_the_hours_and_ends_at_the_read_time(monkeypatch, interval, hours):
    _settings(monkeypatch)
    step = svc.INTERVAL_S[interval]
    for now in (NOW, NOW + 1, NOW + step - 1):
        seen: list[httpx.Request] = []
        svc.bars("EURUSD", interval, hours, now_s=now, transport=_transport(seen))
        q = seen[0].url.params
        count = int(q["count"])
        assert 1 <= count <= oc.MAX_COUNT
        # the newest bar is the one that holds `now`: the window never stops one bar short
        assert int(q["from"]) + (count - 1) * step == now
        # the window covers the asked hours unless the cap cuts the oldest bars
        assert (count - 1) * step >= hours * 3600 or count == oc.MAX_COUNT


def test_the_count_stays_under_the_cap_for_every_interval(monkeypatch):
    _settings(monkeypatch)
    for interval in svc.INTERVAL_S:
        seen: list[httpx.Request] = []
        svc.bars("EURUSD", interval, 240, now_s=NOW, transport=_transport(seen))
        q = seen[0].url.params
        assert 1 <= int(q["count"]) <= oc.MAX_COUNT
        # the window ends at the read time: the cap cuts the oldest bars, never the newest
        assert int(q["from"]) + (int(q["count"]) - 1) * svc.INTERVAL_S[interval] == NOW


def test_the_route_refuses_a_non_owner():
    from fastapi import HTTPException, Request

    import app.auth as auth
    from app.routers import oanda_candles as route
    original = auth.is_primary_owner
    auth.is_primary_owner = lambda _r: False
    try:
        with pytest.raises(HTTPException) as err:
            route.candles(Request({"type": "http", "headers": []}), "EURUSD")
        assert err.value.status_code == 403
    finally:
        auth.is_primary_owner = original


def test_the_candle_read_lives_in_its_adapter():
    """The token read and the vendor call stay in `providers/oanda/candles.py`."""
    from pathlib import Path
    root = Path(__file__).resolve().parents[1]
    for rel in ("services/oanda_candles.py", "dataservices/oanda_candles.py", "app/routers/oanda_candles.py"):
        src = (root / rel).read_text(encoding="utf-8")
        assert "oanda_api_token" not in src and "httpx" not in src, rel


def test_a_refused_request_logs_the_vendor_request_id_and_message(monkeypatch, caplog):
    """A 401 keeps the vendor RequestID and errorMessage in the log and on the error, never the
    token or the URL in the error text."""
    _settings(monkeypatch)

    def handler(request):
        return httpx.Response(401, headers={"RequestID": "abc-123"},
                              json={"errorMessage": "Insufficient authorization to perform request."})

    with caplog.at_level("WARNING", logger="uvicorn.error"):
        with pytest.raises(oc.OandaStreamHTTPError) as err:
            oc.fetch("EURUSD", "1d", 1_700_000_000, 10, transport=httpx.MockTransport(handler))
    assert err.value.status == 401 and err.value.request_id == "abc-123"
    assert str(err.value) == "OANDA HTTP 401"
    line = " ".join(r.getMessage() for r in caplog.records)
    assert "request_id=abc-123" in line and "Insufficient authorization" in line
    assert "Bearer" not in line and "oanda.com" not in line


# --- the bid/ask parser keeps high and low --------------------------------------- #
def _ba_payload(bid: dict, ask: dict) -> dict:
    return {"candles": [{"time": "2026-11-30T10:00:00.000000000Z", "complete": True,
                         "bid": bid, "ask": ask}]}


def test_parse_bid_ask_reads_high_and_low():
    row = oc.parse_bid_ask(_ba_payload({"o": "1.1", "h": "1.3", "l": "1.0", "c": "1.2"},
                                       {"o": "1.11", "h": "1.31", "l": "1.01", "c": "1.21"}))[0]
    assert (row["bid_open"], row["bid_high"], row["bid_low"], row["bid_close"]) == ("1.1", "1.3", "1.0", "1.2")
    assert (row["ask_open"], row["ask_high"], row["ask_low"], row["ask_close"]) == ("1.11", "1.31", "1.01", "1.21")
    assert row["complete"] is True and isinstance(row["time"], (int, float))


def test_parse_bid_ask_missing_high_is_none():
    row = oc.parse_bid_ask(_ba_payload({"o": "1.1", "l": "1.0", "c": "1.2"},
                                       {"o": "1.11", "h": "1.31", "l": "1.01", "c": "1.21"}))[0]
    assert row["bid_high"] is None
    assert (row["bid_open"], row["bid_low"], row["bid_close"]) == ("1.1", "1.0", "1.2")
    assert row["ask_high"] == "1.31"
