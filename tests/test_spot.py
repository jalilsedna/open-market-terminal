"""Spot gold and silver via OANDA — network-free. The OANDA stream quote and the daily
read are monkeypatched; the cache is cleared so the @cached read runs per case. Twelve Data is
never asked."""
from __future__ import annotations

from datetime import date

import pytest

from cache import store as cache_store
from dataservices import market
from providers.twelvedata import client as td
from services import oanda_stream, spot

TODAY = date(2026, 11, 19)


@pytest.fixture(autouse=True)
def _no_twelve_data(monkeypatch):
    cache_store.clear()
    monkeypatch.setattr(td, "quote", lambda *a, **k: pytest.fail("Twelve Data was asked"))
    monkeypatch.setattr(market, "_fx_today", lambda: TODAY)


def _quote(mid, state="open"):
    return {"symbol": "X", "bid": mid - 0.1, "ask": mid + 0.1, "mid": mid, "provider": "oanda-stream",
            "freshness": {"state": "live", "market_state": state, "observed_at": "2026-11-19T15:00:00Z"}}


def test_a_stopped_stream_degrades(monkeypatch):
    monkeypatch.setattr(oanda_stream, "enabled", lambda: False)
    r = spot.metals()
    assert r["ok"] is False and r["metals"] == [] and "OANDA" in r["reason"]


def test_gold_and_silver_read_oanda_and_the_change_uses_the_previous_completed_day(monkeypatch):
    monkeypatch.setattr(oanda_stream, "enabled", lambda: True)
    monkeypatch.setattr(oanda_stream, "quote", lambda p, **k: {"XAUUSD": _quote(2424.0)}.get(p))
    monkeypatch.setattr(market, "fx_history", lambda s, **k: [
        {"date": "2026-11-17", "open": 1, "high": 2500, "low": 1, "close": 2390.0},
        {"date": "2026-11-18", "open": 1, "high": 2500, "low": 1, "close": 2400.0},
        {"date": "2026-11-19", "open": 1, "high": 2500, "low": 1, "close": 2424.0}])   # forming
    r = spot.metals()
    assert r["ok"] is True and [m["name"] for m in r["metals"]] == ["Gold"]   # no silver quote
    gold = r["metals"][0]
    assert gold["price"] == 2424.0 and gold["change_pct"] == 1.0 and gold["provider"] == "oanda-stream"
    assert gold["is_market_open"] is True and gold["as_of"] == "2026-11-19T15:00:00Z"
    assert r["not_served"] == ["XPT/USD", "XPD/USD"]


@pytest.mark.parametrize("state, expected", [("open", True), ("unknown", None), ("closed_weekend", False)])
def test_the_market_flag_follows_the_calendar_state_and_unknown_stays_unknown(monkeypatch, state, expected):
    """Review B2: "unknown" (no calendar) is not "market closed"."""
    monkeypatch.setattr(oanda_stream, "enabled", lambda: True)
    monkeypatch.setattr(oanda_stream, "quote", lambda p, **k: _quote(31.0, state))
    monkeypatch.setattr(market, "fx_history", lambda s, **k: [])
    assert {m["is_market_open"] for m in spot.metals()["metals"]} == {expected}


def test_a_stale_quote_carries_its_state_and_a_non_finite_mid_is_left_out(monkeypatch):
    stale = {**_quote(31.0), "freshness": {"state": "stale", "reason": "no tick for 40 s", "market_state": "open"}}
    monkeypatch.setattr(oanda_stream, "enabled", lambda: True)
    monkeypatch.setattr(oanda_stream, "quote", lambda p, **k: {"XAGUSD": stale, "XAUUSD": _quote(float("nan"))}[p])
    monkeypatch.setattr(market, "fx_history", lambda s, **k: [])
    metals = spot.metals()["metals"]
    assert [m["name"] for m in metals] == ["Silver"] and metals[0]["freshness"]["state"] == "stale"


def test_a_failed_daily_read_shows_no_change_never_a_guess(monkeypatch):
    monkeypatch.setattr(oanda_stream, "enabled", lambda: True)
    monkeypatch.setattr(oanda_stream, "quote", lambda p, **k: _quote(31.0))

    def fail(*a, **k):
        raise RuntimeError("down")

    monkeypatch.setattr(market, "fx_history", fail)
    r = spot.metals()
    assert {m["change_pct"] for m in r["metals"]} == {None}


# --- a cached context hit must not carry an old freshness ---------------------------- #
from datetime import UTC, datetime  # noqa: E402

_OPEN = datetime(2026, 11, 17, 15, 0, 0, tzinfo=UTC).timestamp()        # Tuesday, forex week open
_SATURDAY = datetime(2026, 11, 21, 15, 0, 0, tzinfo=UTC).timestamp()    # forex week closed
_CHRISTMAS = datetime(2026, 12, 25, 15, 0, 0, tzinfo=UTC).timestamp()   # Friday holiday, no calendar


@pytest.fixture
def stream_with_gold(monkeypatch):
    """The real OANDA store holds one gold tick, observed and received at `_OPEN`."""
    monkeypatch.setattr(oanda_stream, "enabled", lambda: True)
    monkeypatch.setattr(market, "fx_history", lambda s, **k: [
        {"date": "2026-11-16", "open": 1, "high": 2500, "low": 1, "close": 2400.0}])
    gen = oanda_stream._generation["n"]
    monkeypatch.setattr(oanda_stream, "_state", {"connected": True, "reason": "streaming", "since": None})
    monkeypatch.setattr(oanda_stream, "_ticks", {"XAUUSD": {
        "bid": 2424.0, "ask": 2424.2, "mid": 2424.1, "ts": _OPEN, "received_at": _OPEN,
        "tradeable": True, "gen": gen, "price_problems": ()}})
    return oanda_stream._state


def _gold(now):
    return spot.metals(now=now)["metals"][0]["freshness"]


def test_a_cached_context_hit_past_quote_validity_is_stale_not_live(stream_with_gold):
    assert _gold(_OPEN + 5)["state"] == "live"
    later = _gold(_OPEN + 25)                      # inside the 60 s context cache, past 20 s validity
    assert later["state"] == "stale" and later["age_seconds"] == 25.0


def test_a_cached_context_hit_after_a_disconnect_is_stale(stream_with_gold):
    assert _gold(_OPEN + 5)["state"] == "live"
    stream_with_gold["connected"] = False
    assert _gold(_OPEN + 6)["state"] == "stale"


def test_a_cached_context_hit_after_the_week_closes_is_closed(stream_with_gold):
    assert _gold(_OPEN + 5)["state"] == "live"
    closed = _gold(_SATURDAY)
    assert closed["state"] == "closed" and closed["market_state"] == "closed"


def test_the_previous_close_is_still_cached_between_reads(stream_with_gold, monkeypatch):
    calls = []
    real = market.fx_history
    monkeypatch.setattr(market, "fx_history", lambda s, **k: calls.append(s) or real(s, **k))
    spot.metals(now=_OPEN + 1)
    spot.metals(now=_OPEN + 2)
    assert calls == ["XAUUSD"]      # gold only has a tick: one daily read for two metals() calls


def test_the_quote_gone_after_a_cached_read_drops_the_metal(stream_with_gold):
    assert spot.metals(now=_OPEN + 1)["ok"] is True
    oanda_stream._ticks.clear()
    r = spot.metals(now=_OPEN + 2)
    assert r["ok"] is False and r["metals"] == []


def test_a_future_vendor_time_is_unknown(stream_with_gold):
    oanda_stream._ticks["XAUUSD"]["ts"] = _OPEN + 60
    assert _gold(_OPEN)["state"] == "unknown"


def test_a_holiday_without_a_calendar_is_never_proof_of_live(stream_with_gold):
    """No holiday calendar exists. A quiet holiday feed ages out to stale. It is not called live."""
    oanda_stream._ticks["XAUUSD"].update(ts=_CHRISTMAS - 600, received_at=_CHRISTMAS - 600)
    fresh = _gold(_CHRISTMAS)
    assert fresh["state"] == "stale" and fresh["holiday_aware"] is False
