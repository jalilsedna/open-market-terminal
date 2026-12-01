"""Coinbase crypto order-flow provider — normalization, the maker-side inversion, and
pagination. No network: the HTTP boundary (`coinbase._get`) is monkeypatched."""
from __future__ import annotations

import itertools

import pytest


def test_side_inversion_maker_to_aggressor():
    """Coinbase `side` is the MAKER side — the inverse of the aggressor. sell→"A" (taker
    bought), buy→"B" (taker sold). Getting this wrong flips CVD sign."""
    from providers.coinbase import client as coinbase

    assert coinbase._norm({"time": "2026-07-12T00:00:00Z", "price": "1", "size": "2",
                           "side": "sell"})["side"] == "A"
    assert coinbase._norm({"time": "2026-07-12T00:00:00Z", "price": "1", "size": "2",
                           "side": "buy"})["side"] == "B"
    # anything unexpected degrades to the tick-rule sentinel, never a wrong sign
    assert coinbase._norm({"time": "2026-07-12T00:00:00Z", "price": "1", "size": "2",
                           "side": "??"})["side"] == "N"


def test_norm_field_mapping():
    from providers.coinbase import client as coinbase

    out = coinbase._norm({"time": "2026-07-12T07:36:19.734392Z", "price": "63828.31",
                          "size": "0.5", "side": "sell"})
    assert out["price"] == 63828.31 and out["size"] == 0.5 and out["side"] == "A"
    assert abs(out["ts"] - 1783841779.734392) < 1  # epoch seconds


def test_product_normalization():
    from providers.coinbase import client as coinbase

    assert coinbase._product("BTC-USD") == "BTC-USD"
    assert coinbase._product("btc/usd") == "BTC-USD"
    assert coinbase._product("eth_usd") == "ETH-USD"
    assert coinbase._product("SOLUSD") == "SOL-USD"  # missing separator inferred


def test_epoch_malformed_is_zero():
    from providers.coinbase import client as coinbase

    assert coinbase._epoch(None) == 0.0
    assert coinbase._epoch("not-a-date") == 0.0


def test_disabled_raises(monkeypatch):
    from providers.coinbase import client as coinbase

    monkeypatch.setattr(coinbase, "enabled", lambda: False)
    with pytest.raises(RuntimeError):
        coinbase.trades("BTC-USD", "crypto")


def test_trades_returns_chronological(monkeypatch):
    """Coinbase serves newest-first; the provider must return oldest→newest for orderflow/."""
    from providers.coinbase import client as coinbase

    monkeypatch.setattr(coinbase, "enabled", lambda: True)
    rows = [{"time": "2026-07-12T00:00:02Z", "price": "3", "size": "1", "side": "sell"},
            {"time": "2026-07-12T00:00:01Z", "price": "2", "size": "1", "side": "buy"},
            {"time": "2026-07-12T00:00:00Z", "price": "1", "size": "1", "side": "sell"}]
    monkeypatch.setattr(coinbase, "_get", lambda path, params: (rows, {}))

    out = coinbase.trades("BTC-USD", "crypto", limit=3)
    assert [t["price"] for t in out] == [1.0, 2.0, 3.0]  # ascending time


def test_trades_paginates_via_cursor(monkeypatch):
    """When limit spans multiple pages, follow the `cb-after` cursor to older prints."""
    from providers.coinbase import client as coinbase

    monkeypatch.setattr(coinbase, "enabled", lambda: True)
    calls: list[dict] = []
    pages = [
        ([{"time": "2026-07-12T00:00:04Z", "price": "5", "size": "1", "side": "sell"},
          {"time": "2026-07-12T00:00:03Z", "price": "4", "size": "1", "side": "sell"}],
         {"cb-after": "cursor1"}),
        ([{"time": "2026-07-12T00:00:02Z", "price": "3", "size": "1", "side": "sell"},
          {"time": "2026-07-12T00:00:01Z", "price": "2", "size": "1", "side": "sell"}],
         {}),  # no cursor → stop
    ]

    def fake_get(path, params):
        calls.append(dict(params))
        return pages[len(calls) - 1]

    monkeypatch.setattr(coinbase, "_get", fake_get)
    out = coinbase.trades("BTC-USD", "crypto", limit=1500)  # ⇒ max 2 pages
    assert len(calls) == 2 and "after" not in calls[0] and calls[1]["after"] == "cursor1"
    assert [t["price"] for t in out] == [2.0, 3.0, 4.0, 5.0]  # merged, chronological


def test_trades_caps_pages_to_avoid_rate_limit(monkeypatch):
    """A huge requested limit must clamp to _MAX_TRADES so we never fan out into the
    hundreds of rapid requests that trip Coinbase's 429 limiter (the live widget bug)."""
    from providers.coinbase import client as coinbase

    monkeypatch.setattr(coinbase, "enabled", lambda: True)
    monkeypatch.setattr(coinbase, "_PAGE_PAUSE_S", 0)  # no real sleeping in the test
    calls = {"n": 0}

    def fake_get(path, params):
        calls["n"] += 1
        page = [{"time": "2026-07-12T00:00:00Z", "price": "1", "size": "1", "side": "sell"}
                for _ in range(coinbase._PER_PAGE)]
        return page, {"cb-after": f"c{calls['n']}"}  # always another cursor

    monkeypatch.setattr(coinbase, "_get", fake_get)
    out = coinbase.trades("BTC-USD", "crypto", limit=1_000_000)
    max_pages = coinbase._MAX_TRADES // coinbase._PER_PAGE
    assert calls["n"] == max_pages and len(out) == coinbase._MAX_TRADES


# --------------------------------------------------------------------------------------------- #
# Daily candles: pages inside the documented 300-candle limit, strict rows
# --------------------------------------------------------------------------------------------- #

def _day_ts(day: str) -> int:
    from datetime import UTC, datetime
    return int(datetime.fromisoformat(f"{day}T00:00:00").replace(tzinfo=UTC).timestamp())


def _candle_server(monkeypatch, *, extra=None):
    """`_get` for the candle path: every day of the asked range, newest first, plus `extra` rows."""
    from datetime import UTC, date, datetime, timedelta

    from providers.coinbase import client as coinbase
    pages: list[dict] = []

    def fake_get(path, params):
        pages.append({"path": path, **params})
        first = date.fromisoformat(params["start"][:10])
        last = datetime.fromisoformat(params["end"].replace("Z", "+00:00")).astimezone(UTC).date()
        days = [first + timedelta(days=i) for i in range((last - first).days + 1)]
        rows = [[_day_ts(d.isoformat()), 1.0, 3.0, 2.0, 2.5, 10.0] for d in reversed(days)]
        return rows + list(extra or []), {}

    monkeypatch.setattr(coinbase, "_get", fake_get)
    return pages


def test_daily_candles_page_inside_the_documented_limit(monkeypatch):
    from datetime import UTC, date, datetime, timedelta

    from providers.coinbase import client as coinbase
    pages = _candle_server(monkeypatch)
    now = datetime(2026, 11, 16, 15, 30, tzinfo=UTC)
    start = date(2025, 1, 1)
    rows = coinbase.daily_candles("BTC-USD", start=start, now=now)
    want = (now.date() - start).days + 1
    assert len(rows) == want and rows[0]["date"] == "2025-01-01" and rows[-1]["date"] == "2026-11-16"
    assert [r["date"] for r in rows] == sorted(r["date"] for r in rows)        # ascending
    assert len(pages) == -(-want // coinbase.PAGE_DAYS)                         # ceil: no extra page
    for p in pages:
        assert p["path"] == "/products/BTC-USD/candles" and p["granularity"] == 86400
        first = date.fromisoformat(p["start"][:10])
        last = date.fromisoformat(p["end"][:10])
        assert (last - first).days + 1 <= coinbase.PAGE_DAYS                  # at most 300 candles
    assert pages[0]["start"] == "2025-01-01T00:00:00Z"
    assert pages[0]["end"].endswith("T23:59:59Z")                               # a whole last day
    assert pages[-1]["end"] == "2026-11-16T15:30:00Z"                           # the last page ends now
    starts = [date.fromisoformat(p["start"][:10]) for p in pages]
    assert all(b - a == timedelta(days=coinbase.PAGE_DAYS) for a, b in itertools.pairwise(starts))
    # The documented field order: [time, low, high, open, close, volume].
    assert rows[0] == {"date": "2025-01-01", "open": 2.0, "high": 3.0, "low": 1.0, "close": 2.5,
                       "volume": 10.0}


def test_daily_candles_depth_without_a_start_and_the_cap(monkeypatch):
    from datetime import UTC, date, datetime

    from providers.coinbase import client as coinbase
    _candle_server(monkeypatch)
    now = datetime(2026, 11, 16, 1, 0, tzinfo=UTC)
    assert len(coinbase.daily_candles("BTC-USD", start=None, now=now)) == coinbase.DEFAULT_DAYS
    assert len(coinbase.daily_candles("BTC-USD", start=date(2000, 1, 1), now=now)) == coinbase.MAX_DAYS
    assert coinbase.daily_candles("BTC-USD", start=date(2026, 11, 17), now=now) == []


@pytest.mark.parametrize("bad", [
    [1, 2, 3],                                                    # too few fields
    ["x", 1.0, 3.0, 2.0, 2.5, 10.0],                              # time not a number
    [None, 1.0, 3.0, 2.0, 2.5, 10.0],
    [True, 1.0, 3.0, 2.0, 2.5, 10.0],                             # a boolean is not a time
    [_day_ts("2026-11-15") + 3600, 1.0, 3.0, 2.0, 2.5, 10.0],     # not 00:00 UTC
    [_day_ts("2026-11-15") + 0.5, 1.0, 3.0, 2.0, 2.5, 10.0],      # a fractional time
    [_day_ts("2026-11-15"), 1.0, 3.0, 2.0, None, 10.0],           # a price that is not a number
    [_day_ts("2026-11-15"), 1.0, 3.0, 2.0, 2.5, float("nan")],    # non-finite volume
    [_day_ts("2026-11-18"), 1.0, 3.0, 2.0, 2.5, 10.0],            # after the asked range
    {"time": 1},                                                  # not a row
], ids=["short", "text-time", "null-time", "bool-time", "unaligned", "fractional", "null-price",
        "nan-volume", "outside-range", "object"])
def test_one_bad_candle_refuses_the_whole_read(monkeypatch, bad):
    from datetime import UTC, date, datetime

    from providers.coinbase import client as coinbase
    _candle_server(monkeypatch, extra=[bad])
    with pytest.raises(coinbase.CoinbaseError) as err:
        coinbase.daily_candles("BTC-USD", start=date(2026, 11, 1),
                               now=datetime(2026, 11, 16, 9, tzinfo=UTC))
    assert err.value.transport == "malformed"


def test_a_non_finite_price_is_returned_for_the_caller_to_refuse():
    """The data service names non-finite prices with their dates (`daily_bars.finite_ohlc`)."""
    import math
    from datetime import date

    from providers.coinbase.client import _candle
    row = _candle([_day_ts("2026-11-15"), 1.0, 3.0, 2.0, float("nan"), 1.0],
                  date(2026, 11, 1), date(2026, 11, 16))
    assert math.isnan(row["close"]) and row["date"] == "2026-11-15"


def test_a_failed_request_is_typed_and_never_names_the_url(monkeypatch):
    import io
    import urllib.error
    from datetime import UTC, date, datetime

    from providers.coinbase import client as coinbase

    def fail(path, params):
        raise urllib.error.HTTPError("https://api.exchange.coinbase.com/x", 429, "Too Many", {},
                                     io.BytesIO(b""))

    monkeypatch.setattr(coinbase, "_get", fail)
    with pytest.raises(coinbase.CoinbaseError) as err:
        coinbase.daily_candles("BTC-USD", start=date(2026, 11, 1),
                               now=datetime(2026, 11, 16, tzinfo=UTC))
    assert err.value.status == 429 and "https://" not in str(err.value)
    with pytest.raises(coinbase.CoinbaseError) as err:
        coinbase.product("BTC-USD")
    assert err.value.status == 429


def test_the_product_record_must_carry_an_id(monkeypatch):
    from providers.coinbase import client as coinbase
    monkeypatch.setattr(coinbase, "_get", lambda path, params: ({"message": "x"}, {}))
    with pytest.raises(coinbase.CoinbaseError) as err:
        coinbase.product("BTC-USD")
    assert err.value.transport == "malformed"


def test_every_request_waits_for_the_pace_interval(monkeypatch):
    """The documented limit is 10 requests a second for each IP: the process sends fewer."""
    from types import SimpleNamespace

    from providers.coinbase import client as coinbase
    clock = {"t": 100.0}
    slept: list[float] = []

    def sleep(s):
        slept.append(s)
        clock["t"] += s

    # The client's own `time` only: a frozen global clock would hang every timed wait in the process.
    monkeypatch.setattr(coinbase, "time", SimpleNamespace(monotonic=lambda: clock["t"], sleep=sleep))
    monkeypatch.setattr(coinbase, "_last_request", [0.0])
    for _ in range(3):
        coinbase._pace()
    assert slept == [pytest.approx(coinbase._MIN_INTERVAL_S)] * 2
    assert 1 / coinbase._MIN_INTERVAL_S < 10


def test_the_pace_never_waits_longer_than_one_interval(monkeypatch):
    """CI 2026-11-16: a stored request time ahead of the clock made the next request wait minutes,
    and every crypto read timed out. The wait is at most one interval."""
    from types import SimpleNamespace

    from providers.coinbase import client as coinbase
    slept: list[float] = []
    monkeypatch.setattr(coinbase, "time", SimpleNamespace(monotonic=lambda: 50.0, sleep=slept.append))
    monkeypatch.setattr(coinbase, "_last_request", [1_200.0])     # ahead of the clock
    coinbase._pace()
    assert slept == [pytest.approx(coinbase._MIN_INTERVAL_S)]
