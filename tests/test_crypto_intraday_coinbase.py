"""Crypto intraday reads Coinbase Exchange only.

Twelve Data now serves stocks and ETFs. The crypto 1m to 4h bars come from Coinbase candles: the
documented granularities are read directly, and 30m, 2h and 4h are built on the UTC grid. Weekly
and monthly crypto still read Twelve Data. Network-free: the client's HTTP call is faked.
"""
from __future__ import annotations

import io
import json
import urllib.error
import urllib.parse
from datetime import UTC, datetime

import pytest

from dataservices import market, price_history
from providers.coinbase import client as cb

_REAL_CB_GET = cb._get
NOW = datetime(2026, 11, 19, 15, 7, 30, tzinfo=UTC)
NOW_S = int(NOW.timestamp())


class _Resp(io.BytesIO):
    headers: dict = {}

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _fake(monkeypatch, buckets_by_gran: dict[int, list[list]], *, product: dict | int | None = None):
    """Coinbase answers: `/products/BTC-USD` → the product record (or an HTTP status), and
    `/products/BTC-USD/candles` → the buckets of that granularity inside `start`..`end`, newest
    first. Every request is recorded."""
    calls: list[dict] = []
    monkeypatch.setattr(cb, "_get", _REAL_CB_GET)
    monkeypatch.setattr(cb, "_MIN_INTERVAL_S", 0.0)
    monkeypatch.setattr(cb, "_last_request", [0.0])
    record = {"id": "BTC-USD", "base_currency": "BTC", "quote_currency": "USD", "status": "online"} \
        if product is None else product

    def urlopen(req, timeout=None):
        url = urllib.parse.urlparse(req.full_url)
        q = {k: v[0] for k, v in urllib.parse.parse_qs(url.query).items()}
        calls.append({"path": url.path, **q})
        if url.netloc not in ("api.exchange.coinbase.com", "api.twelvedata.com"):
            raise AssertionError(url.netloc)
        if url.netloc == "api.twelvedata.com":
            raise AssertionError("Twelve Data was asked for crypto intraday")
        if url.path.endswith("/candles"):
            g = int(q["granularity"])
            lo = int(datetime.fromisoformat(q["start"].replace("Z", "+00:00")).timestamp())
            hi = int(datetime.fromisoformat(q["end"].replace("Z", "+00:00")).timestamp())
            body = [b for b in reversed(buckets_by_gran.get(g, [])) if lo <= b[0] <= hi]
            return _Resp(json.dumps(body).encode())
        if isinstance(record, int):
            raise urllib.error.HTTPError(req.full_url, record, "x", {}, io.BytesIO(b"{}"))
        return _Resp(json.dumps(record).encode())

    monkeypatch.setattr(cb.urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(market, "_utc_now", lambda: NOW)
    return calls


def _bucket(ts, o, h, low, c, v=1.0):
    return [ts, low, h, o, c, v]


H = 3600
T0 = NOW_S - NOW_S % (4 * H) - 4 * H          # the start of the 4h bar before the forming one


def test_one_hour_reads_coinbase_buckets_with_the_utc_start_as_the_date(monkeypatch):
    calls = _fake(monkeypatch, {H: [_bucket(T0, 10, 12, 9, 11), _bucket(T0 + H, 11, 13, 10, 12)]})
    rows = market.crypto_history("BTC-USD", start_date="2026-11-18", interval="1h")
    assert [(r["date"], r["open"], r["close"]) for r in rows] == [
        (datetime.fromtimestamp(T0, UTC).strftime("%Y-%m-%d %H:%M:%S"), 10.0, 11.0),
        (datetime.fromtimestamp(T0 + H, UTC).strftime("%Y-%m-%d %H:%M:%S"), 11.0, 12.0)]
    assert all(r["_provider"] == "coinbase" for r in rows)
    assert {c["granularity"] for c in calls if c["path"].endswith("/candles")} == {str(H)}


def test_four_hours_are_built_from_one_hour_buckets_on_the_utc_grid(monkeypatch):
    buckets = [_bucket(T0, 10, 12, 9, 11, 1), _bucket(T0 + H, 11, 15, 10, 14, 2),
               _bucket(T0 + 3 * H, 14, 14, 8, 9, 3),                 # T0+2h had no trade
               _bucket(T0 + 4 * H, 9, 10, 9, 10, 4)]                 # the forming 4h bar
    _fake(monkeypatch, {H: buckets})
    rows = market.crypto_history("BTC-USD", start_date="2026-11-18", interval="4h")
    assert [(r["open"], r["high"], r["low"], r["close"], r["volume"]) for r in rows] == [
        (10.0, 15.0, 8.0, 9.0, 6.0), (9.0, 10.0, 9.0, 10.0, 4.0)]
    assert rows[0][market.twelvedata.IDENTITY]["interval"] == "4h"


def test_thirty_minutes_read_fifteen_minute_buckets(monkeypatch):
    calls = _fake(monkeypatch, {900: [_bucket(T0, 1, 2, 1, 2), _bucket(T0 + 900, 2, 3, 2, 3)]})
    rows = market.crypto_history("BTC-USD", start_date="2026-11-18", interval="30m")
    assert [(r["open"], r["close"]) for r in rows] == [(1.0, 3.0)]
    assert {c["granularity"] for c in calls if c["path"].endswith("/candles")} == {"900"}


@pytest.mark.parametrize("interval, per_bar", [("1min", 1), ("4h", 4), ("2h", 2)])
def test_one_read_serves_at_most_the_bar_cap_in_pages_of_300(monkeypatch, interval, per_bar):
    """Review F1: the cap counts BARS, as Twelve Data did, so a deep 4h read is not cut to 1250 bars."""
    calls = _fake(monkeypatch, {60: [], 3600: []})
    assert market.crypto_history("BTC-USD", start_date="2015-01-01", interval=interval) == []
    pages = [c for c in calls if c["path"].endswith("/candles")]
    assert len(pages) == -(-market.COINBASE_INTRADAY_MAX_BARS * per_bar // cb.PAGE_CANDLES)
    span = int(pages[0]["granularity"]) * per_bar
    first = int(datetime.fromisoformat(pages[0]["start"].replace("Z", "+00:00")).timestamp())
    assert first % span == 0 and first == NOW_S - NOW_S % span - (market.COINBASE_INTRADAY_MAX_BARS - 1) * span


def test_sixty_minutes_is_the_one_hour_read(monkeypatch):
    _fake(monkeypatch, {H: [_bucket(T0, 10, 12, 9, 11)]})
    assert [r["open"] for r in market.crypto_history("BTC-USD", start_date="2026-11-18", interval="60m")] == [10.0]


def test_a_product_that_does_not_match_is_refused_before_any_candle(monkeypatch):
    calls = _fake(monkeypatch, {H: []}, product={"id": "BTC-USD", "base_currency": "BTC",
                                                 "quote_currency": "USDT"})
    with pytest.raises(price_history.HistoryUnavailable) as err:
        market.crypto_history("BTC-USD", interval="1h")
    assert err.value.kind == "identity_mismatch"
    assert not [c for c in calls if c["path"].endswith("/candles")]


def test_an_unlisted_product_is_unavailable_never_another_source(monkeypatch):
    _fake(monkeypatch, {H: []}, product=404)
    with pytest.raises(price_history.HistoryUnavailable) as err:
        market.crypto_history("BTC-USD", interval="1h")
    assert err.value.kind == "venue_unavailable"


@pytest.mark.parametrize("bad, why", [
    ([[T0 + 7, 1, 2, 1, 2, 1]], "off the granularity grid"),
    ([[T0, 1, 2, 1, 2, float("inf")]], "non-finite volume"),
    ([[T0, "x", 2, 1, 2, 1]], "malformed row"),
    ([[T0, 5, 4, 4.5, 4.5, 1]], "outside its low-high range"),      # low 5 > high 4
    ([[T0, 1, 2, 3, 1.5, 1]], "outside its low-high range"),        # open 3 > high 2
])
def test_one_bad_bucket_refuses_the_read(monkeypatch, bad, why):
    _fake(monkeypatch, {H: bad})
    with pytest.raises(cb.CoinbaseError, match=why):
        cb.intraday_candles("BTC-USD", H, start_s=T0, now_s=NOW_S)
    with pytest.raises(price_history.HistoryUnavailable) as err:
        market.crypto_history("BTC-USD", start_date="2026-11-18", interval="1h")
    assert err.value.kind == "malformed"


def test_a_bucket_answered_twice_refuses_the_read(monkeypatch):
    _fake(monkeypatch, {H: [_bucket(T0, 1, 2, 1, 2), _bucket(T0, 1, 2, 1, 2)]})
    with pytest.raises(cb.CoinbaseError, match="answered twice"):
        cb.intraday_candles("BTC-USD", H, start_s=T0, now_s=NOW_S)


def test_weekly_crypto_is_not_a_coinbase_intraday_interval():
    assert "1week" not in market.COINBASE_INTRADAY and "1month" not in market.COINBASE_INTRADAY
    assert set(market.COINBASE_INTRADAY.values()) <= {(g, k) for g in cb.INTRADAY_GRANULARITIES
                                                      for k in (1, 2, 4)}
