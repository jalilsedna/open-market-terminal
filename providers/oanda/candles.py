"""OANDA v20 candles — the REST read of spot forex bars (MAR-176).

This module owns the vendor half of the candle read: the `oanda_api_token` and `oanda_env` reads,
the REST host, the request and the parser. `services/oanda_candles.py` never sees the token.

Vendor facts this module relies on (read 2026-11-14):
  * v20 OpenAPI (github.com/oanda/v20-openapi, json/v20.json, version 3.0.25): path
    `/instruments/{instrument}/candles` under basePath `/v3`. "Count should not be specified if
    both the start and end parameters are provided". `alignmentTimezone`: "Note that the returned
    times will still be represented in UTC." No default and no count maximum are stated.
  * developer.oanda.com/rest-live-v20/instrument-df: Candlestick `time` "The start time of the
    candlestick". `complete`: "A complete candlestick is one whose ending time is not in the
    future." `mid` is "Only provided if midpoint-based candles were requested". CandlestickData
    `o`, `h`, `l`, `c` are PriceValue. Granularities M1, M5, M15, M30, H1, H4 and D.
  * developer.oanda.com/rest-live-v20/development-guide: hosts `https://api-fxpractice.oanda.com`
    and `https://api-fxtrade.oanda.com`. REST: "120 requests per second".
  * developer.oanda.com/rest-live-v20/authentication: the token goes "as a Bearer token".
  * `includeFirst`: "whether the candlestick that is covered by the from time should be included".
    No default is stated, so this module sends `includeFirst=true`.
  * v20 Python SDK (github.com/oanda/v20-python, src/v20/instrument.py, `candles` docstring, read
    2026-11-20, MAR-238): the `price` parameter "Can contain any combination of the characters "M"
    (midpoint candles) "B" (bid candles) and "A" (ask candles)." The Candlestick schema says `bid` is
    "Only provided if bid-based candles were requested", and the same for `ask`.
Not verified: whether PriceValue is a JSON string or a number (both are read here), that practice
candles equal live candles, and the most candles one request returns.
"""

from __future__ import annotations

import logging
import math
import re
from typing import Any

import httpx

from config import get_settings
from providers.oanda.stream import (
    BAD_ENV,
    NO_TOKEN,
    OandaStreamHTTPError,
    OandaStreamUnavailable,
    instrument_for,
    parse_time,
)

REST_HOSTS = {
    "practice": "https://api-fxpractice.oanda.com",
    "live": "https://api-fxtrade.oanda.com",
}
TIMEOUT_S = 10.0
#: Our own cap on one request. The vendor's maximum is not verified, so the cap stays small.
MAX_COUNT = 500

_DECIMAL = re.compile(r"[0-9]+(\.[0-9]+)?")
_log = logging.getLogger("uvicorn.error")
#: The longest vendor `errorMessage` kept in the log line (MAR-220).
_ERROR_TEXT_MAX = 160


def _vendor_error(response: httpx.Response) -> str | None:
    """The vendor's `errorMessage` of a refused request, clipped, or None. OANDA sends a JSON body with
    this field on an error. It never holds the token, which is only in our request header."""
    try:
        body = response.json()
    except ValueError:
        return None
    text = body.get("errorMessage") if isinstance(body, dict) else None
    return str(text).strip()[:_ERROR_TEXT_MAX] if text else None


class OandaCandlesUnreadable(Exception):
    """A 200 answer that is not a JSON object with a `candles` list. Carries no vendor text."""


#: Our interval name -> the vendor's CandlestickGranularity.
GRANULARITY = {"1m": "M1", "5m": "M5", "15m": "M15", "30m": "M30", "1h": "H1", "4h": "H4", "1d": "D"}


def _price_text(raw: object) -> str | None:
    """A PriceValue as the vendor wrote it, or None when it is not a finite positive number."""
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip()
    if not _DECIMAL.fullmatch(text):
        return None
    try:
        value = float(text)
    except ValueError:
        return None
    return text if math.isfinite(value) and value > 0 else None


def parse_candles(payload: object) -> list[dict[str, Any]]:
    """The `candles` array as `{time, open, high, low, close, volume, complete}` dicts.

    `time` is unix seconds or None. A price is the vendor's own decimal text or None. `complete` is
    the vendor's boolean, or None when the field is absent or not a boolean. Nothing is dropped: an
    entry that is not an object comes back with every field None. Raises `OandaCandlesUnreadable`
    when the payload is not an object with a `candles` list.
    """
    candles = payload.get("candles") if isinstance(payload, dict) else None
    if not isinstance(candles, list):
        raise OandaCandlesUnreadable("the candles answer is not readable")
    out: list[dict[str, Any]] = []
    for c in candles:
        if not isinstance(c, dict):
            c = {}
        mid = c.get("mid") if isinstance(c.get("mid"), dict) else {}
        complete = c.get("complete")
        volume = c.get("volume")
        out.append({
            "time": parse_time(c.get("time")),
            "open": _price_text(mid.get("o")),
            "high": _price_text(mid.get("h")),
            "low": _price_text(mid.get("l")),
            "close": _price_text(mid.get("c")),
            "volume": volume if isinstance(volume, int) and not isinstance(volume, bool) else None,
            "complete": complete if isinstance(complete, bool) else None,
        })
    return out


def parse_bid_ask(payload: object) -> list[dict[str, Any]]:
    """The `candles` array of a `price=BA` answer as `{time, bid_open, bid_high, bid_low, bid_close,
    ask_open, ask_high, ask_low, ask_close, complete}` dicts (MAR-238; high and low MAR-304).

    The rules of `parse_candles` apply: `time` is unix seconds or None, a price is the vendor's own
    decimal text or None, and nothing is dropped. Raises `OandaCandlesUnreadable` when the payload is
    not an object with a `candles` list.
    """
    candles = payload.get("candles") if isinstance(payload, dict) else None
    if not isinstance(candles, list):
        raise OandaCandlesUnreadable("the candles answer is not readable")
    out: list[dict[str, Any]] = []
    for c in candles:
        if not isinstance(c, dict):
            c = {}
        bid = c.get("bid") if isinstance(c.get("bid"), dict) else {}
        ask = c.get("ask") if isinstance(c.get("ask"), dict) else {}
        complete = c.get("complete")
        out.append({
            "time": parse_time(c.get("time")),
            "bid_open": _price_text(bid.get("o")),
            "bid_high": _price_text(bid.get("h")),
            "bid_low": _price_text(bid.get("l")),
            "bid_close": _price_text(bid.get("c")),
            "ask_open": _price_text(ask.get("o")),
            "ask_high": _price_text(ask.get("h")),
            "ask_low": _price_text(ask.get("l")),
            "ask_close": _price_text(ask.get("c")),
            "complete": complete if isinstance(complete, bool) else None,
        })
    return out


def fetch(symbol: str, interval: str, from_s: int, count: int,
          transport: httpx.BaseTransport | None = None, *, daily_alignment: int = 0,
          alignment_timezone: str = "UTC") -> list[dict[str, Any]]:
    """At most `count` midpoint candles of one pair from a unix time on. Days start at the hour
    `daily_alignment` of `alignment_timezone`: 00:00 UTC unless the caller names another start.
    No `to` is sent, so the request never names a time after the vendor's clock.

    Raises `ValueError` for a bad pair or interval, `OandaCandlesUnreadable` for a 200 answer that
    is not a candle list, `OandaStreamUnavailable` (NO_TOKEN, BAD_ENV)
    when the read cannot run, `OandaStreamHTTPError` for a status other than 200, and what httpx
    raised for a transport failure.
    """
    return parse_candles(_get(symbol, interval, from_s, count, "M", transport,
                              daily_alignment, alignment_timezone))


def fetch_bid_ask(symbol: str, interval: str, from_s: int, count: int,
                  transport: httpx.BaseTransport | None = None, *, daily_alignment: int = 0,
                  alignment_timezone: str = "UTC") -> list[dict[str, Any]]:
    """At most `count` bid and ask candles (`price=BA`) of one pair from a unix time on, as
    `parse_bid_ask` reads them (MAR-238). The arguments and the failures are those of `fetch`."""
    return parse_bid_ask(_get(symbol, interval, from_s, count, "BA", transport,
                              daily_alignment, alignment_timezone))


def _get(symbol: str, interval: str, from_s: int, count: int, price: str,
         transport: httpx.BaseTransport | None, daily_alignment: int,
         alignment_timezone: str) -> object:
    """The decoded JSON answer of one candles request, or None when the body is not JSON."""
    instrument = instrument_for(symbol)
    granularity = GRANULARITY.get(interval)
    if granularity is None:
        raise ValueError("unknown interval")
    if isinstance(count, bool) or not isinstance(count, int) or not 1 <= count <= MAX_COUNT:
        raise ValueError("count out of range")
    if (isinstance(daily_alignment, bool) or not isinstance(daily_alignment, int)
            or not 0 <= daily_alignment <= 23):
        raise ValueError("daily alignment out of range")
    s = get_settings()
    token = (s.oanda_api_token or "").strip()
    if not token:
        raise OandaStreamUnavailable(NO_TOKEN)
    host = REST_HOSTS.get(str(s.oanda_env or "").strip().lower())
    if host is None:
        raise OandaStreamUnavailable(BAD_ENV)
    params = {"price": price, "granularity": granularity, "from": str(int(from_s)), "count": str(count),
              "includeFirst": "true",
              "dailyAlignment": str(daily_alignment), "alignmentTimezone": alignment_timezone}
    with httpx.Client(timeout=TIMEOUT_S, transport=transport,
                      headers={"Authorization": f"Bearer {token}",
                               "Accept-Datetime-Format": "RFC3339"}) as client:
        response = client.get(f"{host}/v3/instruments/{instrument}/candles", params=params)
    if response.status_code != 200:
        # MAR-220: a transient 401 was seen once and not reproduced. Keep what makes the next one measurable.
        request_id = response.headers.get("RequestID")
        _log.warning("oanda candles: %s %s HTTP %s request_id=%s error=%s", instrument, granularity,
                     response.status_code, request_id, _vendor_error(response))
        raise OandaStreamHTTPError(response.status_code, request_id)
    try:
        return response.json()
    except ValueError:
        return None
