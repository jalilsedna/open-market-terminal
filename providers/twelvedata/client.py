"""Twelve Data provider — cheap, broad multi-asset REST (forex · crypto · commodities/spot).

A direct provider client (like `providers/coinbase/client.py`) for Twelve Data's
`time_series` + `quote` endpoints. It is a **fallback source** for FX and crypto history and a
**spot-commodity** source (incl. the metals XAU/USD · XAG/USD that yfinance delisted), so the
terminal keeps working when another FX/crypto source is thin.

Credits: Twelve Data rate-limits by API credits/minute (free = 8/min, 800/day; Grow = 55/min+).
Every caller here sits behind the `@cached` TTLs + the circuit breaker, so a warm read costs
zero credits and a persistent outage opens a visible breaker instead of burning the budget.

Symbols are normalized to Twelve Data's `BASE/QUOTE` pair form (EUR/USD, BTC/USD, XAU/USD) from
the terminal's usual spellings (EURUSD, BTC-USD, XAUUSD). Read-only data only — no order path.
Degrades cleanly: unconfigured → `[]`/`{}` (callers fall back); a live API error is logged and
degrades to empty (use `check()` for an explicit, raising probe, e.g. the Doctor view). stdlib
`urllib` only — no new dependency.
"""
from __future__ import annotations

import json
import logging
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from config import get_settings

_BASE = "https://api.twelvedata.com"
_UA = "market-terminal/1.0"
_TIMEOUT = 15
_MAX_OUTPUT = 5000        # Twelve Data caps time_series at 5000 points/request
#: The documented cap, for a caller that pages (`services/crypto_intraday_ingest.py`). Support article
#: "How to get historical prices", read 2026-11-01: "the maximum value to be set is 5000".
MAX_OUTPUT = _MAX_OUTPUT
_log = logging.getLogger("uvicorn.error")

# Terminal interval → Twelve Data interval.
_INTERVALS = {
    "1d": "1day", "1day": "1day", "1w": "1week", "1wk": "1week", "1week": "1week",
    "1mo": "1month", "1month": "1month", "1m": "1min", "1min": "1min", "5m": "5min",
    "5min": "5min", "15m": "15min", "15min": "15min", "30m": "30min", "30min": "30min",
    "1h": "1h", "60m": "1h", "2h": "2h", "4h": "4h",
}
# Quote currencies used to split a joined pair (longest first so USDT beats USD).
_QUOTE_SUFFIXES = ("USDT", "USDC", "USD", "EUR", "GBP", "JPY", "AUD", "CAD", "CHF", "NZD", "BTC")

#: Twelve Data's name for each quote currency the validated history uses (`meta.currency_quote`).
#: A `-USD` series served in USDT, or an FX pair quoted in the wrong currency, fails identity.
#: A quote with no entry here fails identity for every pair. GBP, AUD and NZD were measured on the
#: box 2026-11-16 (MAR-217): EUR/GBP, EUR/AUD and AUD/NZD answered these `currency_quote` names.
QUOTE_NAMES = {"USD": "US Dollar", "JPY": "Japanese Yen", "CHF": "Swiss Franc",
               "CAD": "Canadian Dollar", "GBP": "British Pound", "AUD": "Australian Dollar",
               "NZD": "New Zealand Dollar"}
#: THE venue crypto USD history is served from — recent reads (`market.crypto_history`) and stored
#: history (`services/bar_history_ingest.py`) alike, so the two are one instrument (owner decisions
#: 2026-10-20, #1668 and `docs/defects.md` §7 item 55). Unasked, Twelve Data serves crypto from
#: Binance labelled "US Dollar" (box stage 2026-10-20, all 11 coins); Binance lists no fiat-USD spot
#: book, so that label is unverifiable. A coin not served on this venue is UNAVAILABLE — never
#: another venue, a stablecoin quote or another provider.
CRYPTO_USD_VENUE = "Coinbase Pro"
#: Row key carrying the instrument a crypto series was VERIFIED as (`stamp_identity`). Its fields
#: are `services/barstore.py`'s `bar_series_provenance` columns, so a stored series and a recent
#: one compare field by field (`barstore.splice_stored`).
IDENTITY = "_identity"


def venue_reason(served_exchange: object, venue: str | None) -> str | None:
    """Why the served venue fails identity, or None (no venue asked, or it matches). Pure."""
    if venue is None or served_exchange == venue:
        return None
    return f"identity: served by exchange {served_exchange!r}, asked for {venue!r}"


def identity_reasons(symbol: str, meta: dict, *, interval: str, exchange: str | None) -> list[str]:
    """Why Twelve Data's own `meta` does not prove it served `symbol` as asked; [] when it does.
    Pure. ONE rule for the validated ingest and the live crypto read: the pair (base AND quote
    codes) exactly, the interval, the quote currency's NAME (case-insensitive) and — when a venue
    was asked for — that venue exactly. Asking for USD is not proof; the answer must say it."""
    meta = meta if isinstance(meta, dict) else {}
    reasons: list[str] = []
    requested = _pair(symbol)
    if meta.get("symbol") != requested:
        reasons.append(f"identity: served {meta.get('symbol')!r}, asked for {requested!r}")
    want_interval = _INTERVALS.get(interval, interval)
    if meta.get("interval") != want_interval:
        reasons.append(f"interval: served {meta.get('interval')!r}, asked for {want_interval!r}")
    expected_quote = QUOTE_NAMES.get(requested.rpartition("/")[2])
    served_quote = str(meta.get("currency_quote") or "").strip().lower()
    if expected_quote is None or served_quote != expected_quote.lower():
        reasons.append(f"identity: quote currency {meta.get('currency_quote')!r}, "
                       f"expected {expected_quote!r}")
    if why := venue_reason(meta.get("exchange"), exchange):
        reasons.append(why)
    return reasons


def stamp_identity(rows: list[dict], meta: dict, *, interval: str) -> list[dict]:
    """Copies of `rows`, each carrying the verified instrument under `IDENTITY` (and the provider
    under `_provider`, the stamp every FX/crypto consumer already reads). Call only after
    `identity_reasons` came back empty. `interval` is the terminal's label (`1d`), the one
    `bar_series_provenance` stores."""
    ident = {"provider": "twelvedata", "provider_symbol": meta.get("symbol"),
             "exchange": meta.get("exchange"), "currency_quote": meta.get("currency_quote"),
             "interval": interval}
    return [{**r, "_provider": "twelvedata", IDENTITY: ident} for r in rows]


class TwelveDataError(RuntimeError):
    """A Twelve Data request failed. `status` is the error envelope's `code` (or the HTTP status)
    when the provider answered; `transport` the exception class name when it never did. Callers
    classify on these attributes (`price_history._classify`), never by parsing the message.

    A `RuntimeError`, with the message it always had, so every existing `except` keeps working."""

    def __init__(self, message: str, *, status: int | None = None,
                 transport: str | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.transport = transport


class TwelveDataDisabled(TwelveDataError):
    """No Twelve Data key configured."""


def enabled() -> bool:
    return bool(get_settings().twelvedata_api_key)


def key_present(settings: Any) -> bool:
    """Whether `settings` (the caller's, e.g. `/doctor`'s) carries a Twelve Data key — presence only."""
    return bool(getattr(settings, "twelvedata_api_key", None))


def _as_error(exc: Exception, what: str = "time_series") -> TwelveDataError:
    """Any failure of one request as a `TwelveDataError` — status when the provider answered,
    transport class otherwise. Never the URL: it carries the key."""
    if isinstance(exc, TwelveDataError):
        return exc
    if isinstance(exc, urllib.error.HTTPError):
        return TwelveDataError(f"{what}: HTTP {exc.code}", status=exc.code)
    transport = type(exc).__name__
    if isinstance(exc, urllib.error.URLError) and isinstance(exc.reason, TimeoutError):
        transport = "TimeoutError"
    return TwelveDataError(f"{what}: {transport}", transport=transport)


def _pair(symbol: str) -> str:
    """Normalize 'EURUSD' / 'BTC-USD' / 'XAUUSD' → Twelve Data's 'EUR/USD' form."""
    s = (symbol or "").upper().strip().replace("=X", "")
    if "/" in s:
        return s
    s = s.replace("-", "")
    for q in _QUOTE_SUFFIXES:
        if s.endswith(q) and len(s) > len(q):
            return f"{s[:-len(q)]}/{q}"
    if len(s) == 6:
        return f"{s[:3]}/{s[3:]}"
    return s


def _get(path: str, **params: object) -> dict:
    """One authenticated GET. Raises RuntimeError on a Twelve Data error envelope or transport
    failure (the breaker/Doctor consume it)."""
    key = get_settings().twelvedata_api_key
    if not key:
        raise TwelveDataDisabled("twelvedata not configured")
    params["apikey"] = key
    url = f"{_BASE}/{path}?{urllib.parse.urlencode(params)}"
    req = urllib.request.Request(url, headers={"User-Agent": _UA})
    with urllib.request.urlopen(req, timeout=_TIMEOUT) as resp:   # noqa: S310 — fixed https base
        data = json.loads(resp.read().decode())
    if isinstance(data, dict) and str(data.get("status")) == "error":
        code = data.get("code")
        try:
            status = int(code)
        except (TypeError, ValueError):
            status = None
        raise TwelveDataError(f"twelvedata error {code}: {data.get('message')}", status=status)
    return data


def _rows(values: list[dict] | None) -> list[dict]:
    """Twelve Data `values` → the terminal's ascending OHLCV row dicts (volume 0 when absent,
    e.g. spot FX)."""
    out: list[dict] = []
    for v in values or []:
        try:
            out.append({
                "date": v["datetime"],
                "open": float(v["open"]), "high": float(v["high"]),
                "low": float(v["low"]), "close": float(v["close"]),
                "volume": float(v.get("volume") or 0.0),
            })
        except (KeyError, TypeError, ValueError):
            continue
    out.sort(key=lambda r: r["date"])   # TD returns newest-first; normalize oldest→newest
    return out


def history(symbol: str, *, asset: str | None = None, interval: str = "1d",
            start_date: str | None = None, outputsize: int = _MAX_OUTPUT,
            strict: bool = False) -> list[dict]:
    """OHLCV for a forex / crypto / commodity `symbol` via Twelve Data. `asset` is advisory —
    routing is by pair formatting. Returns [] when unconfigured OR on any API error (so it is a
    clean fallback), logging the error for the operator.

    `strict=True` (the FX/crypto fallback in `dataservices/market.py`) RAISES instead, so the caller
    can say why this leg failed: `TwelveDataDisabled` without a key (no request made), otherwise a
    `TwelveDataError` carrying `status` or `transport` (`malformed` for a 200 with no usable
    `values` list, or one whose rows all fail to parse). `[]` then means Twelve Data answered with
    an empty `values` list. The default is unchanged for every other caller."""
    if not enabled():
        if strict:
            raise TwelveDataDisabled("twelvedata not configured")
        return []
    params: dict[str, object] = {
        "symbol": _pair(symbol),
        "interval": _INTERVALS.get(interval, interval),
        "outputsize": min(int(outputsize or _MAX_OUTPUT), _MAX_OUTPUT),
        "order": "ASC",
    }
    if start_date:
        params["start_date"] = start_date
    try:
        data = _get("time_series", **params)
    except Exception as exc:  # noqa: BLE001 — degrade to fallback-empty; Doctor probes explicitly
        if strict:
            raise _as_error(exc) from None
        _log.warning("twelvedata history failed for %s: %s", symbol, exc)
        return []
    values = data.get("values") if isinstance(data, dict) else None
    rows = _rows(values)
    if strict and (not isinstance(values, list) or (values and not rows)):
        raise TwelveDataError("time_series: malformed", transport="malformed")
    return rows


def series(symbol: str, *, interval: str = "1d", outputsize: int = _MAX_OUTPUT,
           start_date: str | None = None, exchange: str | None = None,
           end_date: str | None = None, timezone: str | None = None) -> tuple[list[dict], dict]:
    """`(rows, meta)` for ONE `time_series` request — strict, for the validated history ingest
    (`services/bar_history_ingest.py`). `meta` is Twelve Data's own description of what it served
    (`symbol`, `interval`, currencies, `exchange`, `type`), returned untouched so the caller can
    VERIFY instrument identity instead of assuming it. Raises like `history(strict=True)`:
    `TwelveDataDisabled` without a key (no request made), `TwelveDataError` on any failure or a
    malformed answer. Rows ascending; never paged — the caller owns the request budget.

    `exchange` names the venue to serve from (crypto: without it Twelve Data serves Binance, box
    2026-10-20); omitted, the request carries no venue.

    `end_date` and `timezone` are for a bounded page (`services/crypto_intraday_ingest.py`). With
    both bounds the request carries no `outputsize`: the article says "the outputsize parameter is
    omitted in this case; including it would restrict the output". A call without `end_date` and
    `timezone` sends the same request as before."""
    if not enabled():
        raise TwelveDataDisabled("twelvedata not configured")
    params: dict[str, object] = {
        "symbol": _pair(symbol),
        "interval": _INTERVALS.get(interval, interval),
        "outputsize": min(int(outputsize or _MAX_OUTPUT), _MAX_OUTPUT),
        "order": "ASC",
    }
    if start_date:
        params["start_date"] = start_date
    if start_date and end_date:
        del params["outputsize"]
    if end_date:
        params["end_date"] = end_date
    if exchange:
        params["exchange"] = exchange
    if timezone:
        params["timezone"] = timezone
    try:
        data = _get("time_series", **params)
    except Exception as exc:  # noqa: BLE001 — classified into the typed error below
        raise _as_error(exc) from None
    values = data.get("values") if isinstance(data, dict) else None
    rows = _rows(values)
    # EVERY row must parse: `_rows` skips a bad one, and a silently shorter series is a repair.
    if not isinstance(values, list) or len(rows) != len(values):
        raise TwelveDataError("time_series: malformed", transport="malformed")
    meta = data.get("meta") if isinstance(data.get("meta"), dict) else {}
    return rows, dict(meta)


def _strict_get(what: str, path: str, **params: object) -> Any:
    """One metadata read. Raises like `series`: `TwelveDataDisabled` without a key (no request made),
    `TwelveDataError` on any failure. The caller owns the request budget. Never paged or retried."""
    if not enabled():
        raise TwelveDataDisabled("twelvedata not configured")
    try:
        return _get(path, **params)
    except Exception as exc:  # noqa: BLE001 — classified into the typed error below
        raise _as_error(exc, what) from None


def earliest_timestamp(symbol: str, *, interval: str, exchange: str | None = None,
                       timezone: str | None = None) -> dict:
    """The `/earliest_timestamp` answer for one pair and interval: `datetime` and `unix_time`. One
    request ("1 per request"). The documented answer names no venue, so it does not prove `exchange`
    was applied. `TwelveDataError(transport="malformed")` when either field is absent."""
    params: dict[str, object] = {"symbol": _pair(symbol), "interval": _INTERVALS.get(interval, interval)}
    if exchange:
        params["exchange"] = exchange
    if timezone:
        params["timezone"] = timezone
    data = _strict_get("earliest_timestamp", "earliest_timestamp", **params)
    if not isinstance(data, dict) or "datetime" not in data or "unix_time" not in data:
        raise TwelveDataError("earliest_timestamp: malformed", transport="malformed")
    return {"datetime": data["datetime"], "unix_time": data["unix_time"]}


def crypto_listing(symbol: str) -> list[dict]:
    """The `/cryptocurrencies` entries for one pair: `symbol`, `available_exchanges`,
    `currency_base`, `currency_quote`. One request ("1 per request"). No venue filter: the caller
    reports every listed venue. `TwelveDataError(transport="malformed")` when `data` is not a list."""
    data = _strict_get("cryptocurrencies", "cryptocurrencies", symbol=_pair(symbol))
    rows = data.get("data") if isinstance(data, dict) else None
    if not isinstance(rows, list):
        raise TwelveDataError("cryptocurrencies: malformed", transport="malformed")
    return [r for r in rows if isinstance(r, dict)]


def api_usage() -> dict:
    """The `/api_usage` answer: `current_usage`, `plan_limit`, `plan_category` and, only when the plan
    has a daily limit, `daily_usage` and `plan_daily_limit`. One request ("1 per request").
    `TwelveDataError(transport="malformed")` when the answer is not an object."""
    data = _strict_get("api_usage", "api_usage")
    if not isinstance(data, dict):
        raise TwelveDataError("api_usage: malformed", transport="malformed")
    return data


#: What a US equity / ETF daily answer must say about itself (box read 2026-10-22, AAPL: currency
#: "USD", exchange "NASDAQ", mic "XNGS", exchange_timezone "America/New_York", type "Common Stock").
US_EQUITY_TYPES = frozenset({"Common Stock", "ETF"})
US_EQUITY_TIMEZONE = "America/New_York"


def equity_identity_reasons(symbol: str, meta: dict, *, interval: str = "1day") -> list[str]:
    """Why Twelve Data's `meta` does not prove it served the US equity/ETF `symbol` as daily bars;
    [] when it does. Pure. The ticker exactly, the `1day` interval, USD, the New York exchange
    clock (a daily bar's date is that exchange's session date) and a stock or ETF type — anything
    else (another listing, a depositary receipt, an index) is not the instrument asked for."""
    meta = meta if isinstance(meta, dict) else {}
    want = (symbol or "").upper().strip()
    reasons: list[str] = []
    if meta.get("symbol") != want:
        reasons.append(f"identity: served {meta.get('symbol')!r}, asked for {want!r}")
    if meta.get("interval") != interval:
        reasons.append(f"interval: served {meta.get('interval')!r}, asked for {interval!r}")
    if meta.get("currency") != "USD":
        reasons.append(f"identity: currency {meta.get('currency')!r}, expected 'USD'")
    if meta.get("exchange_timezone") != US_EQUITY_TIMEZONE:
        reasons.append(f"identity: exchange timezone {meta.get('exchange_timezone')!r}, "
                       f"expected {US_EQUITY_TIMEZONE!r}")
    if meta.get("type") not in US_EQUITY_TYPES:
        reasons.append(f"identity: type {meta.get('type')!r}, expected one of {sorted(US_EQUITY_TYPES)}")
    return reasons


#: Equity reads share this key's 55 credits/min (Grow, `/api_usage` read on the box 2026-11-26) with
#: the few FX and crypto reads that stay on Twelve Data (the nine OANDA pairs and the crypto intraday
#: moved off it, MAR-219, MAR-227). They may spend at most this many per rolling minute in this process.
#: Over it, the read is refused before any request. A cap of 20 refused 57 equity reads in one day (MAR-292).
EQUITY_CREDITS_PER_MINUTE = 45
_EQUITY_SPENT: list[float] = []
_EQUITY_LOCK = threading.Lock()


def _take_equity_credit(now: float | None = None) -> bool:
    """Spend one equity credit if the rolling minute has one left. In-process, never sleeps."""
    t = time.monotonic() if now is None else now
    with _EQUITY_LOCK:
        _EQUITY_SPENT[:] = [s for s in _EQUITY_SPENT if t - s < 60.0]
        if len(_EQUITY_SPENT) >= EQUITY_CREDITS_PER_MINUTE:
            return False
        _EQUITY_SPENT.append(t)
        return True


def equity_daily(symbol: str, *, start_date: str) -> tuple[list[dict], dict]:
    """`(rows, meta)` for ONE split-adjusted daily request for a US equity or ETF (`_equity_series`)."""
    return _equity_series(symbol, "1day", start_date)


def equity_intraday(symbol: str, *, interval: str, start_date: str) -> tuple[list[dict], dict]:
    """`(rows, meta)` for ONE split-adjusted `1h` or `4h` request for a US equity or ETF (`_equity_series`).
    Box read 2026-10-31 (AAPL, Grow): regular-session bars, New York local starts aligned to 09:30."""
    return _equity_series(symbol, _INTERVALS.get(interval, interval), start_date)


def _equity_series(symbol: str, interval: str, start_date: str) -> tuple[list[dict], dict]:
    """`(rows, meta)` for ONE split-adjusted `time_series` request for a US equity or ETF —
    strict, like `series`. The ticker is sent as given (never `_pair`-split: a six-letter ticker is
    not a currency pair); `adjust=splits` is explicit (the documented default). Newest first from Twelve Data, so a span longer than one request's 5000 bars keeps the
    RECENT end; rows come back ascending. The caller verifies `meta` (`equity_identity_reasons`)
    and owns the request budget: one credit per call, never paged, never retried here."""
    if not enabled():
        raise TwelveDataDisabled("twelvedata not configured")
    if not _take_equity_credit():
        raise TwelveDataError("time_series: equity budget spent", transport="local_budget")
    params: dict[str, object] = {
        "symbol": (symbol or "").upper().strip(), "interval": interval, "adjust": "splits",
        "start_date": start_date, "outputsize": _MAX_OUTPUT, "order": "DESC",
    }
    try:
        data = _get("time_series", **params)
    except Exception as exc:  # noqa: BLE001 — classified into the typed error below
        raise _as_error(exc) from None
    values = data.get("values") if isinstance(data, dict) else None
    rows = _rows(values)
    if not isinstance(values, list) or len(rows) != len(values):
        raise TwelveDataError("time_series: malformed", transport="malformed")
    # `_rows` writes 0.0 for an absent volume (spot FX has none); a stock's missing volume is
    # missing, never a zero standing in for it. Same date order: `_rows` sorts ascending.
    missing = {v.get("datetime") for v in values if v.get("volume") in (None, "")}
    rows = [{**r, "volume": None} if r["date"] in missing else r for r in rows]
    meta = data.get("meta") if isinstance(data.get("meta"), dict) else {}
    # A full answer means the span was longer than one request: the OLDEST bars were cut.
    return rows, {**meta, "_truncated": len(values) >= _MAX_OUTPUT}


def quote(symbol: str, *, asset: str | None = None) -> dict:
    """Latest quote for `symbol`. {} when unconfigured or on error."""
    if not enabled():
        return {}
    try:
        return _get("quote", symbol=_pair(symbol))
    except Exception as exc:  # noqa: BLE001 — degrade cleanly
        _log.warning("twelvedata quote failed for %s: %s", symbol, exc)
        return {}


def check() -> dict:
    """Explicit health probe for the Doctor view: hits a cheap known symbol and reports
    ok/reason (RAISES nothing — returns a structured result)."""
    if not enabled():
        return {"ok": False, "reason": "no TWELVEDATA_API_KEY"}
    try:
        _get("quote", symbol="EUR/USD")
        return {"ok": True}
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "reason": str(exc)[:160]}
