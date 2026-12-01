"""Coinbase Exchange provider — free, keyless crypto order-flow trades (Phase 2).

The crypto counterpart to `providers/databento/client.py`: pulls the recent public trade tape
(price · size · aggressor side) for a spot crypto product (BTC-USD, ETH-USD…) from the
Coinbase Exchange REST API, normalized to the SAME `{ts, price, size, side}` shape the
pure `orderflow/` compute consumes. Keyless and free.

Crypto trades 24/7, so this reads the **most-recent window** rather than a historical
calendar session: Coinbase's public `/products/{id}/trades` pages backward from the
latest print and does not support a time-range query. That recent tape is the right
unit for a continuous market's CVD/delta read.

⚠️ SIDE INVERSION (pinned + tested — getting it wrong flips CVD sign):
Coinbase's trade `side` is the **maker** order side, the *inverse* of the aggressor.
  · side="sell" → the maker was selling → the taker BOUGHT (buy-initiated, lifts the
    ask) → our "A" (+).
  · side="buy"  → the maker was buying  → the taker SOLD (sell-initiated, hits the
    bid) → our "B" (−).

Read-only data only — no order/execution surface. Degrades cleanly (raises → callers
degrade). stdlib `urllib` only — no new dependency (mirrors the freqtrade provider).
"""

from __future__ import annotations

import json
import math
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import UTC, date, datetime, timedelta

_BASE = "https://api.exchange.coinbase.com"
_UA = "market-terminal/1.0"
_PER_PAGE = 1000  # Coinbase max page size for the trades endpoint
_TIMEOUT = 15
# Coinbase public REST is rate-limited (~10 req/s). Each page is one request, so a large
# pull = many requests = HTTP 429. Cap the tape depth and pace pages so a recent-window
# CVD read never trips the limiter (a few thousand recent prints is plenty for delta/CVD).
_MAX_TRADES = 8_000
_PAGE_PAUSE_S = 0.15

# Coinbase maker-side → our aggressor side. INVERTED on purpose (see module docstring).
_SIDE_MAP = {"sell": "A", "buy": "B"}


#: The Coinbase tape is keyless and free — a pull costs nothing, so it is never worth metering.
#: ⚠️ `enabled()` here is a settings FLAG, not a key check, so "enabled" must never be read as
#: "this costs money": that conflation is what charged callers for free reads (2026-08-13).
PROVIDER_NAME = "coinbase"
PER_PULL_BILLED = False


def enabled() -> bool:
    """Crypto order flow is keyless and free, and always on. MAR-190 group 2 removed the switch
    `crypto_orderflow`. Its box value was `on`."""
    return True


def _product(symbol: str) -> str:
    """Terminal crypto symbol → Coinbase product id. The registry uses `BASE-USD`, which
    is already Coinbase's native format; normalize separators/case defensively."""
    s = (symbol or "").strip().upper().replace("/", "-").replace("_", "-").replace("=F", "")
    if "-" not in s and s.endswith("USD") and len(s) > 3:
        s = f"{s[:-3]}-USD"
    return s


def _epoch(iso: str | None) -> float:
    """Coinbase ISO8601 (…Z, microseconds) → epoch seconds. 0.0 on a malformed value."""
    if not iso:
        return 0.0
    try:
        return datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return 0.0


#: The vendor's public limit (rate-limits page, read 2026-11-16): "Public endpoints are throttled by
#: IP", "Requests per second per IP: 10", "When a REST API rate limit is exceeded, a status of
#: `429 Too Many Requests` is returned." Every request of this process waits for this interval after
#: the one before it, so the process sends at most about 6.7 requests a second.
_MIN_INTERVAL_S = 0.15
_pace_lock = threading.Lock()
_last_request = [0.0]


def _pace() -> None:
    """Wait until `_MIN_INTERVAL_S` has passed since this process's previous Coinbase request."""
    with _pace_lock:
        # Never more than one interval, also when the stored time is ahead of the clock.
        wait = min(_MIN_INTERVAL_S, _last_request[0] + _MIN_INTERVAL_S - time.monotonic())
        if wait > 0:
            time.sleep(wait)
        _last_request[0] = time.monotonic()


def _get(path: str, params: dict) -> tuple[list, dict]:
    """GET a Coinbase Exchange endpoint → (json_body, lowercased_headers). Raises on
    network/HTTP error for the caller to degrade."""
    query = f"?{urllib.parse.urlencode(params)}" if params else ""
    url = f"{_BASE}{path}{query}"
    req = urllib.request.Request(  # noqa: S310 — fixed https host, no user-controlled scheme
        url, headers={"User-Agent": _UA, "Accept": "application/json"})
    _pace()
    with urllib.request.urlopen(req, timeout=_TIMEOUT) as resp:  # noqa: S310
        body = json.loads(resp.read().decode("utf-8"))
        headers = {k.lower(): v for k, v in resp.headers.items()}
    return body, headers


def _norm(r: dict) -> dict:
    """One Coinbase trade → the `orderflow/` trade shape `{ts, price, size, side}`."""
    return {
        "ts": _epoch(r.get("time")),
        "price": float(r.get("price")),
        "size": float(r.get("size") or 0.0),
        "side": _SIDE_MAP.get(str(r.get("side") or "").lower(), "N"),
    }


def trades(
    symbol: str,
    asset: str | None = None,
    *,
    day: str | None = None,
    start: str | None = None,
    end: str | None = None,
    limit: int = 10_000,
) -> list[dict]:
    """Recent public trade tape for a spot crypto product, normalized to
    `{ts (epoch s), price, size, side ('A'|'B'|'N')}` ascending (oldest→newest) for
    `orderflow/`. Pages backward from the latest print until `limit` trades are collected
    or the tape ends.

    `day`/`start`/`end` are accepted for signature-compatibility with
    `databento.trades` but are **ignored** — Coinbase public trades don't support a
    historical time-range query, so this is always a recent-window read. Raises on a
    network/HTTP error (callers degrade)."""
    if not enabled():
        raise RuntimeError("crypto order flow disabled — enable it in Settings → Order flow")

    product = _product(symbol)
    # Hard-cap the tape depth: Coinbase pages 1000/request, so an uncapped limit means
    # dozens–hundreds of rapid requests → HTTP 429. _MAX_TRADES keeps it a few pages.
    limit = max(1, min(int(limit or _MAX_TRADES), _MAX_TRADES))
    max_pages = (limit + _PER_PAGE - 1) // _PER_PAGE

    out: list[dict] = []
    after: str | None = None
    for page in range(max_pages):
        if page and _PAGE_PAUSE_S:
            time.sleep(_PAGE_PAUSE_S)  # stay under the ~10 req/s public limit
        params: dict = {"limit": _PER_PAGE}
        if after:
            params["after"] = after
        rows, headers = _get(f"/products/{product}/trades", params)
        if not rows:
            break
        for r in rows:
            out.append(_norm(r))
            if len(out) >= limit:
                break
        if len(out) >= limit:
            break
        after = headers.get("cb-after")  # cursor to the next (older) page
        if not after:
            break

    out.reverse()  # Coinbase returns newest-first; orderflow/ wants chronological order
    return out


# --------------------------------------------------------------------------------------------- #
# Daily candles (MAR-215, owner decision 2026-11-16): the one daily route of every crypto USD pair
# --------------------------------------------------------------------------------------------- #

#: The documented contract ("Get product candles", read 2026-11-16):
#: "The `granularity` field must be one of the following "second" values: `{60, 300, 900, 3600,
#: 21600, 86400}`, or your request is rejected." "The maximum number of data points for a single
#: request is `300` candles." "If your selection of start/end time and granularity results in more
#: than `300` data points, your request is rejected." "To retrieve fine granularity data over a
#: larger time range, you must make multiple requests with new start/end ranges." Response items:
#: "`time` bucket start time", "`low`", "`high`", "`open`", "`close`", "`volume`". The row sort
#: order is not documented: the rows are sorted here.
EXCHANGE = "Coinbase Exchange"
DAY_SECONDS = 86_400
PAGE_DAYS = 300
#: The deepest daily read: Twelve Data's per-request cap, the depth the route served before.
MAX_DAYS = 5_000
#: The depth of a read that names no start day: the deepest read, as Twelve Data served one.
DEFAULT_DAYS = MAX_DAYS


class CoinbaseError(RuntimeError):
    """A Coinbase Exchange request failed. `status` is the HTTP status when the vendor answered,
    `transport` the exception class name (or `malformed`) when it did not answer usable data.
    Callers classify on these attributes, never on the message."""

    def __init__(self, message: str, *, status: int | None = None,
                 transport: str | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.transport = transport


def _strict_get(what: str, path: str, params: dict) -> object:
    """One request. Any failure is a `CoinbaseError`, never with the URL in the message."""
    try:
        return _get(path, params)[0]
    except urllib.error.HTTPError as exc:
        raise CoinbaseError(f"{what}: HTTP {exc.code}", status=exc.code) from None
    except Exception as exc:  # noqa: BLE001 — classified into the typed error
        transport = type(exc).__name__
        if isinstance(exc, urllib.error.URLError) and isinstance(exc.reason, TimeoutError):
            transport = "TimeoutError"
        if isinstance(exc, ValueError):          # the body was not JSON
            transport = "malformed"
        raise CoinbaseError(f"{what}: {transport}", transport=transport) from None


def product(symbol: str) -> dict:
    """`GET /products/{product_id}` ("Get information on a single product"): the vendor's own
    `id`, `base_currency`, `quote_currency` and `status`. The caller proves the instrument with
    them. A product the venue does not list answers an HTTP error (measured status: not yet)."""
    pid = _product(symbol)
    body = _strict_get("product", f"/products/{pid}", {})
    if not isinstance(body, dict) or not body.get("id"):
        raise CoinbaseError("product: malformed", transport="malformed")
    return body


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _candle(raw: object, first: date, last: date) -> dict:
    """One `[time, low, high, open, close, volume]` row → the terminal's daily row. Raises
    `CoinbaseError(malformed)` for a row that is not six numbers, a bucket that does not start at
    00:00 UTC (its day is then not one UTC date), a non-finite volume, or a day outside the page."""
    if not isinstance(raw, (list, tuple)) or len(raw) < 6 or isinstance(raw[0], bool):
        raise CoinbaseError("candles: malformed row", transport="malformed")
    try:
        ts = int(raw[0])
        low, high, open_, close, volume = (float(v) for v in raw[1:6])
    except (TypeError, ValueError, OverflowError):
        raise CoinbaseError("candles: malformed row", transport="malformed") from None
    if ts != raw[0] or ts % DAY_SECONDS:
        raise CoinbaseError("candles: a daily bucket does not start at 00:00 UTC", transport="malformed")
    if not math.isfinite(volume):
        raise CoinbaseError("candles: non-finite volume", transport="malformed")
    day = datetime.fromtimestamp(ts, UTC).date()
    if not first <= day <= last:
        raise CoinbaseError("candles: a row outside the asked range", transport="malformed")
    return {"date": day.isoformat(), "open": open_, "high": high, "low": low, "close": close,
            "volume": volume}


def daily_candles(symbol: str, *, start: date | None, now: datetime,
                  deadline: float | None = None) -> list[dict]:
    """Daily OHLCV of one product from `start` through the bucket that holds `now`, ascending.

    Pages forward in ranges of `PAGE_DAYS` days, one request each, inside the documented
    300-candle limit. `start=None` reads `DEFAULT_DAYS`. A start deeper than `MAX_DAYS` reads
    `MAX_DAYS`. A row is never dropped, repaired or merged: one bad row, or a row outside its
    page, refuses the whole read (`CoinbaseError`). A page with no rows adds none (for example
    before the product's listing). A non-finite price is returned as parsed: the caller refuses
    it. `deadline` (a `time.monotonic()` value) stops the paging: a read past it raises
    `CoinbaseError(TimeoutError)` before its next request, so an abandoned read stops.

    Measured 2026-11-16 (MAR-215, one read from the developer's computer): `end` is inclusive
    (start D 00:00, end D+2 00:00 answered D, D+1 and D+2), and the rows came newest first. A full
    read took 7 to 13 s for one coin. Not verified: the completion of a bucket (the caller treats
    the newest as forming)."""
    now = now.astimezone(UTC)
    today = now.date()
    deepest = today - timedelta(days=MAX_DAYS - 1)
    first = max(start, deepest) if start else today - timedelta(days=DEFAULT_DAYS - 1)
    if first > today:
        return []
    pid = _product(symbol)
    out: list[dict] = []
    page_first = first
    while page_first <= today:
        if deadline is not None and time.monotonic() > deadline:
            raise CoinbaseError("candles: the read's deadline passed", transport="TimeoutError")
        page_last = min(page_first + timedelta(days=PAGE_DAYS - 1), today)
        begin = datetime(page_first.year, page_first.month, page_first.day, tzinfo=UTC)
        # The last second of the page's last day. `end` is not documented as inclusive (measured
        # inclusive on 2026-11-16), so this end keeps the last day either way.
        end = now if page_last == today else datetime(page_last.year, page_last.month,
                                                      page_last.day, 23, 59, 59, tzinfo=UTC)
        body = _strict_get("candles", f"/products/{pid}/candles",
                           {"granularity": DAY_SECONDS, "start": _iso(begin), "end": _iso(end)})
        if not isinstance(body, list):
            raise CoinbaseError("candles: malformed", transport="malformed")
        out.extend(_candle(raw, page_first, page_last) for raw in body)
        page_first = page_last + timedelta(days=1)
    out.sort(key=lambda r: r["date"])
    return out


#: The documented intraday granularities, in seconds (the contract quoted above).
INTRADAY_GRANULARITIES = frozenset({60, 300, 900, 3600, 21600})
PAGE_CANDLES = 300


def _intraday_candle(raw: object, granularity: int, first_s: int, last_s: int) -> dict:
    """One `[time, low, high, open, close, volume]` row → `{ts, open, high, low, close, volume}`.
    Raises `CoinbaseError(malformed)` for a row that is not six numbers, a bucket off the
    granularity grid, a non-finite volume, or a bucket outside the page."""
    if not isinstance(raw, (list, tuple)) or len(raw) < 6 or isinstance(raw[0], bool):
        raise CoinbaseError("candles: malformed row", transport="malformed")
    try:
        ts = int(raw[0])
        low, high, open_, close, volume = (float(v) for v in raw[1:6])
    except (TypeError, ValueError, OverflowError):
        raise CoinbaseError("candles: malformed row", transport="malformed") from None
    if ts != raw[0] or ts % granularity:
        raise CoinbaseError("candles: a bucket is off the granularity grid", transport="malformed")
    if not math.isfinite(volume):
        raise CoinbaseError("candles: non-finite volume", transport="malformed")
    if all(math.isfinite(v) for v in (low, high, open_, close)) and not (
            0 < low <= min(open_, close) and max(open_, close) <= high):
        raise CoinbaseError("candles: a row's open or close is outside its low-high range", transport="malformed")
    if not first_s <= ts <= last_s:
        raise CoinbaseError("candles: a row outside the asked range", transport="malformed")
    return {"ts": ts, "open": open_, "high": high, "low": low, "close": close, "volume": volume}


def intraday_candles(symbol: str, granularity: int, *, start_s: int, now_s: int,
                     deadline: float | None = None) -> list[dict]:
    """Intraday OHLCV of one product, buckets from `start_s` through the bucket that holds `now_s`,
    ascending by `ts` (the bucket start, Unix seconds UTC). Pages forward `PAGE_CANDLES` buckets a
    request (the documented limit). `end` is inclusive (measured for daily, 2026-11-16), so each page
    ends one bucket before the next page starts. A bucket with no trade is absent: Coinbase sends no
    row for it (not verified: the docs do not say). Rules as `daily_candles`: one bad row refuses the
    read, and `deadline` stops the paging."""
    if granularity not in INTRADAY_GRANULARITIES:
        raise ValueError(f"granularity is one of {sorted(INTRADAY_GRANULARITIES)}")
    first = start_s - start_s % granularity
    last = now_s - now_s % granularity
    pid = _product(symbol)
    out: list[dict] = []
    page_first = first
    while page_first <= last:
        if deadline is not None and time.monotonic() > deadline:
            raise CoinbaseError("candles: the read's deadline passed", transport="TimeoutError")
        page_last = min(page_first + (PAGE_CANDLES - 1) * granularity, last)
        body = _strict_get("candles", f"/products/{pid}/candles",
                           {"granularity": granularity,
                            "start": _iso(datetime.fromtimestamp(page_first, UTC)),
                            "end": _iso(datetime.fromtimestamp(page_last, UTC))})
        if not isinstance(body, list):
            raise CoinbaseError("candles: malformed", transport="malformed")
        out.extend(_intraday_candle(raw, granularity, page_first, page_last) for raw in body)
        page_first = page_last + granularity
    out.sort(key=lambda r: r["ts"])
    if any(a["ts"] == b["ts"] for a, b in zip(out, out[1:], strict=False)):
        raise CoinbaseError("candles: a bucket was answered twice", transport="malformed")
    return out
