"""OANDA v20 candles for `services/oanda_candles.py` — the data service in front of the adapter
(`providers/oanda/candles.py`, MAR-176). There is no fallback to another bar source here or
anywhere: each bar names its provider.

`daily` and `daily_rows` are the daily history read of `market.fx_history` (MAR-219, stage 2).
`intraday` and `intraday_rows` are its intraday read (MAR-224).
`bid_ask` is the bid and ask candle read of the backtest spread table (MAR-238).
"""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from datetime import time as dtime
from typing import Any
from zoneinfo import ZoneInfo

from marketdata import daily_bars
from providers.oanda import candles as _candles

#: The provider label every bar from this read carries.
PROVIDER = "oanda-rest"

GRANULARITY = _candles.GRANULARITY
MAX_COUNT = _candles.MAX_COUNT
OandaStreamUnavailable = _candles.OandaStreamUnavailable
OandaStreamHTTPError = _candles.OandaStreamHTTPError
OandaCandlesUnreadable = _candles.OandaCandlesUnreadable


def fetch(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
    """Midpoint candles of one pair (`providers.oanda.candles.fetch`)."""
    return _candles.fetch(*args, **kwargs)


def fetch_bid_ask(*args: Any, **kwargs: Any) -> list[dict[str, Any]]:
    """Bid and ask candles of one pair (`providers.oanda.candles.fetch_bid_ask`)."""
    return _candles.fetch_bid_ask(*args, **kwargs)


# --- the daily history read (MAR-219, stage 2) -------------------------------- #
#: The start of a daily candle: the FX roll of `marketdata/daily_bars.py`, 17:00 New York.
DAILY_HOUR = daily_bars.FX_ROLL_HOUR
DAILY_ZONE = daily_bars.FX_ROLL_ZONE
#: The alignment of every candle under a day. It fixes the 4h grid: 00:00 UTC (box 2026-11-17).
INTRADAY_ALIGN_HOUR = 0
INTRADAY_ALIGN_ZONE = "UTC"
#: The page limit of one read. Box 2026-11-16: the deepest read (from 2002) took 15 requests.
MAX_PAGES = 20
#: Tries after an `OANDA HTTP 401` on one page, and the wait before each. Box 2026-11-16: 4 of 151
#: requests answered 401, each passed after 1 s, and one page needed three tries. The cause is
#: not measured (MAR-220).
RETRIES_401 = 3
RETRY_WAIT_S = 1.0
_OHLC = ("open", "high", "low", "close")

_sleep = time.sleep
_clock = time.monotonic


class OandaDailyIncomplete(Exception):
    """The read reached `MAX_PAGES` with a full last page: the newest candles were not read."""


class OandaDailyDeadline(Exception):
    """The caller's deadline passed before the read was complete. No more request is sent."""


def _check(deadline: float | None) -> None:
    if deadline is not None and _clock() >= deadline:
        raise OandaDailyDeadline("the deadline of the read passed")


def day_start_s(day: date) -> int:
    """The unix second at which the daily candle of FX trading date `day` starts: 17:00 New York
    on the calendar day before. Pure."""
    start = datetime.combine(day - timedelta(days=1), dtime(DAILY_HOUR), tzinfo=ZoneInfo(DAILY_ZONE))
    return int(start.timestamp())


def _page(symbol: str, from_s: int, deadline: float | None, interval: str = "1d",
          read: Callable[..., list[dict[str, Any]]] | None = None) -> list[dict[str, Any]]:
    """One page of candles. An HTTP 401 is tried again at most `RETRIES_401` times. No request
    starts after `deadline`. The daily candle uses the 17:00 New York alignment. A 4h candle uses
    the 00:00 UTC grid: on the box 2026-11-17 the Twelve Data 4h bars of EURUSD matched the OANDA
    00:00 UTC grid by their prices and not the 17:00 New York grid. Shorter candles do not depend
    on the alignment."""
    hour, zone = (DAILY_HOUR, DAILY_ZONE) if interval == "1d" else (INTRADAY_ALIGN_HOUR, INTRADAY_ALIGN_ZONE)
    for attempt in range(RETRIES_401 + 1):
        _check(deadline)
        try:
            return (read or fetch)(symbol, interval, from_s, MAX_COUNT, daily_alignment=hour,
                                   alignment_timezone=zone)
        except OandaStreamHTTPError as exc:
            if exc.status != 401 or attempt == RETRIES_401:
                raise
            _sleep(RETRY_WAIT_S)
    raise AssertionError("unreachable")  # pragma: no cover


def daily(symbol: str, first: date, *, deadline: float | None = None) -> list[dict[str, Any]]:
    """Every daily midpoint candle of `symbol` from the FX trading date `first` on, oldest first,
    in pages of `MAX_COUNT`. The forming candle is kept. Nothing is filled or repaired.

    Raises what `fetch` raises for a failed page (after the 401 tries): no part of a read is
    served. Raises `OandaDailyIncomplete` at the page limit. `deadline` is a `time.monotonic`
    value: after it no request and no retry starts, and the read raises `OandaDailyDeadline`. A
    caller that stops waiting (`fetch.with_timeout`) thus leaves no paging thread behind."""
    return _paged(symbol, "1d", day_start_s(first), deadline, MAX_PAGES)


#: The intraday intervals of the history read (MAR-224): the adapter's granularities under a day.
INTRADAY = ("1m", "5m", "15m", "30m", "1h", "4h")
#: The page limit of one intraday read: 30000 candles. A longer window is refused, not cut. The
#: Killzone backtest asks 365 days of 15m bars, about 25000 candles.
INTRADAY_MAX_PAGES = 60
_INTERVAL_S = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "4h": 14400}


def interval_seconds(interval: str) -> int:
    """The length of one candle of an `INTRADAY` interval, in seconds."""
    return _INTERVAL_S[interval]


def intraday(symbol: str, interval: str, from_s: int, *, deadline: float | None = None) -> list[dict[str, Any]]:
    """Every midpoint candle of `symbol` at an `INTRADAY` interval from the unix second `from_s` on,
    oldest first. The forming candle is kept. The failure rules are those of `daily`. A window of
    more than `INTRADAY_MAX_PAGES` pages raises `OandaDailyIncomplete`."""
    if interval not in INTRADAY:
        raise ValueError("unknown intraday interval")
    return _paged(symbol, interval, int(from_s), deadline, INTRADAY_MAX_PAGES)


def bid_ask(symbol: str, interval: str, from_s: int, *, deadline: float | None = None) -> list[dict[str, Any]]:
    """Every bid and ask candle (`price=BA`) of `symbol` at an `INTRADAY` interval from the unix
    second `from_s` on, oldest first, as `providers.oanda.candles.parse_bid_ask` reads them. The
    failure rules and the page limit are those of `intraday` (MAR-238)."""
    if interval not in INTRADAY:
        raise ValueError("unknown intraday interval")
    return _paged(symbol, interval, int(from_s), deadline, INTRADAY_MAX_PAGES, read=fetch_bid_ask)


def _paged(symbol: str, interval: str, from_s: int, deadline: float | None,
           max_pages: int, read: Callable[..., list[dict[str, Any]]] | None = None) -> list[dict[str, Any]]:
    candles: list[dict[str, Any]] = []
    last: float | None = None
    for _ in range(max_pages):
        page = _page(symbol, from_s, deadline, interval, read)
        fresh = [c for c in page if isinstance(c.get("time"), (int, float))
                 and (last is None or c["time"] > last)]
        # A candle without a time stays in the answer: `daily_rows` refuses the read for it.
        candles.extend(c for c in page if c in fresh or not isinstance(c.get("time"), (int, float)))
        if len(page) < MAX_COUNT or not fresh:
            return candles
        last = fresh[-1]["time"]
        from_s = int(last) + 1
    raise OandaDailyIncomplete("the page limit was reached")


def daily_rows(candles: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], str | None]:
    """`(rows, refusal)`: the candles as daily rows dated by FX trading date, or why they are not
    served. Pure.

    The date is `daily_bars.fx_trading_date` of the candle's start. Only the newest candle may be
    not complete: with `complete` False it is the forming bar and is kept. A candle without a time
    or a price, a candle before the newest that is not complete, or a newest candle without a
    boolean `complete` refuses the whole read. `volume` is 0.0, as on
    the Twelve Data rows before: the vendor's number is a count of price ticks, not traded volume,
    and it is not served."""
    return _rows(candles, lambda when: daily_bars.fx_trading_date(when).isoformat())


def intraday_rows(candles: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], str | None]:
    """`(rows, refusal)` for intraday candles, by the rules of `daily_rows`. Pure.

    The date is the START of the candle in UTC, as `YYYY-MM-DD HH:MM:SS`. The vendor says that a
    candle's `time` is its start and that times are in UTC (`providers/oanda/candles.py`)."""
    return _rows(candles, lambda when: (when - timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S"))


def _rows(candles: list[dict[str, Any]],
          label: Callable[[datetime], str]) -> tuple[list[dict[str, Any]], str | None]:
    rows: list[dict[str, Any]] = []
    for i, c in enumerate(candles):
        start = c.get("time")
        if not isinstance(start, (int, float)) or any(c.get(k) is None for k in _OHLC):
            return [], f"candle {i + 1} of {len(candles)} has no time or no price"
        try:
            when = datetime.fromtimestamp(start + 1, tz=UTC)
            prices = {k: float(c[k]) for k in _OHLC}
        except (OverflowError, OSError, ValueError, TypeError):
            return [], f"candle {i + 1} of {len(candles)} has no readable time or price"
        day = label(when)
        newest = i == len(candles) - 1
        if c.get("complete") is not True and not newest:
            return [], f"the candle of {day} is not complete and is not the newest"
        if newest and c.get("complete") is None:
            return [], f"the newest candle of {day} does not say whether it is complete"
        rows.append({"date": day, **prices, "volume": 0.0})
    return rows, None
