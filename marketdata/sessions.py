"""One session model for every market, and the UTC trade date (MAR-302 design section 6.2, D1 and D2).

* `trade_date(ts_s)` is the UTC calendar date of an event, for every market (D1). A UTC day crosses the
  CME daily break. That is the owner's rule, not a defect.
* The hours of each market are data in `market_session.json`: the zone, the week open and close, the
  daily break and its weekdays, and the day hours of a cash session. No market has its own day code (D2).
* Weekly hours only. There is no holiday calendar, the same as `services/session_clock.py`.

No reader moves to this module in MAR-302 phase 3 (design 9a C4 and C5). The old CME-day readers in
`marketdata/candles.py` stay, labelled, until the section 8 backtest. A test compares `is_open` with
`session_clock.market_status`, so the two hour sources cannot drift apart.

Layering: `marketdata/` imports the standard library only (`tests/test_marketdata_layering.py`).
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from functools import cache
from pathlib import Path
from zoneinfo import ZoneInfo

_DATA = Path(__file__).with_name("market_session.json")


@dataclass(frozen=True)
class MarketSession:
    market: str
    zone: str
    week_open: tuple[int, time] | None
    week_close: tuple[int, time] | None
    daily_break: tuple[time, time] | None
    break_days: tuple[int, ...]
    day_hours: tuple[time, time] | None
    day_hours_days: tuple[int, ...]


def _t(text: str) -> time:
    return time.fromisoformat(text)


def _week(value: list | None) -> tuple[int, time] | None:
    return None if value is None else (int(value[0]), _t(value[1]))


def _pair(value: list | None) -> tuple[time, time] | None:
    return None if value is None else (_t(value[0]), _t(value[1]))


@cache
def _rows() -> dict[str, MarketSession]:
    raw = json.loads(_DATA.read_text(encoding="utf-8"))["markets"]
    return {name: MarketSession(market=name, zone=row["zone"], week_open=_week(row["week_open"]),
                                week_close=_week(row["week_close"]), daily_break=_pair(row["daily_break"]),
                                break_days=tuple(row["break_days"]), day_hours=_pair(row["day_hours"]),
                                day_hours_days=tuple(row["day_hours_days"]))
            for name, row in raw.items()}


MARKETS: tuple[str, ...] = tuple(_rows())


def session(market: str) -> MarketSession:
    """The session row of `market`. Raises `KeyError` for a market with no row."""
    return _rows()[market]


def trade_date(ts_s: int) -> date:
    """The UTC calendar date of the event at `ts_s` (epoch seconds), for every market (D1)."""
    return datetime.fromtimestamp(ts_s, UTC).date()


def _week_is_open(s: MarketSession, wd: int, t: time) -> bool:
    if s.week_open is None or s.week_close is None:
        return True
    if wd == s.week_open[0]:
        return t >= s.week_open[1]
    if wd == s.week_close[0]:
        return t < s.week_close[1]
    # The days between the close and the open (Saturday for the CME week) are closed.
    closed = []
    d = (s.week_close[0] + 1) % 7
    while d != s.week_open[0]:
        closed.append(d)
        d = (d + 1) % 7
    return wd not in closed


def is_open(market: str, at: datetime) -> bool:
    """Is `market` open at `at` (tz-aware) by its weekly hours? A naive `at` is refused."""
    if at.tzinfo is None:
        raise ValueError("a naive datetime has no zone")
    s = session(market)
    local = at.astimezone(ZoneInfo(s.zone))
    wd, t = local.weekday(), local.time()
    if s.day_hours is not None:
        return wd in s.day_hours_days and s.day_hours[0] <= t < s.day_hours[1]
    if not _week_is_open(s, wd, t):
        return False
    if s.daily_break is not None and wd in s.break_days:
        return not (s.daily_break[0] <= t < s.daily_break[1])
    return True
