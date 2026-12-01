"""The closed-candle contract (brief 65 S3; brief 69 T4 builds TickStream candles to it).

Pure — no clock, no socket, no provider, no setting. Its one user is T4's builder,
`dataservices/tickstream_candles.py`, which nothing in the app calls (`tests/test_candle_contract.py`,
`tests/test_tickstream_candles.py`); consumers adopt it later behind a default-OFF switch with their
own decision.

🔑 The rules:
  * ONE timestamp interpretation: every instant is UTC epoch time. A print carries `ts_us`, integer
    microseconds (TickStream REST rows; a live whole-second `ts` × 1,000,000). A candle's window is
    HALF-OPEN `[start_s, end_s)` in UTC epoch seconds and is labelled by `start_s`. A print at
    exactly `end_s` belongs to the NEXT window — never to both, never to neither.
  * Intraday windows (`INTERVAL_S`) are aligned to the UTC epoch (a 4h window starts at 00, 04, 08,
    12, 16 or 20 UTC). That is a deliberate, session-blind choice: 1h and 4h windows do not nest in
    the CME trading day, and one may straddle the daily halt (in CDT the 20:00 UTC 4h window is
    15:00–19:00 CT) — it holds the prints that happened, and looks like any other candle. A
    session-anchored intraday grid would be a new interval name, never a silent change to these.
  * The daily candle (`DAILY`) is the CME TRADING DAY, never a UTC or Chicago calendar date: day D
    runs from 17:00 CT the evening before (Sunday for a Monday) to 16:00 CT on D, DST through
    `zoneinfo`, from `marketdata/cme_hours.py` — the same table `session_clock` reads. A print at
    18:30 CT and one at 00:30 UTC the same evening fall in ONE day (no UTC-midnight cutoff). A print
    outside every trading day (weekend, daily halt) is REJECTED with a reason, never folded into
    a neighbouring candle.
  * Only a `closed` candle may feed a model, structure or forecast (`closed_only`). Statuses, in
    precedence order:
      forming           the caller's clock is before the window end — a display may show it
      roll_partial      prints of more than one contract fall in the window: neither is whole
      identity_unknown  a print carries no declared contract (brief 65 S1 fails closed)
      lossy             a loss window the caller passes overlaps it (FeedState disconnect,
                        silence, drop, warning, roll) — the prints are not proven complete
      ended_unproven    the clock passed the end, but nothing proves the SOURCE passed it
                        (`data_through_s` < `end_s`): a holiday, a halt, a quiet market and a
                        lagging feed look alike, and there is no holiday calendar
      closed            ended, and the source's proven continuity reaches the window end
    Closure comes only from `data_through_s` — never from the wall clock alone, and never from
    "enough rows".
  * `data_through_s` is the newest source second the caller has PROVEN the tape continuous to: the
    event time of a later print with no unreconciled loss window in between (or a feed-time
    watermark the vendor documents — TickStream documents none). It is NOT "the last print": a
    candle ending at 16:00 CT stays `ended_unproven` through the halt until a print at or after
    17:00 CT arrives, and Friday's last candles stay so until the Sunday reopen. That is
    fail-closed by design.
  * There is no candle for a window with no print. An ABSENT candle means "no print seen", never
    "proven quiet": a consumer reads continuity only from `data_through_s` and `losses`, never
    from a run of adjacent candles.
  * Prices and sizes are `Decimal` (the parsers' type); a float, a non-positive size or an
    unreadable timestamp is rejected and COUNTED, never silently dropped. De-duplicating repeated
    prints is the caller's (`frames.merge_tick_pages`, brief 69 T3), not this module's.

Layering: `marketdata/` — standard library only (`tests/test_marketdata_layering.py`).
"""
from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

from marketdata.cme_hours import CME_BREAK, CT

INTERVAL_S = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "4h": 14_400}
DAILY = "1d"

_US = 1_000_000
#: Plausible print times: 2000-01-01 .. 2100-01-01 UTC, in microseconds.
_MIN_TS_US = 946_684_800 * _US
_MAX_TS_US = 4_102_444_800 * _US


@dataclass(frozen=True)
class Candle:
    root: str
    contract: str | None
    interval: str
    start_s: int
    end_s: int
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    trades: int
    first_ts_us: int
    last_ts_us: int
    status: str
    reason: str

    @property
    def usable(self) -> bool:
        """True only for `closed` — the one status a model may consume."""
        return self.status == "closed"


def valid_ts_us(ts_us: object) -> bool:
    return (isinstance(ts_us, int) and not isinstance(ts_us, bool)
            and _MIN_TS_US <= ts_us < _MAX_TS_US)


def utc_window(ts_s: int, interval: str) -> tuple[int, int]:
    """The half-open UTC-epoch-aligned window `[start_s, end_s)` of an intraday `interval`."""
    step = INTERVAL_S[interval]
    start = ts_s - ts_s % step
    return start, start + step


def cme_trading_day(ts_s: int) -> date | None:
    """The CME trading day an instant belongs to, or None outside every trading day (Friday
    16:00 CT → Sunday 17:00 CT, and the 16:00–17:00 CT daily halt).

    Old CME-day reader (MAR-302 design 6.2). No new code calls it: the trade date is
    `marketdata.sessions.trade_date` (UTC). `tests/test_market_sessions.py` lists the callers."""
    local = datetime.fromtimestamp(ts_s, tz=CT)
    halt_start, halt_end = CME_BREAK
    if local.time() >= halt_end:                     # the evening opens the NEXT day's session
        day = local.date() + timedelta(days=1)
        return day if day.weekday() < 5 else None    # Friday/Saturday evening: no session
    if local.time() < halt_start:
        return local.date() if local.weekday() < 5 else None
    return None                                       # the halt, or a weekend afternoon


def cme_day_window(day: date) -> tuple[int, int] | None:
    """Trading day `day` as a half-open UTC window: 17:00 CT the evening before (Sunday for a
    Monday) to 16:00 CT on `day`. None for a Saturday or Sunday.

    Old CME-day reader (MAR-302 design 6.2). No new code calls it: the trade date is
    `marketdata.sessions.trade_date` (UTC). `tests/test_market_sessions.py` lists the callers."""
    if day.weekday() >= 5:
        return None
    eve = day - timedelta(days=1)                      # Monday's eve is the Sunday reopen
    start = datetime.combine(eve, CME_BREAK[1], tzinfo=CT)
    end = datetime.combine(day, CME_BREAK[0], tzinfo=CT)
    return int(start.timestamp()), int(end.timestamp())


def window_of(ts_us: int, interval: str) -> tuple[int, int] | None:
    """The window a print at `ts_us` belongs to, or None (unreadable time, outside a session)."""
    if not valid_ts_us(ts_us):
        return None
    ts_s = ts_us // _US
    if interval == DAILY:
        day = cme_trading_day(ts_s)
        return None if day is None else cme_day_window(day)
    return utc_window(ts_s, interval)


def _overlaps(loss: tuple[int | None, int | None], start_s: int, end_s: int) -> bool:
    """A loss window `[from_s, to_s]` (inclusive vendor seconds, FeedState's bounds) against a
    half-open candle window. An unknown start or an open end reaches as far as it could."""
    lo_from, lo_to = loss
    begins_before_end = lo_from is None or lo_from < end_s
    ends_after_start = lo_to is None or lo_to >= start_s
    return begins_before_end and ends_after_start


def candle_status(start_s: int, end_s: int, *, now_s: int, data_through_s: int | None,
                  losses: Iterable[tuple[int | None, int | None]] = ()) -> tuple[str, str]:
    """(status, reason) of ONE window's time evidence only — it cannot see contracts, so it never
    returns `roll_partial` or `identity_unknown`; build candles with `build_candles`, which applies
    those first. `data_through_s`: the
    newest source second the caller has PROVEN continuity to (None: nothing proven). `losses`:
    the loss windows not yet reconciled, as `(from_ts_s, to_ts_s)`; a reconciled one is not
    passed — its REST rows replaced that stretch of tape."""
    if now_s < end_s:
        return "forming", "the window has not ended — display only"
    if any(_overlaps(loss, start_s, end_s) for loss in losses):
        return "lossy", "an unreconciled loss window overlaps it — prints not proven complete"
    if data_through_s is None or data_through_s < end_s:
        return "ended_unproven", ("ended by the clock, but the source is not proven past the end "
                                  "(holiday, halt, quiet market or lag look alike; no holiday calendar)")
    return "closed", "ended, and the source's continuity is proven past the window end"


def build_candles(root: str, prints: Iterable[dict[str, Any]], interval: str, *, now_s: int,
                  data_through_s: int | None,
                  losses: Iterable[tuple[int | None, int | None]] = ()) -> dict[str, Any]:
    """Candles of `root` from trade prints (`ts_us`, `price`, `size`, `contract`) to this module's
    contract. Returns `{"candles": [Candle, …] sorted by (start_s, contract), "rejected": {reason:
    count}}`. Open / close are the first / last print by event time (input order breaks a tie)."""
    if interval != DAILY and interval not in INTERVAL_S:
        raise ValueError(f"unknown interval {interval!r}")
    losses = list(losses)
    rejected: Counter[str] = Counter()
    groups: dict[tuple[int, int], dict[str | None, list[dict[str, Any]]]] = {}
    for p in prints:
        ts_us, price, size = p.get("ts_us"), p.get("price"), p.get("size")
        if not valid_ts_us(ts_us):
            rejected["unreadable_ts"] += 1
            continue
        if not isinstance(price, Decimal) or not isinstance(size, Decimal) or not price.is_finite() \
                or not size.is_finite():
            rejected["not_decimal"] += 1
            continue
        if size <= 0:
            rejected["non_positive_size"] += 1
            continue
        window = window_of(ts_us, interval)
        if window is None:
            rejected["outside_session"] += 1
            continue
        groups.setdefault(window, {}).setdefault(p.get("contract"), []).append(p)

    candles = []
    for (start_s, end_s), by_contract in groups.items():
        status, reason = candle_status(start_s, end_s, now_s=now_s, data_through_s=data_through_s,
                                       losses=losses)
        for contract, rows in by_contract.items():
            st, why = status, reason
            if st != "forming":
                if len(by_contract) > 1:
                    st, why = "roll_partial", "prints of more than one contract fall in this window"
                elif contract is None:
                    st, why = "identity_unknown", "no declared contract on the prints"
            rows = sorted(rows, key=lambda r: r["ts_us"])
            prices = [r["price"] for r in rows]
            candles.append(Candle(
                root=root, contract=contract, interval=interval, start_s=start_s, end_s=end_s,
                open=prices[0], high=max(prices), low=min(prices), close=prices[-1],
                volume=sum((r["size"] for r in rows), Decimal(0)), trades=len(rows),
                first_ts_us=rows[0]["ts_us"], last_ts_us=rows[-1]["ts_us"], status=st, reason=why))
    candles.sort(key=lambda c: (c.start_s, c.contract or ""))
    return {"candles": candles, "rejected": dict(sorted(rejected.items()))}


def closed_only(candles: Iterable[Candle]) -> list[Candle]:
    """The candles a model, structure or forecast may consume — `closed`, nothing else."""
    return [c for c in candles if c.usable]
