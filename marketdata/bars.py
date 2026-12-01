"""The one bar builder for every live source (MAR-304 step 2).

Pure. No clock, no socket, no provider, no setting. It imports only the standard library.
The caller gives the window rule (`window_fn`), so futures, forex and crypto share one fold.

The rules:
  * A window is HALF-OPEN `[start_s, end_s)` in UTC epoch seconds. A bar is stamped at its open
    time (`start_s`). An event at exactly `end_s` belongs to the later window.
  * One bar for each `(window, symbol, contract)`.
  * Open is the price of the event with the smallest `ts_us`. On a tie, the earliest one given.
    Close is the price of the event with the largest `ts_us`. On a tie, the latest one given.
    The same rule holds for the bid and ask OHLC. The result does not depend on arrival order.
  * A trade event has a `price`. It feeds `open..close`, `volume` and the side volumes.
  * A quote event has a `bid` or an `ask`. It feeds the bid and ask OHLC. A quote with only a
    bid leaves the ask fields as they are. A quote never changes the volumes.
  * `volume`, `buy_volume` and `sell_volume` are `None` when the source gives no size or no
    side. A missing value is never `Decimal(0)`. If any priced trade in a window has no size,
    all three are `None` for that window: a partial sum is never shown as whole. A trade source
    with `sides=True` and sized trades starts both side volumes at `Decimal(0)`. A side of
    `None` or `"unknown"` counts to `volume` only.
  * An event with no window (`window_fn` returns `None`) makes no bar. It is counted as
    `outside_session`. An event with no price, no bid and no ask makes no bar. It is counted as
    `empty_event`.
  * Statuses (forming, lossy, closed, ...) are not here. They stay in `marketdata/candles.py`.

`fold` and `BarBuilder` use one private step function, `_step`. A streaming bar equals the batch
bar only when the events arrive in window order: `fold` places out-of-order events in their own
windows, `BarBuilder` counts an event for an older window as late and drops it. `BarBuilder`
keeps one running bar for each (symbol, contract). It keeps no list of events.

Late events: the builder remembers the last closed `start_s` for each (symbol, contract), and the
newest second given to `close_through`. An event whose window starts at or before the last closed
start of its contract, starts before the forming window of its contract, or ends at or before the
`close_through` second, is late. It is counted in `counter["late"]` and never opens a window
again. Closed live bars are never amended. Step 3 replaces closed bars from REST history.

Contracts: the late checks and the close on a later window are per (symbol, contract). An event
closes only the older forming bar of its own contract. The forming bar of another contract of
the same symbol (a roll) closes by its own later event or by `close_through`.
"""

from __future__ import annotations

from collections import Counter, deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from decimal import Decimal

# One day of 1-minute bars, kept for each (symbol, contract). A bound so memory never grows without limit.
RING_BARS = 1_440

WindowFn = Callable[[int, str], "tuple[int, int] | None"]


@dataclass(frozen=True)
class Event:
    symbol: str
    ts_us: int
    price: Decimal | None = None
    size: Decimal | None = None
    side: str | None = None
    bid: Decimal | None = None
    ask: Decimal | None = None
    contract: str | None = None


@dataclass(frozen=True)
class Bar:
    market: str
    symbol: str
    source: str
    interval: str
    start_s: int
    end_s: int
    contract: str | None
    open: Decimal | None
    high: Decimal | None
    low: Decimal | None
    close: Decimal | None
    bid_open: Decimal | None
    bid_high: Decimal | None
    bid_low: Decimal | None
    bid_close: Decimal | None
    ask_open: Decimal | None
    ask_high: Decimal | None
    ask_low: Decimal | None
    ask_close: Decimal | None
    volume: Decimal | None
    buy_volume: Decimal | None
    sell_volume: Decimal | None
    trades: int
    first_ts_us: int
    last_ts_us: int


_BAR_FIELDS = tuple(Bar.__dataclass_fields__)


class _Acc:
    """A running bar, mutable and private, plus the event time of each series' open and close.

    One `_Acc` for each window. `_step` changes it in place (no copy per event). `freeze` makes
    the frozen public `Bar`."""

    __slots__ = (*_BAR_FIELDS, "price_first", "price_last", "bid_first", "bid_last",
                 "ask_first", "ask_last")

    def freeze(self) -> Bar:
        return Bar(**{name: getattr(self, name) for name in _BAR_FIELDS})


def _new(event: Event, window: tuple[int, int], interval: str, market: str, source: str) -> _Acc:
    acc = _Acc()
    acc.market = market
    acc.symbol = event.symbol
    acc.source = source
    acc.interval = interval
    acc.start_s = window[0]
    acc.end_s = window[1]
    acc.contract = event.contract
    acc.open = acc.high = acc.low = acc.close = None
    acc.bid_open = acc.bid_high = acc.bid_low = acc.bid_close = None
    acc.ask_open = acc.ask_high = acc.ask_low = acc.ask_close = None
    acc.volume = acc.buy_volume = acc.sell_volume = None
    acc.trades = 0
    acc.first_ts_us = acc.last_ts_us = event.ts_us
    acc.price_first = acc.price_last = None
    acc.bid_first = acc.bid_last = None
    acc.ask_first = acc.ask_last = None
    return acc


def _step(acc: _Acc, event: Event, sides: bool) -> None:
    """Fold one event into a running bar, in place. The one aggregation rule.

    OHLC of each series: the first value opens all four. Later, a smaller `ts_us` takes the open
    (a tie keeps the earlier given) and a `ts_us` at or after the last takes the close (a tie
    takes the later given)."""
    ts = event.ts_us
    if ts < acc.first_ts_us:
        acc.first_ts_us = ts
    if ts > acc.last_ts_us:
        acc.last_ts_us = ts
    price = event.price
    if price is not None:
        if acc.price_first is None:
            acc.open = acc.high = acc.low = acc.close = price
            acc.price_first = acc.price_last = ts
        else:
            if ts < acc.price_first:
                acc.open, acc.price_first = price, ts
            if ts >= acc.price_last:
                acc.close, acc.price_last = price, ts
            acc.high = max(acc.high, price)
            acc.low = min(acc.low, price)
        # Volume. After the first priced trade, a None volume means a trade had no size.
        size = event.size
        if acc.trades == 0:
            acc.volume = size
            acc.buy_volume = acc.sell_volume = None
            if sides and size is not None:
                acc.buy_volume = size if event.side == "buy" else Decimal(0)
                acc.sell_volume = size if event.side == "sell" else Decimal(0)
        elif acc.volume is None or size is None:
            acc.volume = acc.buy_volume = acc.sell_volume = None
        else:
            acc.volume = acc.volume + size
            if acc.buy_volume is not None and acc.sell_volume is not None:
                if event.side == "buy":
                    acc.buy_volume = acc.buy_volume + size
                elif event.side == "sell":
                    acc.sell_volume = acc.sell_volume + size
        acc.trades += 1
    bid = event.bid
    if bid is not None:
        if acc.bid_first is None:
            acc.bid_open = acc.bid_high = acc.bid_low = acc.bid_close = bid
            acc.bid_first = acc.bid_last = ts
        else:
            if ts < acc.bid_first:
                acc.bid_open, acc.bid_first = bid, ts
            if ts >= acc.bid_last:
                acc.bid_close, acc.bid_last = bid, ts
            acc.bid_high = max(acc.bid_high, bid)
            acc.bid_low = min(acc.bid_low, bid)
    ask = event.ask
    if ask is not None:
        if acc.ask_first is None:
            acc.ask_open = acc.ask_high = acc.ask_low = acc.ask_close = ask
            acc.ask_first = acc.ask_last = ts
        else:
            if ts < acc.ask_first:
                acc.ask_open, acc.ask_first = ask, ts
            if ts >= acc.ask_last:
                acc.ask_close, acc.ask_last = ask, ts
            acc.ask_high = max(acc.ask_high, ask)
            acc.ask_low = min(acc.ask_low, ask)


def fold(
    events: Iterable[Event],
    interval: str,
    *,
    window_fn: WindowFn,
    market: str,
    source: str,
    sides: bool,
) -> tuple[list[Bar], Counter]:
    """Fold events into bars. Return the bars sorted by (start_s, symbol, contract) and a counter."""
    counter: Counter = Counter()
    accs: dict[tuple[int, int, str, str], _Acc] = {}
    for event in events:
        if event.price is None and event.bid is None and event.ask is None:
            counter["empty_event"] += 1
            continue
        window = window_fn(event.ts_us // 1_000_000, interval)
        if window is None:
            counter["outside_session"] += 1
            continue
        key = (window[0], window[1], event.symbol, event.contract or "")
        acc = accs.get(key)
        if acc is None:
            acc = accs[key] = _new(event, window, interval, market, source)
        _step(acc, event, sides)
    return [accs[key].freeze() for key in sorted(accs)], counter


class BarBuilder:
    """Streaming builder. One running bar and one bounded ring for each (symbol, contract)."""

    def __init__(
        self,
        interval: str,
        *,
        window_fn: WindowFn,
        market: str,
        source: str,
        sides: bool,
        ring: int = RING_BARS,
    ) -> None:
        self._interval = interval
        self._window_fn = window_fn
        self._market = market
        self._source = source
        self._sides = sides
        self._ring = ring
        self._forming: dict[str, dict[str, _Acc]] = {}
        self._closed: dict[tuple[str, str], deque[Bar]] = {}
        self._last_closed_start: dict[tuple[str, str], int] = {}
        self._through_s: int | None = None
        self.counter: Counter = Counter()

    def _close_acc(self, symbol: str, contract: str) -> Bar:
        acc = self._forming[symbol].pop(contract)
        if not self._forming[symbol]:
            del self._forming[symbol]
        bar = acc.freeze()
        self._closed.setdefault((symbol, contract), deque(maxlen=self._ring)).append(bar)
        self._last_closed_start[(symbol, contract)] = bar.start_s
        return bar

    def add(self, event: Event) -> list[Bar]:
        """Add one event. Return the bars that closed because a later window started."""
        if event.price is None and event.bid is None and event.ask is None:
            self.counter["empty_event"] += 1
            return []
        window = self._window_fn(event.ts_us // 1_000_000, self._interval)
        if window is None:
            self.counter["outside_session"] += 1
            return []
        symbol, contract = event.symbol, event.contract or ""
        last = self._last_closed_start.get((symbol, contract))
        acc = self._forming.get(symbol, {}).get(contract)
        if (
            (last is not None and window[0] <= last)
            or (acc is not None and window[0] < acc.start_s)
            or (self._through_s is not None and window[1] <= self._through_s)
        ):
            self.counter["late"] += 1
            return []
        done = []
        if acc is not None and acc.start_s < window[0]:
            done.append(self._close_acc(symbol, contract))
            acc = None
        if acc is None:
            acc = _new(event, window, self._interval, self._market, self._source)
            self._forming.setdefault(symbol, {})[contract] = acc
        _step(acc, event, self._sides)
        return done

    def close_through(self, now_s: int) -> list[Bar]:
        """Close every forming bar with `end_s <= now_s`. Return them sorted by start and symbol.
        A later event for a window that ends at or before `now_s` is late."""
        if self._through_s is None or now_s > self._through_s:
            self._through_s = now_s
        due = [
            (symbol, contract)
            for symbol, by_contract in self._forming.items()
            for contract, acc in by_contract.items()
            if acc.end_s <= now_s
        ]
        done = [self._close_acc(symbol, contract) for symbol, contract in due]
        done.sort(key=lambda b: (b.start_s, b.symbol, b.contract or ""))
        return done

    def forming(self, symbol: str, contract: str | None = None) -> Bar | None:
        """The forming bar of `(symbol, contract)`. With no contract: the first contract by name."""
        by_contract = self._forming.get(symbol)
        if not by_contract:
            return None
        if contract is None:
            return by_contract[min(by_contract)].freeze()
        acc = by_contract.get(contract)
        return None if acc is None else acc.freeze()

    def closed(self, symbol: str, contract: str | None = None) -> list[Bar]:
        """The ring of `(symbol, contract)`, oldest first. With no contract: every contract of the
        symbol, sorted by (start_s, contract)."""
        if contract is not None:
            return list(self._closed.get((symbol, contract), ()))
        bars = [b for (sym, _), ring in self._closed.items() if sym == symbol for b in ring]
        return sorted(bars, key=lambda b: (b.start_s, b.contract or ""))
