"""L2 order books (market by price) and the book-state classifier.

Two addressing modes, one read surface:

- `PriceLevelBook` — levels keyed by price. Binance diff depth, Coinbase `level2`, Databento
  MBP-10: a message says "this price now has this size" (size 0 removes it).
- `PositionalBook` — levels addressed by ROW. IBKR `updateMktDepthL2(position, operation, side,
  price, size)`: insert at a row shifts the rows below it down, delete shifts them up. Without
  venue sequence numbers, the only integrity signal is a row operation that cannot apply (a row
  past the end) or rows out of price order; both raise `BookIntegrityError`, which the sequencer
  turns into GAPPED. (The callback name does not make it MBO: these are price levels.)
  ⚠️ UNVERIFIED against a real IBKR stream: whether IBKR ever leaves rows transiently out of
  price order between the callbacks of one logical change is not measured. Order is therefore
  checked once per MESSAGE (`apply_batch`), and `strict_order=False` turns the check off; brief 42
  measures it on paper depth before choosing.

Both refuse an event for another instrument (`IdentityMismatch`) — a book is never fed another
instrument's data, whatever the symbol mapping says. An MBO book would implement the same
`BookView` read surface; it is a declared non-goal today (decision Q3).

`classify` turns a book plus its context into one `BookState`. Its order is the contract:
sequencer fault → closed session → auction/halt → stale → crossed → locked → valid.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal

from marketdata.events import Action, BookEvent, DepthModel, Side
from marketdata.identity import Instrument
from marketdata.states import BookState

Level = tuple[Decimal, Decimal]   # (price, size)


class IdentityMismatch(ValueError):
    """An event addressed to another instrument reached this book."""


class BookIntegrityError(ValueError):
    """The book cannot apply an event consistently — it no longer matches the venue."""


class RetiredBookError(RuntimeError):
    """An event reached a retired book (a rolled-out contract). Not BookState.CLOSED."""


class BookView:
    """The read surface every book shares. Subclasses keep `_bids` / `_asks` best-first."""

    instrument: Instrument

    def bids(self) -> list[Level]:
        raise NotImplementedError

    def asks(self) -> list[Level]:
        raise NotImplementedError

    @property
    def key(self) -> str:
        return self.instrument.key

    def best_bid(self) -> Level | None:
        b = self.bids()
        return b[0] if b else None

    def best_ask(self) -> Level | None:
        a = self.asks()
        return a[0] if a else None

    def top(self, n: int) -> tuple[list[Level], list[Level]]:
        return self.bids()[:n], self.asks()[:n]

    def apply(self, ev: BookEvent) -> None:
        raise NotImplementedError

    def clear(self, side: Side = Side.NONE) -> None:
        raise NotImplementedError

    def apply_batch(self, events: Iterable[BookEvent]) -> None:
        """Apply one vendor message's events. Books with message-level checks override this."""
        for ev in events:
            self.apply(ev)

    def replace(self, events: Iterable[BookEvent]) -> None:
        """Replace the whole book with a snapshot's levels."""
        self.clear()
        self.apply_batch(events)

    def digest(self) -> str:
        """A deterministic fingerprint of the whole book — replay parity compares these."""
        h = hashlib.sha256()
        for tag, levels in (("b", self.bids()), ("a", self.asks())):
            for p, s in levels:
                h.update(f"{tag}{p.normalize()}:{s.normalize()};".encode("ascii"))
        return h.hexdigest()

    def _check_event(self, ev: BookEvent) -> None:
        if getattr(self, "retired", False):
            raise RetiredBookError(f"book {self.key} is retired (rolled out)")
        if ev.instrument_key != self.instrument.key:
            raise IdentityMismatch(
                f"event for {ev.instrument_key} reached the book of {self.instrument.key}")
        if ev.schema.depth_model is not DepthModel.MBP:
            raise ValueError(f"{ev.schema} is not a price-level schema")
        tick = self.instrument.tick_size
        if tick is not None and ev.price is not None and ev.price % tick != 0:
            raise BookIntegrityError(f"price {ev.price} is off the {tick} tick grid")


class PriceLevelBook(BookView):
    """Levels keyed by price. A delete of a level the book does not hold is not an error:
    price-level venues send removals for levels a client may never have seen."""

    def __init__(self, instrument: Instrument) -> None:
        if not isinstance(instrument, Instrument):
            raise TypeError("a book belongs to a subscribable Instrument "
                            "(a ContinuousSeries has no book)")
        self.instrument = instrument
        self._side: dict[Side, dict[Decimal, Decimal]] = {Side.BID: {}, Side.ASK: {}}
        self.retired = False

    def bids(self) -> list[Level]:
        return sorted(self._side[Side.BID].items(), key=lambda kv: kv[0], reverse=True)

    def asks(self) -> list[Level]:
        return sorted(self._side[Side.ASK].items(), key=lambda kv: kv[0])

    def clear(self, side: Side = Side.NONE) -> None:
        for s in (Side.BID, Side.ASK) if side is Side.NONE else (side,):
            self._side[s].clear()

    def apply(self, ev: BookEvent) -> None:
        self._check_event(ev)
        if ev.action is Action.CLEAR:
            self.clear(ev.side)
            return
        if ev.price is None:
            raise ValueError("a price-level book addresses levels by price, not position")
        levels = self._side[ev.side]
        if ev.removes_level:
            levels.pop(ev.price, None)
        else:
            levels[ev.price] = ev.size



class PositionalBook(BookView):
    """Levels addressed by row, capped at `rows` per side (IBKR's `numRows`)."""

    def __init__(self, instrument: Instrument, rows: int, *, strict_order: bool = True) -> None:
        if not isinstance(instrument, Instrument):
            raise TypeError("a book belongs to a subscribable Instrument "
                            "(a ContinuousSeries has no book)")
        if rows < 1:
            raise ValueError("rows must be at least 1")
        self.instrument = instrument
        self.rows = rows
        self.strict_order = strict_order
        self._side: dict[Side, list[Level]] = {Side.BID: [], Side.ASK: []}
        self.retired = False

    def bids(self) -> list[Level]:
        return list(self._side[Side.BID])

    def asks(self) -> list[Level]:
        return list(self._side[Side.ASK])

    def clear(self, side: Side = Side.NONE) -> None:
        for s in (Side.BID, Side.ASK) if side is Side.NONE else (side,):
            self._side[s].clear()

    def apply(self, ev: BookEvent) -> None:
        self._apply_one(ev)
        if ev.action is not Action.CLEAR:
            self._check_order(ev.side)

    def apply_batch(self, events: Iterable[BookEvent]) -> None:
        """One message: rows move first, price order is checked once at the end."""
        touched = set()
        for ev in events:
            self._apply_one(ev)
            if ev.action is not Action.CLEAR:
                touched.add(ev.side)
        for side in sorted(touched):
            self._check_order(side)

    def _apply_one(self, ev: BookEvent) -> None:
        self._check_event(ev)
        if ev.action is Action.CLEAR:
            self.clear(ev.side)
            return
        if ev.position is None:
            raise ValueError("a positional book addresses levels by row, not price")
        rows, pos = self._side[ev.side], ev.position
        if ev.action is Action.INSERT and ev.size != 0:
            if ev.price is None:
                raise BookIntegrityError(f"insert at row {pos} without a price")
            if pos > len(rows):
                raise BookIntegrityError(f"insert at row {pos} past {len(rows)} rows")
            rows.insert(pos, (ev.price, ev.size))
            del rows[self.rows:]
        elif ev.action is Action.UPDATE and ev.size != 0:
            if pos >= len(rows):
                raise BookIntegrityError(f"update of row {pos}, book has {len(rows)}")
            rows[pos] = (ev.price if ev.price is not None else rows[pos][0], ev.size)
        else:   # DELETE, or zero size
            if pos >= len(rows):
                raise BookIntegrityError(f"delete of row {pos}, book has {len(rows)}")
            del rows[pos]

    def _check_order(self, side: Side) -> None:
        if not self.strict_order:
            return
        prices = [p for p, _ in self._side[side]]
        ordered = all(a > b for a, b in zip(prices, prices[1:], strict=False)) if side is Side.BID \
            else all(a < b for a, b in zip(prices, prices[1:], strict=False))
        if not ordered:
            raise BookIntegrityError(f"{side} rows out of price order")


@dataclass(frozen=True)
class BookContext:
    """What `classify` needs besides the book. Every field is supplied by the caller — the
    classifier reads no clock and no calendar of its own."""

    sequencer_state: BookState         # VALID, GAPPED or RESYNCING, from the sequencer
    now_ns: int
    last_recv_ns: int | None           # local receipt time of the last message, None = none yet
    stale_after_ns: int                # the market-hours threshold for this instrument
    session_open: bool | None = None   # from the exchange calendar; None = unknown
    auction_or_halt: bool = False      # from a venue status message


def classify(book: BookView, ctx: BookContext) -> BookState:
    """One state for one book. Order: fault, closed, auction/halt, stale, crossed, locked, valid.

    A closed session is checked BEFORE staleness: silence outside the session is expected. An
    auction is checked BEFORE crossing: a crossed indicative book is normal in an auction. An
    unknown session (`None`) is treated as open, so silence still reads as stale rather than
    hiding behind a calendar nobody supplied.
    """
    if ctx.sequencer_state in (BookState.GAPPED, BookState.RESYNCING):
        return ctx.sequencer_state
    if ctx.session_open is False:
        return BookState.CLOSED
    if ctx.auction_or_halt:
        return BookState.AUCTION_HALT
    if ctx.last_recv_ns is None or ctx.now_ns - ctx.last_recv_ns > ctx.stale_after_ns:
        return BookState.STALE
    bid, ask = book.best_bid(), book.best_ask()
    if bid is not None and ask is not None:
        if bid[0] > ask[0]:
            return BookState.CROSSED
        if bid[0] == ask[0]:
            return BookState.LOCKED
    return BookState.VALID
