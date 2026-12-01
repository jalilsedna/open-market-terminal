"""Generic snapshot + delta sequencer — when a book may be trusted, and when it may not.

The algorithm is the one every sequenced price-level venue in scope documents (Binance's
"how to manage a local order book" is the reference shape), with the venue-specific parts behind
`VenueRules`:

1. Until a snapshot is applied the book is `RESYNCING`; deltas that arrive meanwhile are
   BUFFERED (bounded; the oldest is dropped and counted on overflow).
2. A snapshot replaces the book. Buffered deltas it already covers (`sequence <= snapshot`) are
   dropped; the rest go through the normal path, so the first one must BRIDGE the snapshot
   (`first <= snapshot + 1 <= last`) or it is a gap.
3. In sync, a delta whose range contains the next expected id is applied. One entirely at or
   below the last applied id is a DUPLICATE (stale) and dropped. One that starts beyond the next
   expected id is held in a bounded reorder window (default 0 = none) waiting for the missing
   message; past the window it is a GAP.
4. A GAP, a checksum mismatch, or a book that cannot apply an event (`BookIntegrityError`) makes
   the book `GAPPED`: invalid until a new snapshot (or, on a venue with no snapshots, a reset and
   re-subscription). A venue RESET clears the book and returns it to `RESYNCING`.

Unsequenced venues (IBKR depth rows carry no sequence) set `sequenced=False`: deltas apply in
arrival order and only the book's own integrity checks can detect a loss. Venues without a
snapshot (IBKR re-sends rows after a re-subscription) set `requires_snapshot=False`: after a
reset, the first applied delta makes the book valid again.

Any OTHER exception from the book (an event for another instrument, a retired book, a
position-only event on a price book) is an adapter bug, not a market event: the book is marked
`GAPPED` first and the exception propagates, so a caller that catches it can never keep reading a
half-updated book as valid.

⚠️ The reorder window is a COUNT, not a time bound. While deltas are held the book stays VALID but
behind, and receipt age keeps refreshing, so `classify` does not flag it. Keep the default 0 unless
a venue documents reordering, and then keep it small.

Counters (`stats`): `deltas` counts arrivals; an outcome counter counts every time a delta is
processed, so a buffered delta later replayed after a snapshot is counted under BUFFERED and again
under its final outcome. `syncs` counts the first snapshot, `resyncs` every later recovery.
The sequencer reads no clock.
"""

from __future__ import annotations

from collections import Counter, deque
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from marketdata.book import BookIntegrityError, BookView
from marketdata.events import BookEvent
from marketdata.states import BookState


@dataclass(frozen=True)
class Snapshot:
    events: tuple[BookEvent, ...]
    sequence: int | None
    recv_ns: int | None = None


@dataclass(frozen=True)
class Delta:
    """One vendor message's worth of level changes, with its sequence range and checksum."""

    events: tuple[BookEvent, ...]
    sequence: int | None = None          # the message's last id (Binance `u`)
    sequence_first: int | None = None    # its first id (Binance `U`); None = same as `sequence`
    checksum: int | None = None          # the venue's checksum of the book AFTER this message
    recv_ns: int | None = None

    def __post_init__(self) -> None:
        if (self.sequence_first is not None and self.sequence is not None
                and self.sequence_first > self.sequence):
            raise ValueError("sequence_first is after sequence")

    @property
    def first(self) -> int | None:
        return self.sequence if self.sequence_first is None else self.sequence_first


@dataclass(frozen=True)
class Reset:
    reason: str
    recv_ns: int | None = None


class VenueRules(Protocol):
    """What a venue adapter supplies (briefs 42/44). Everything else is generic."""

    name: str
    sequenced: bool           # messages carry a contiguous sequence
    requires_snapshot: bool   # the book is invalid until a snapshot is applied

    def checksum(self, book: BookView) -> int | None:
        """The venue's checksum of `book`, or None if the venue has none."""
        ...


class Outcome(StrEnum):
    APPLIED = "applied"
    BUFFERED = "buffered"              # waiting for a snapshot
    HELD = "held"                      # ahead of sequence, inside the reorder window
    DUPLICATE = "duplicate"            # at or below the last applied id
    DROPPED_GAPPED = "dropped_gapped"  # arrived while gapped on a venue with no snapshots
    GAP = "gap"
    CHECKSUM_FAILED = "checksum_failed"
    INTEGRITY_FAILED = "integrity_failed"
    SNAPSHOT_APPLIED = "snapshot_applied"
    RESET = "reset"
    MALFORMED = "malformed"            # the adapter could not normalize the message (counted by
                                       # the caller; the book is not touched)
    SKIPPED = "skipped"                # not a book message (a trade, a BBO, a definition, a
                                       # control frame): the adapter returned None; book untouched


#: Outcomes that make the book invalid.
FAULTS = frozenset({Outcome.GAP, Outcome.CHECKSUM_FAILED, Outcome.INTEGRITY_FAILED})


class Sequencer:
    def __init__(self, book: BookView, rules: VenueRules, *, reorder_window: int = 0,
                 max_buffer: int = 10_000) -> None:
        if reorder_window < 0 or max_buffer < 1:
            raise ValueError("reorder_window >= 0 and max_buffer >= 1")
        self.book = book
        self.rules = rules
        self.reorder_window = reorder_window
        self.max_buffer = max_buffer
        self.state = BookState.RESYNCING
        self.last_seq: int | None = None
        self.last_fault: str | None = None
        self.stats: Counter[str] = Counter()
        self._buffer: deque[Delta] = deque()
        self._held: list[Delta] = []
        self._ever_synced = False
        self.last_fault_outcome: Outcome | None = None

    @property
    def in_sync(self) -> bool:
        return self.state is BookState.VALID

    @property
    def needs_snapshot(self) -> bool:
        return self.rules.requires_snapshot and not self.in_sync

    # --- inputs ---------------------------------------------------------------------------

    def feed(self, item: Snapshot | Delta | Reset) -> Outcome:
        """One normalized vendor message, whichever kind it is."""
        if isinstance(item, Snapshot):
            return self.on_snapshot(item)
        if isinstance(item, Delta):
            return self.on_delta(item)
        if isinstance(item, Reset):
            return self.on_reset(item)
        raise TypeError(f"not a sequencer input: {type(item).__name__}")

    def on_snapshot(self, snap: Snapshot) -> Outcome:
        try:
            self.book.replace(snap.events)
        except BookIntegrityError as exc:
            return self._fault(Outcome.INTEGRITY_FAILED, str(exc))
        except Exception as exc:
            self._fault(Outcome.INTEGRITY_FAILED, f"{type(exc).__name__}: {exc}")
            raise
        was_valid = self.in_sync
        self.last_seq = snap.sequence
        self._held.clear()
        self.state = BookState.VALID
        self.last_fault = None
        self.last_fault_outcome = None
        self.stats[Outcome.SNAPSHOT_APPLIED] += 1
        if not was_valid:
            self._count_sync()
        pending, self._buffer = list(self._buffer), deque()
        for d in pending:
            if self._covered(d):
                self.stats["dropped_by_snapshot"] += 1
                continue
            self.on_delta(d, _replayed=True)
        if not self.in_sync:            # a buffered delta did not bridge: report the fault
            return self.last_fault_outcome or Outcome.GAP
        return Outcome.SNAPSHOT_APPLIED

    def on_delta(self, d: Delta, *, _replayed: bool = False) -> Outcome:
        if not _replayed:
            self.stats["deltas"] += 1
        if not self.in_sync:
            if self.rules.requires_snapshot:
                if len(self._buffer) >= self.max_buffer:
                    self._buffer.popleft()
                    self.stats["buffer_overflow"] += 1
                self._buffer.append(d)
                return self._count(Outcome.BUFFERED)
            if self.state is BookState.GAPPED:
                return self._count(Outcome.DROPPED_GAPPED)
        if not self.rules.sequenced or d.sequence is None or self.last_seq is None:
            return self._apply(d)
        if self._covered(d):
            return self._count(Outcome.DUPLICATE)
        expected = self.last_seq + 1
        if d.first <= expected:
            outcome = self._apply(d)
            if outcome is Outcome.APPLIED:
                self._drain_held()
            return outcome
        if any((h.first, h.sequence) == (d.first, d.sequence) for h in self._held):
            return self._count(Outcome.DUPLICATE)
        if len(self._held) < self.reorder_window:
            self._held.append(d)
            return self._count(Outcome.HELD)
        return self._fault(Outcome.GAP, f"expected {expected}, got {d.first}..{d.sequence}")

    def on_reset(self, reset: Reset) -> Outcome:
        self.book.clear()
        self.state = BookState.RESYNCING
        self.last_seq = None
        self.last_fault = f"reset: {reset.reason}"
        self._held.clear()
        self._buffer.clear()
        return self._count(Outcome.RESET)

    # --- internals ------------------------------------------------------------------------

    def _covered(self, d: Delta) -> bool:
        return (self.rules.sequenced and d.sequence is not None and self.last_seq is not None
                and d.sequence <= self.last_seq)

    def _apply(self, d: Delta) -> Outcome:
        try:
            self.book.apply_batch(d.events)
        except BookIntegrityError as exc:
            return self._fault(Outcome.INTEGRITY_FAILED, str(exc))
        except Exception as exc:
            self._fault(Outcome.INTEGRITY_FAILED, f"{type(exc).__name__}: {exc}")
            raise
        if d.sequence is not None and self.rules.sequenced:
            self.last_seq = d.sequence
        if d.checksum is not None:
            got = self.rules.checksum(self.book)
            if got is not None and got != d.checksum:
                return self._fault(Outcome.CHECKSUM_FAILED,
                                   f"checksum {got} != venue {d.checksum} after {d.sequence}")
        if self.state is BookState.RESYNCING:      # a venue with no snapshots, after a reset
            self.state = BookState.VALID
            self._count_sync()
        return self._count(Outcome.APPLIED)

    def _count_sync(self) -> None:
        self.stats["resyncs" if self._ever_synced else "syncs"] += 1
        self._ever_synced = True

    def _drain_held(self) -> None:
        while self._held and self.in_sync:
            self._held = [h for h in self._held if not self._covered(h)]
            expected = self.last_seq + 1
            nxt = next((h for h in self._held if h.first <= expected), None)
            if nxt is None:
                return
            self._held.remove(nxt)
            self._apply(nxt)

    def _fault(self, outcome: Outcome, reason: str) -> Outcome:
        self.state = BookState.GAPPED
        self.last_fault = reason
        self.last_fault_outcome = outcome
        self._held.clear()
        return self._count(outcome)

    def _count(self, outcome: Outcome) -> Outcome:
        self.stats[outcome] += 1
        return outcome
