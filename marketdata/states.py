"""Data state and book state — the two labels every market-data read carries.

`DataState` says what KIND of data a value is (historical, replayed, delayed, live, synthetic).
It travels with the data to the API, the UI and every feature, so a replay can never be shown as
live and a fixture can never be read as market evidence.

`BookState` says whether a reconstructed order book can be TRUSTED right now. Only `VALID` feeds a
book-derived feature by default (`FEATURE_STATES`). The other states split in two:

- **Legitimate market states** — `LOCKED`, `AUCTION_HALT`, `CLOSED`. The book is intact; the
  market itself is in that condition. They are not faults and do not trigger a resync. A locked
  book (best bid == best ask) happens on real venues; during an auction a crossed indicative book
  is normal. There is deliberately no universal "crossed or locked = invalid" rule.
- **Integrity faults** — `STALE`, `GAPPED`, `RESYNCING`, `CROSSED`. The book may not match the
  venue. `CROSSED` here means crossed during continuous trading, where the venue cannot be
  crossed, so the reconstruction is suspect.

A feature that can use a legitimate non-VALID state must opt in explicitly, by name; it never
inherits it.
"""

from __future__ import annotations

from enum import StrEnum


class DataState(StrEnum):
    """What kind of data a value is. Carried to API, UI and features; never inferred later."""

    HISTORICAL = "historical"   # read from a vendor's historical archive
    REPLAY = "replay"           # rebuilt from our own recording
    LIVE = "live"               # a real-time feed, as entitled
    SYNTHETIC = "synthetic"     # a labelled fixture or generator — never market evidence


class BookState(StrEnum):
    """Whether a reconstructed book can be trusted right now."""

    VALID = "valid"
    # integrity faults — the book may not match the venue
    STALE = "stale"             # no message within the market-hours stale threshold
    GAPPED = "gapped"           # a sequence gap was detected; invalid until a resync
    RESYNCING = "resyncing"     # waiting for (or applying) a snapshot after a gap/reset/start
    CROSSED = "crossed"         # best bid > best ask in continuous trading
    # legitimate market states — the book is intact, the market is in this condition
    LOCKED = "locked"           # best bid == best ask
    AUCTION_HALT = "auction_halt"  # venue reports an auction or a halt
    CLOSED = "closed"           # outside the session; silence is expected, not stale


#: The book states that feed a book-derived feature unless that feature opts into more.
FEATURE_STATES: frozenset[BookState] = frozenset({BookState.VALID})

#: Legitimate market conditions: not faults, no resync.
MARKET_STATES: frozenset[BookState] = frozenset(
    {BookState.LOCKED, BookState.AUCTION_HALT, BookState.CLOSED})

#: Integrity faults: the reconstruction may not match the venue.
FAULT_STATES: frozenset[BookState] = frozenset(
    {BookState.STALE, BookState.GAPPED, BookState.RESYNCING, BookState.CROSSED})
