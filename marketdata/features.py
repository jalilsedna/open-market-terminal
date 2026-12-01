"""Book-derived features, gated on book state — an invalid book emits NOTHING.

The gate is the point of this module: a feature computed from a gapped, stale, resyncing or
crossed book looks exactly like a real one and is wrong. `top_of_book` returns None unless the
book's state is in `allow` (default: VALID only). A caller that can use a legitimate market state
(LOCKED, AUCTION_HALT) passes it by name; nothing inherits it.

These are confirmation context. None of them is a verdict factor; reaching the verdict goes through
the default-OFF registry path in `docs/adding-a-model.md`, as an owner decision.
"""

from __future__ import annotations

from collections.abc import Collection
from decimal import Decimal

from marketdata.book import BookView
from marketdata.states import FEATURE_STATES, BookState


def top_of_book(book: BookView, state: BookState,
                allow: Collection[BookState] = FEATURE_STATES) -> dict[str, Decimal] | None:
    """Mid, spread and top-level size imbalance — or None when the book may not be used."""
    if state not in allow:
        return None
    bid, ask = book.best_bid(), book.best_ask()
    if bid is None or ask is None:
        return None
    (bp, bs), (ap, as_) = bid, ask
    total = bs + as_
    return {
        "mid": (bp + ap) / 2,
        "spread": ap - bp,
        "imbalance": (bs - as_) / total if total else Decimal(0),
    }
