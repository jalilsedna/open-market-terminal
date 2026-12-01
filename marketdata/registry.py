"""Books by feed key, and the roll rule: a roll RETIRES the old book and starts a new one.

The old contract's levels never reach the new contract's book: the new book is a fresh object
under a different key (the contract month is part of `Instrument.key`), and the retired book
refuses every later event (`RetiredBookError`). A retired book is not `BookState.CLOSED` — that
state means "outside the session".
"""

from __future__ import annotations

from collections.abc import Callable

from marketdata.book import BookView, PriceLevelBook
from marketdata.identity import Instrument, MarketType


class BookRegistry:
    def __init__(self, factory: Callable[[Instrument], BookView] = PriceLevelBook) -> None:
        self._factory = factory
        self._books: dict[str, BookView] = {}
        self.retired: dict[str, BookView] = {}

    def open(self, instrument: Instrument) -> BookView:
        if not isinstance(instrument, Instrument):
            raise TypeError("only a subscribable Instrument has a book "
                            "(a ContinuousSeries is an analytic view)")
        if instrument.key in self._books or instrument.key in self.retired:
            raise ValueError(f"a book for {instrument.key} already exists")
        book = self._factory(instrument)
        self._books[instrument.key] = book
        return book

    def get(self, key: str) -> BookView | None:
        return self._books.get(key)

    def keys(self) -> list[str]:
        return sorted(self._books)

    def roll(self, old_key: str, new: Instrument) -> BookView:
        """Retire the book of `old_key` and open a fresh book for `new` (same provider, venue
        and root; a different contract)."""
        old = self._books.get(old_key)
        if old is None:
            raise KeyError(f"no open book for {old_key}")
        o = old.instrument
        if new.market_type is not MarketType.FUTURE or o.market_type is not MarketType.FUTURE:
            raise ValueError("a roll is between two futures contracts")
        if (new.provider, new.venue, new.root) != (o.provider, o.venue, o.root):
            raise ValueError("a roll keeps provider, venue and root")
        if new.key == o.key:
            raise ValueError("a roll changes the contract")
        book = self.open(new)
        old.retired = True
        self.retired[old_key] = self._books.pop(old_key)
        return book
