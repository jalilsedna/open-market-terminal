"""Instrument identity — who an instrument IS, independent of any provider's naming.

Three rules this module enforces at construction, because each was a measured defect or a
named risk in `docs/data-upgrade/inventory.md` §5:

1. **Venue and quote are part of identity.** Binance `BTCUSDT` and Coinbase `BTC-USD` are two
   instruments: different venues, different quote currencies, different books. Nothing here makes
   them equal, and no price is converted between them (handoff §7 item 21: 43.9M Binance USDT rows
   stored as `BTC-USD` with no conversion).
2. **A substitute is labelled, never silent.** A cash index, an ETF, spot FX or a different quote
   currency standing in for another instrument carries `substitute_of` + `substitution_kind`. It
   is still its own instrument with its own book (handoff §7 item 22: `ES=F` served by `^GSPC`
   with no label).
3. **A continuous future is an analytic view, never a subscribable instrument.** A real futures
   `Instrument` must name its contract month. `ContinuousSeries` is the chart/backtest view and
   cannot be subscribed or given a book. A roll therefore always changes the instrument key, so a
   new contract always gets a new book.

Prices and sizes are `Decimal`. A float crosses in only through `to_price` / `to_size`, which go
through `repr()` (the shortest round-tripping decimal) and refuse a price that is off the tick
grid rather than rounding it: an off-tick price is a malformed payload, not a value to repair.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
from enum import StrEnum

#: Contract version of these types. Bumped on any change a recorded file depends on.
CONTRACT_VERSION = 1

#: Provenance for records written before identity was preserved (e.g. the `BASE-USD` rows
#: the removed freqtrade import stored from Binance USDT files). Never upgraded by inference.
LEGACY_PROVENANCE = "legacy/unknown"

#: CME/ICE month codes, January → December.
MONTH_CODES = "FGHJKMNQUVXZ"

#: Always used with `fullmatch`: `match` with `$` would accept a trailing newline.
_CONTRACT_MONTH = re.compile(r"\d{4}-(0[1-9]|1[0-2])")


class MarketType(StrEnum):
    SPOT = "spot"          # crypto spot
    PERP = "perp"          # crypto perpetual swap
    FUTURE = "future"      # a dated futures contract
    EQUITY = "equity"
    INDEX = "index"        # a cash index — not tradable, never a futures substitute without a label
    ETF = "etf"
    FX = "fx"              # spot FX


class SubstitutionKind(StrEnum):
    """Why one instrument is standing in for another."""

    CASH_INDEX = "cash_index"          # ^GSPC for ES
    ETF = "etf"                        # SPY for ES
    SPOT_FX = "spot_fx"                # EURUSD for 6E
    QUOTE_CURRENCY = "quote_currency"  # BTC/USDT for BTC/USD
    COMPOSITE = "composite"            # a vendor composite (e.g. a GCUSD composite for GC)
    OTHER_VENUE = "other_venue"        # the same pair on another venue


def _finite_decimal(value: object, what: str) -> Decimal:
    if isinstance(value, bool):
        raise TypeError(f"{what}: bool is not a number")
    if isinstance(value, Decimal):
        d = value
    elif isinstance(value, int):
        d = Decimal(value)
    elif isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"{what}: non-finite float")
        d = Decimal(repr(value))
    elif isinstance(value, str):
        try:
            d = Decimal(value.strip())
        except InvalidOperation as exc:
            raise ValueError(f"{what}: not a number") from exc
    else:
        raise TypeError(f"{what}: unsupported type {type(value).__name__}")
    if not d.is_finite():
        raise ValueError(f"{what}: non-finite")
    return d


def to_price(value: object, tick_size: Decimal | None = None) -> Decimal:
    """A price as an exact `Decimal`. With `tick_size`, refuses a price off the tick grid.

    Negative prices are allowed: some futures have traded below zero (CL, 2020-04-20).
    """
    d = _finite_decimal(value, "price")
    if tick_size is not None and d % tick_size != 0:
        raise ValueError(f"price {d} is not a multiple of tick {tick_size}")
    return d


def to_size(value: object) -> Decimal:
    """A size (contracts, shares or base-asset units) as an exact, non-negative `Decimal`."""
    d = _finite_decimal(value, "size")
    if d < 0:
        raise ValueError(f"size {d} is negative")
    return d


def futures_contract_code(root: str, contract_month: str) -> str:
    """`("ES", "2026-12")` → `"ESZ26"`. Two-digit year: one digit is ambiguous across decades."""
    if not _CONTRACT_MONTH.fullmatch(contract_month or ""):
        raise ValueError(f"contract_month must be YYYY-MM, got {contract_month!r}")
    year, month = contract_month.split("-")
    return f"{root}{MONTH_CODES[int(month) - 1]}{year[2:]}"


def _require(value: str | None, what: str, why: str) -> None:
    if not value or not str(value).strip():
        raise ValueError(f"{what} is required: {why}")


@dataclass(frozen=True)
class Instrument:
    """One subscribable instrument as delivered by one provider.

    `key` identifies the FEED (provider included), because two providers' books of the same
    contract are two different reconstructions (IBKR's broker-delivered rows are not Databento's
    MBP-10). `instrument_id` drops the provider, for a cross-source comparison of the same
    contract. Unknown fields stay `None` — an expiry or tick that was not read is never guessed.
    """

    provider: str                 # who delivered it: "ibkr", "binance", "synthetic"
    venue: str                    # exchange or venue: "CME", "NASDAQ", "BINANCE"
    market_type: MarketType
    native_symbol: str            # as the provider names it: "ESZ6", "BTCUSDT", "AAPL"
    currency: str                 # the price currency: "USD", "USDT"
    size_unit: str                # "contracts", "shares", or the base asset ("BTC")
    native_id: str | None = None  # provider instrument id (IBKR conId, Databento instrument_id)
    base: str | None = None       # crypto / FX base asset
    quote: str | None = None      # crypto / FX quote asset
    root: str | None = None       # futures root, "ES"
    contract_month: str | None = None   # futures contract month, "YYYY-MM"
    expiry: date | None = None    # last trading day, when read from a definition
    tick_size: Decimal | None = None
    multiplier: Decimal | None = None
    substitute_of: str | None = None    # the instrument_id (or root id) this one stands in for
    substitution_kind: SubstitutionKind | None = None

    def __post_init__(self) -> None:
        _require(self.provider, "provider", "every feed names its source")
        _require(self.venue, "venue", "the venue is part of identity")
        _require(self.native_symbol, "native_symbol", "the provider's own name is kept")
        _require(self.currency, "currency", "a price without a currency is not a price")
        _require(self.size_unit, "size_unit", "a size without a unit is not a size")
        object.__setattr__(self, "market_type", MarketType(self.market_type))
        object.__setattr__(self, "provider", self.provider.strip().lower())
        object.__setattr__(self, "venue", self.venue.strip().upper())
        object.__setattr__(self, "currency", self.currency.strip().upper())
        for name in ("base", "quote", "root"):
            v = getattr(self, name)
            if v is not None:
                object.__setattr__(self, name, v.strip().upper())

        mt = self.market_type
        if mt in (MarketType.SPOT, MarketType.PERP, MarketType.FX):
            _require(self.base, "base", f"a {mt} instrument names its base asset")
            _require(self.quote, "quote", f"a {mt} instrument names its quote asset")
            if self.quote != self.currency:
                raise ValueError(
                    f"quote {self.quote} != currency {self.currency}: a {mt} price is in its quote")
        if mt is MarketType.FUTURE:
            _require(self.root, "root", "a futures contract names its root")
            if not self.contract_month:
                raise ValueError(
                    "a FUTURE must name its contract_month — a continuous future is an analytic "
                    "view (ContinuousSeries), never a subscribable instrument")
            if not _CONTRACT_MONTH.fullmatch(self.contract_month):
                raise ValueError(f"contract_month must be YYYY-MM, got {self.contract_month!r}")
        elif self.contract_month is not None or self.expiry is not None:
            raise ValueError(f"contract_month/expiry apply to a FUTURE, not a {mt}")

        for name in ("tick_size", "multiplier"):
            v = getattr(self, name)
            if v is not None:
                d = _finite_decimal(v, name)
                if d <= 0:
                    raise ValueError(f"{name} must be positive, got {d}")
                object.__setattr__(self, name, d)

        if (self.substitute_of is None) != (self.substitution_kind is None):
            raise ValueError("substitute_of and substitution_kind are set together or not at all")
        if self.substitution_kind is not None:
            object.__setattr__(self, "substitution_kind", SubstitutionKind(self.substitution_kind))
            if self.substitute_of == self.instrument_id:
                raise ValueError("an instrument cannot be a substitute of itself")

    @property
    def instrument_id(self) -> str:
        """The contract itself, without the provider: `CME:future:ESZ6:2026-12`."""
        parts = [self.venue, str(self.market_type), self.native_symbol]
        if self.contract_month:
            parts.append(self.contract_month)
        return ":".join(parts)

    @property
    def key(self) -> str:
        """The feed: `ibkr:CME:future:ESZ6:2026-12`. Books and recordings are keyed by this."""
        return f"{self.provider}:{self.instrument_id}"

    @property
    def is_substitute(self) -> bool:
        return self.substitute_of is not None


@dataclass(frozen=True)
class ContinuousSeries:
    """A continuous futures series for charts and backtests. NOT subscribable; has no book.

    `roll_rule` is stated in words a reader can check ("volume crossover", "N business days
    before expiry"); the contracts it stitches are listed when known.
    """

    venue: str
    root: str
    roll_rule: str
    contracts: tuple[str, ...] = ()   # instrument_ids in roll order, when known

    subscribable = False

    def __post_init__(self) -> None:
        _require(self.venue, "venue", "the venue is part of identity")
        _require(self.root, "root", "a continuous series names its root")
        _require(self.roll_rule, "roll_rule", "a continuous series states how it rolls")

    @property
    def series_id(self) -> str:
        return f"{self.venue.upper()}:continuous:{self.root.upper()}"


@dataclass(frozen=True)
class LegacyAlias:
    """A legacy name kept readable for existing consumers, with honest provenance.

    `BTC-USD` in `bars.db` is today the label on Binance USDT history (inference from the box
    measurement, `inventory.md` §5 item 4) — so its provenance is `legacy/unknown` and
    `price_converted` is False: the numbers are USDT prices under a USD name. `resolves_to` lists
    the instrument ids a NEW record under this alias may come from; empty means unknown.
    """

    alias: str
    provenance: str = LEGACY_PROVENANCE
    price_converted: bool = False
    resolves_to: tuple[str, ...] = ()
    note: str = ""

    def __post_init__(self) -> None:
        _require(self.alias, "alias", "an alias names what consumers read")
        _require(self.provenance, "provenance", "unknown provenance is written as legacy/unknown")
