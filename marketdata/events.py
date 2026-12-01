"""Market-data events — what one normalized message says, with every timestamp kept apart.

A provider adapter (brief 42: IBKR; brief 44: Binance) turns each vendor message into these
events. The raw vendor message is recorded separately and untouched (`marketdata.recorder`), so
a normalization bug can be fixed and replayed later; these events are derived, never the
evidence.

## Timestamps — four clocks, never merged, never invented

| field | whose clock | when it is None |
|---|---|---|
| `exchange_ts_ns` | the venue's matching engine | the vendor does not carry it (IBKR depth rows do not) |
| `vendor_ts_ns` | the vendor's gateway or server | the vendor does not stamp it |
| `local_recv_ts_ns` | this process, on receipt | never, for a live message; a fixture may omit it |
| `persisted_ts_ns` | this process, when the raw record was written | before it is written |

Nothing here fills a missing timestamp with "now" or with another clock's value. Latency is only
computed where both ends exist AND the clocks are declared comparable (`marketdata.health`).

## Book actions and zero size

`INSERT` / `UPDATE` / `DELETE` address a level by PRICE (Binance, Coinbase, Databento MBP) or by
POSITION (IBKR `updateMktDepthL2` rows). An `INSERT` or `UPDATE` with size 0 removes the level —
the convention of every price-level venue in scope; an adapter for a venue where zero means
something else maps it explicitly. `CLEAR` empties one side, or both when `side` is `NONE`.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from decimal import Decimal
from enum import StrEnum

from marketdata.states import DataState


class Schema(StrEnum):
    """The vendor-neutral message schema (names follow Databento's, the most precise in scope)."""

    MBP_1 = "mbp-1"            # top of book, price-level
    MBP_10 = "mbp-10"          # ten price levels
    MBP_FULL = "mbp-full"      # every displayed price level, as the venue sends it (Binance diff
                               # depth; its REST snapshot caps at 5000 levels per side)
    MBO = "mbo"                # market by order: individual orders
    TRADES = "trades"
    BBO = "bbo"                # best bid/offer, sampled or on change
    DEFINITION = "definition"  # instrument definitions (tick, multiplier, expiry)
    STATISTICS = "statistics"  # settlement, open interest, session high/low
    STATUS = "status"          # trading status: auction, halt, pre-open

    @property
    def depth_model(self) -> DepthModel:
        if self is Schema.MBO:
            return DepthModel.MBO
        if self in (Schema.MBP_1, Schema.MBP_10, Schema.MBP_FULL, Schema.BBO):
            return DepthModel.MBP
        return DepthModel.NONE


class DepthModel(StrEnum):
    MBP = "mbp"     # market by price: aggregated size per price level
    MBO = "mbo"     # market by order: one entry per resting order (a declared non-goal today)
    NONE = "none"   # not a book message


class Action(StrEnum):
    INSERT = "insert"
    UPDATE = "update"
    DELETE = "delete"
    CLEAR = "clear"


class Side(StrEnum):
    BID = "bid"
    ASK = "ask"
    NONE = "none"


class AggressorSource(StrEnum):
    """Where a trade's aggressor side came from. An inferred side is never shown as native."""

    NATIVE = "native"                    # the venue said so (after any maker/taker conversion)
    INFERRED_TICK_RULE = "inferred_tick_rule"


def _opt_ns(value: int | None, what: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{what} must be int nanoseconds or None")
    if value < 0:
        raise ValueError(f"{what} is negative")
    return value


@dataclass(frozen=True)
class Timestamps:
    """Four independent clocks in integer nanoseconds since the Unix epoch, UTC. None = absent."""

    exchange_ts_ns: int | None = None
    vendor_ts_ns: int | None = None
    local_recv_ts_ns: int | None = None
    persisted_ts_ns: int | None = None

    def __post_init__(self) -> None:
        for name in ("exchange_ts_ns", "vendor_ts_ns", "local_recv_ts_ns", "persisted_ts_ns"):
            _opt_ns(getattr(self, name), name)

    def with_persisted(self, ts_ns: int) -> Timestamps:
        return replace(self, persisted_ts_ns=_opt_ns(ts_ns, "persisted_ts_ns"))


def _check_decimal(value: Decimal | None, what: str) -> None:
    if value is None:
        return
    if not isinstance(value, Decimal):
        raise TypeError(f"{what} must be Decimal (use marketdata.to_price / to_size), "
                        f"got {type(value).__name__}")
    if not value.is_finite():
        raise ValueError(f"{what} is not finite")


@dataclass(frozen=True)
class BookEvent:
    """One change to one side of one instrument's book.

    `sequence` is the venue's sequence number for this message (Binance's final update id `u`;
    `sequence_first` its first id `U` when a message spans a range). `native_order_id` is set only
    for MBO. `flags` are the venue's flags by name (`"last"`, `"snapshot"`, `"bad_ts_recv"` …);
    `native_flags` keeps the raw bit field when the venue has one.
    """

    instrument_key: str
    schema: Schema
    action: Action
    side: Side
    data_state: DataState
    ts: Timestamps
    price: Decimal | None = None
    size: Decimal | None = None
    position: int | None = None          # row index, for position-addressed venues (IBKR)
    sequence: int | None = None
    sequence_first: int | None = None
    native_order_id: str | None = None
    is_snapshot: bool = False
    flags: frozenset[str] = field(default_factory=frozenset)
    native_flags: int | None = None

    def __post_init__(self) -> None:
        if not self.instrument_key:
            raise ValueError("instrument_key is required")
        object.__setattr__(self, "schema", Schema(self.schema))
        object.__setattr__(self, "action", Action(self.action))
        object.__setattr__(self, "side", Side(self.side))
        object.__setattr__(self, "data_state", DataState(self.data_state))
        object.__setattr__(self, "flags", frozenset(self.flags))
        if self.schema.depth_model is DepthModel.NONE:
            raise ValueError(f"{self.schema} is not a book schema")
        _check_decimal(self.price, "price")
        _check_decimal(self.size, "size")
        if self.size is not None and self.size < 0:
            raise ValueError("size is negative")
        if self.position is not None and (isinstance(self.position, bool) or self.position < 0):
            raise ValueError("position must be a non-negative int")
        if (self.sequence is not None and self.sequence_first is not None
                and self.sequence_first > self.sequence):
            raise ValueError("sequence_first is after sequence")
        if self.action is Action.CLEAR:
            return
        if self.side is Side.NONE:
            raise ValueError(f"{self.action} needs a side")
        if self.price is None and self.position is None:
            raise ValueError(f"{self.action} addresses a level by price or by position")
        if self.action in (Action.INSERT, Action.UPDATE) and self.size is None:
            raise ValueError(f"{self.action} needs a size")
        if self.schema.depth_model is DepthModel.MBO and not self.native_order_id:
            raise ValueError("an MBO event carries the venue's order id")

    @property
    def removes_level(self) -> bool:
        """DELETE, or INSERT/UPDATE with size 0 (the zero-size convention above)."""
        return self.action is Action.DELETE or (
            self.action in (Action.INSERT, Action.UPDATE) and self.size == 0)


@dataclass(frozen=True)
class TradeEvent:
    """One trade print. `aggressor` is None unless the venue said so or it was inferred — and
    `aggressor_source` says which (Coinbase reports the MAKER side, Binance `isBuyerMaker`:
    the adapter converts both to the aggressor and marks it NATIVE).

    `aggressor` names the side that INITIATED the trade (Databento's convention): `Side.BID` = a
    buyer took the offer (buy-initiated), `Side.ASK` = a seller hit the bid (sell-initiated)."""

    instrument_key: str
    price: Decimal
    size: Decimal
    data_state: DataState
    ts: Timestamps
    aggressor: Side | None = None
    aggressor_source: AggressorSource | None = None
    native_trade_id: str | None = None
    sequence: int | None = None

    def __post_init__(self) -> None:
        if not self.instrument_key:
            raise ValueError("instrument_key is required")
        _check_decimal(self.price, "price")
        _check_decimal(self.size, "size")
        if self.price is None or self.size is None:
            raise ValueError("a trade has a price and a size")
        if self.size < 0:
            raise ValueError("size is negative")
        object.__setattr__(self, "data_state", DataState(self.data_state))
        if (self.aggressor is None) != (self.aggressor_source is None):
            raise ValueError("aggressor and aggressor_source are set together or not at all")
        if self.aggressor is not None:
            object.__setattr__(self, "aggressor", Side(self.aggressor))
            object.__setattr__(self, "aggressor_source", AggressorSource(self.aggressor_source))
            if self.aggressor is Side.NONE:
                raise ValueError("an unknown aggressor is None, not Side.NONE")
