"""TickStream → canonical feed records: timestamps and root/expiry identity (brief 69 T1).

Pure and offline, like `frames.py` beside it: it takes `frames.py`'s parsed results and the `/symbols`
declarations a caller already holds, and returns typed records. No socket, key, clock or state. ONE
consumer: the shared feed runtime (`dataservices/tickstream_runtime.py`).
`tests/test_tickstream_canonical.py` pins that it is the only importer. Brief 65 S1 owns the
contract decision (`marketdata/contract_identity.py`) and 65 S2 the freshness rule; this module only
maps TickStream's facts INTO those contracts and decides neither.

What it guarantees, each failing closed:

* **Three objects stay three.** A trade print, a bid/ask quote and a full-book snapshot are separate
  record types; none is derived from another.
* **Two clocks, never merged.** `event_at` is the vendor's time AS SENT, with its unit: the stream and
  REST stamp whole SECONDS, tick rows MICROSECONDS (`/docs/streaming`, `/docs/historical`). Seconds are
  never presented as finer than a second. `received_at_ns` is this process's receipt time, given by the
  caller; None when the caller did not measure it. Neither is filled from the other.
* **A root is not a contract.** The stream's `symbol` is a ROOT. A record names an exact contract only
  under the `/symbols` declarations (`contract` + `contractSince`) the caller had observed by receipt,
  in force at the record's own second, and only when they agree (`identity_at`'s six rules): the newest
  observation unreadable → `unverified`; conflicting declarations or the roll second itself →
  `ambiguous`; before every declaration → `unknown`. Only `declared` carries a contract, "declared" is
  the vendor's claim (not a verified identity — `IdentityStatus` is 65 S1's), and a record newer than the
  last observation says so (`reconfirmed` False): a roll the caller has not yet seen is not ruled out.
* **No mixed-expiry series.** `single_contract(records)` is true only when every record is declared
  under the same contract; a tape, CVD, book or cache built across two contracts must not be.

`delay_class` is not carried on a vendor frame and is never guessed here: it is None unless the CALLER
passes one (`trade` / `book` `delay_class=`). The caller is the feed runtime
(`dataservices/tickstream_runtime.py`), which passes `realtime` only when the operator declared the
account's entitlement AND this root's own frames on this connection measured realtime, else None.
`data_state` is the caller's (`marketdata.states.DataState`).
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from decimal import Decimal
from enum import StrEnum

from marketdata.contract_identity import SelectionPolicy
from marketdata.events import AggressorSource, Side, Timestamps, TradeEvent
from marketdata.states import DataState

PROVIDER = "tickstream"
#: Version of these record shapes. Bumped on any change a recording or a shadow row depends on.
SCHEMA_VERSION = 1
#: The only selection rule TickStream evidence can support: the vendor names its front contract.
SELECTION_POLICY = SelectionPolicy.VENDOR_DECLARED_FRONT

_NS_PER = {"s": 1_000_000_000, "us": 1_000}


class TimeUnit(StrEnum):
    SECONDS = "s"
    MICROSECONDS = "us"


class EpochStatus(StrEnum):
    DECLARED = "declared"      # under a readable declaration in force at the record's second
    AMBIGUOUS = "ambiguous"    # in the second a new declaration took effect: not assignable
    UNKNOWN = "unknown"        # before every declaration seen by receipt time
    UNVERIFIED = "unverified"  # no readable declaration for this root (contract or since missing)


@dataclass(frozen=True)
class VendorTime:
    """A vendor timestamp exactly as sent, with its unit. `ns` is an exact integer conversion for the
    shared event types; it adds no precision the value did not have (`unit` says how much it has)."""

    value: int
    unit: TimeUnit

    def __post_init__(self) -> None:
        object.__setattr__(self, "unit", TimeUnit(self.unit))
        if isinstance(self.value, bool) or not isinstance(self.value, int) or self.value < 0:
            raise ValueError("a vendor time is a non-negative integer")

    @property
    def ns(self) -> int:
        return self.value * _NS_PER[str(self.unit)]

    @property
    def second(self) -> int:
        return self.value if self.unit is TimeUnit.SECONDS else self.value // 1_000_000


@dataclass(frozen=True)
class ContractEpoch:
    """One `/symbols` declaration for a root, as `frames.parse_symbol_ref` read it, and when the caller
    observed it (Unix seconds, the caller's clock)."""

    root: str
    contract: str | None
    since_s: int | None
    observed_at_s: int

    @property
    def readable(self) -> bool:
        return bool(self.contract) and self.since_s is not None

    @classmethod
    def from_symbol_ref(cls, ref: object, *, observed_at_s: int) -> ContractEpoch | None:
        """A `parse_symbol_ref` result → an epoch, or None for a rejected row."""
        if not isinstance(ref, dict) or ref.get("kind") != "symbol_ref":
            return None
        return cls(root=ref["symbol"], contract=ref.get("contract"),
                   since_s=ref.get("contract_since_s"), observed_at_s=observed_at_s)


@dataclass(frozen=True)
class Identity:
    root: str
    status: EpochStatus
    contract: str | None = None
    epoch_since_s: int | None = None
    #: When the caller last observed the vendor's declarations for this root (the newest observation
    #: known at receipt). A record newer than this is not covered by a confirmation: a roll the caller
    #: has not seen yet cannot be ruled out (`reconfirmed` False, `declaration_not_reconfirmed`).
    confirmed_through_s: int | None = None
    reconfirmed: bool | None = None
    reason: str | None = None
    policy: SelectionPolicy = SELECTION_POLICY

    @property
    def instrument_key(self) -> str:
        """The exact contract when declared; otherwise a key that names the root as UNRESOLVED, so a
        root can never be read as an expiry."""
        return self.contract if self.status is EpochStatus.DECLARED and self.contract \
            else f"{PROVIDER}:{self.root}:unresolved"


def identity_at(root: str, event: VendorTime, epochs: Iterable[ContractEpoch], *,
                received_s: int | None) -> Identity:
    """The contract the caller can prove at `event`'s second, from the declarations seen by `received_s`.

    Rules, in order; the first that applies decides, and each fails closed:

    1. Only declarations for this exact root that were observed by `received_s` count (all of them when
       there is no receipt time). None → UNKNOWN. A micro root is its own root.
    2. The NEWEST observation is what the vendor says now. Unreadable (no contract or no `contractSince`)
       → UNVERIFIED, whatever an older one said (the vendor: null = unverified, fail closed).
    3. Conflicting readable declarations → AMBIGUOUS (`conflicting_declarations`): two contracts with the
       same `since`, or a declaration effective after the newest observation's `since` that names another
       contract (the vendor corrected itself, or published early and reverted; which epoch held is not
       provable). Sticky: it holds for every record while both declarations are in `epochs`, whatever
       the record's second — the caller clears it by dropping the superseded declaration.
    4. The record's second is a declared `since` → AMBIGUOUS (`roll_second`): not assignable.
    5. No declaration took effect before the record's second → UNKNOWN.
    6. Otherwise the latest declaration in force → DECLARED. `confirmed_through_s` is the newest
       observation's time; a record after it is `reconfirmed` False — the contract is what the caller
       knew, not proven current. No threshold is decided here (brief 65 S2 owns freshness). A roll that
       happened and reverted between two observations is not visible in `/symbols` and cannot be
       detected here.

    Equal `observed_at_s` values are ordered by their position in `epochs` (later wins), so pass them in
    observation order — an unordered collection would make the newest observation ambiguous to this
    function."""
    known = [(i, e) for i, e in enumerate(epochs) if e.root == root
             and (received_s is None or e.observed_at_s <= received_s)]
    if not known:
        return Identity(root, EpochStatus.UNKNOWN, reason="no_declaration")
    latest = max(known, key=lambda ie: (ie[1].observed_at_s, ie[0]))[1]
    confirmed = latest.observed_at_s
    if not latest.readable:
        return Identity(root, EpochStatus.UNVERIFIED, confirmed_through_s=confirmed,
                        reason="latest_declaration_unreadable")
    readable = [e for _, e in known if e.readable]
    by_since: dict[int, set[str]] = {}
    for e in readable:
        by_since.setdefault(e.since_s, set()).add(e.contract)
    if any(len(contracts) > 1 for contracts in by_since.values()) or any(
            e.since_s > latest.since_s and e.contract != latest.contract for e in readable):
        return Identity(root, EpochStatus.AMBIGUOUS, confirmed_through_s=confirmed,
                        reason="conflicting_declarations")
    second = event.second
    if second in by_since:
        return Identity(root, EpochStatus.AMBIGUOUS, confirmed_through_s=confirmed, reason="roll_second")
    in_force = [since for since in by_since if since < second]
    if not in_force:
        return Identity(root, EpochStatus.UNKNOWN, confirmed_through_s=confirmed,
                        reason="before_every_declaration")
    since = max(in_force)
    [contract] = by_since[since]
    return Identity(root, EpochStatus.DECLARED, contract=contract, epoch_since_s=since,
                    confirmed_through_s=confirmed, reconfirmed=second <= confirmed)


@dataclass(frozen=True)
class FeedMeta:
    identity: Identity
    event_at: VendorTime
    received_at_ns: int | None
    connection_generation: int | None = None
    venue: str | None = None
    vendor_symbol: str | None = None
    quality: frozenset[str] = field(default_factory=frozenset)
    delay_class: str | None = None          # not on a vendor frame; only the caller's measured class
    provider: str = PROVIDER
    schema_version: int = SCHEMA_VERSION

    @property
    def data_through_s(self) -> int:
        """The second this record's data runs through: its own event second, at the unit's resolution.
        A series' data-through belongs to whatever aggregates records (a later unit), not to one record."""
        return self.event_at.second

    def to_dict(self) -> dict:
        i = self.identity
        return {"provider": self.provider, "schema_version": self.schema_version,
                "root": i.root, "vendor_symbol": self.vendor_symbol, "venue": self.venue,
                "contract": i.contract, "identity": str(i.status), "selection_policy": str(i.policy),
                "epoch_since_s": i.epoch_since_s, "instrument_key": i.instrument_key,
                "confirmed_through_s": i.confirmed_through_s, "reconfirmed": i.reconfirmed,
                "identity_reason": i.reason, "data_through_s": self.data_through_s,
                "event_at": self.event_at.value, "event_at_unit": str(self.event_at.unit),
                "received_at_ns": self.received_at_ns,
                "connection_generation": self.connection_generation,
                "delay_class": self.delay_class, "quality": sorted(self.quality)}


@dataclass(frozen=True)
class TradeRecord:
    meta: FeedMeta
    price: Decimal
    size: Decimal
    aggressor: Side | None                  # BID = buy-initiated, ASK = sell-initiated, None = unknown

    def to_event(self, *, data_state: DataState) -> TradeEvent:
        """The shared `marketdata.events.TradeEvent`. The vendor's stamp is exchange time (the docs);
        `data_state` is the caller's — this module cannot see an entitlement.

        What the event cannot carry stays on this record: `exchange_ts_ns` has the resolution of
        `meta.event_at.unit` (whole seconds on the stream, so a receipt-minus-exchange difference is only
        good to a second and same-second prints tie), and `meta.quality` / the identity fields are not
        on a `TradeEvent`. A consumer that needs them keeps the record, not only the event."""
        return TradeEvent(instrument_key=self.meta.identity.instrument_key, price=self.price,
                          size=self.size, data_state=data_state,
                          ts=Timestamps(exchange_ts_ns=self.meta.event_at.ns,
                                        local_recv_ts_ns=self.meta.received_at_ns),
                          aggressor=self.aggressor,
                          aggressor_source=AggressorSource.NATIVE if self.aggressor else None)


@dataclass(frozen=True)
class QuoteRecord:
    meta: FeedMeta                          # event_at = `quote_ts`
    bid: Decimal
    ask: Decimal


@dataclass(frozen=True)
class BookSnapshotRecord:
    meta: FeedMeta
    bids: tuple[tuple[Decimal, Decimal], ...]
    asks: tuple[tuple[Decimal, Decimal], ...]
    imbalance: Decimal | None


_AGGRESSOR = {"buy": Side.BID, "sell": Side.ASK}


def _quality(parsed_flags: object, identity: Identity, received_at_ns: int | None) -> frozenset[str]:
    """Stable quality vocabulary: the parser's flags (`future_ts`, `crossed_or_locked`, …), plus
    `contract_<status>` when not declared, the identity's reason, `declaration_not_reconfirmed`, and
    `no_receipt_time`."""
    q = set(parsed_flags) if isinstance(parsed_flags, (set, frozenset)) else set()
    if identity.status is not EpochStatus.DECLARED:
        q.add(f"contract_{identity.status}")
    if identity.reason:
        q.add(identity.reason)
    if identity.reconfirmed is False:
        q.add("declaration_not_reconfirmed")
    if received_at_ns is None:
        q.add("no_receipt_time")
    return frozenset(q)


def _meta(root: str, event: VendorTime, epochs, received_at_ns, flags, **extra) -> FeedMeta:
    received_s = None if received_at_ns is None else received_at_ns // 1_000_000_000
    ident = identity_at(root, event, epochs, received_s=received_s)
    return FeedMeta(identity=ident, event_at=event, received_at_ns=received_at_ns,
                    vendor_symbol=root, quality=_quality(flags, ident, received_at_ns), **extra)


def trade(parsed: object, *, epochs: Iterable[ContractEpoch], received_at_ns: int | None,
          connection_generation: int | None = None,
          delay_class: str | None = None) -> TradeRecord | None:
    """A `parse_ws_frame` `trade` result → a record; None for any other kind."""
    if not isinstance(parsed, dict) or parsed.get("kind") != "trade":
        return None
    meta = _meta(parsed["symbol"], VendorTime(parsed["ts_s"], TimeUnit.SECONDS), list(epochs),
                 received_at_ns, parsed.get("flags"), venue=parsed.get("exch"),
                 connection_generation=connection_generation, delay_class=delay_class)
    return TradeRecord(meta, parsed["price"], parsed["size"], _AGGRESSOR.get(parsed.get("side")))


def tick_row_trades(page: object, *, root: str, epochs: Iterable[ContractEpoch],
                    received_at_ns: int | None) -> list[TradeRecord]:
    """A `parse_ticks_page` result's rows → records stamped in MICROSECONDS, as the rows are."""
    if not isinstance(page, dict) or page.get("kind") != "ticks_page":
        return []
    epochs = list(epochs)
    out = []
    for row in page.get("rows") or []:
        meta = _meta(root, VendorTime(row["ts_us"], TimeUnit.MICROSECONDS), epochs, received_at_ns,
                     row.get("flags"))
        out.append(TradeRecord(meta, row["price"], row["size"], _AGGRESSOR.get(row.get("side"))))
    return out


def book(parsed: object, *, epochs: Iterable[ContractEpoch], received_at_ns: int | None,
         connection_generation: int | None = None,
         delay_class: str | None = None) -> BookSnapshotRecord | None:
    """A `parse_ws_frame` `book` result (a FULL snapshot, not a delta) → a record; None otherwise."""
    if not isinstance(parsed, dict) or parsed.get("kind") != "book":
        return None
    meta = _meta(parsed["symbol"], VendorTime(parsed["ts_s"], TimeUnit.SECONDS), list(epochs),
                 received_at_ns, parsed.get("flags"), connection_generation=connection_generation,
                 delay_class=delay_class)
    return BookSnapshotRecord(meta, parsed["bids"], parsed["asks"], parsed.get("imbalance"))


def quote(parsed: object, *, epochs: Iterable[ContractEpoch],
          received_at_ns: int | None) -> QuoteRecord | None:
    """A `parse_quote` result → the bid/ask record at `quote_ts`; None when there is no quote half
    (a last price is not a quote, and no bid or ask is filled from it)."""
    if not isinstance(parsed, dict) or parsed.get("kind") != "quote" or parsed.get("bid") is None:
        return None
    meta = _meta(parsed["symbol"], VendorTime(parsed["quote_ts_s"], TimeUnit.SECONDS), list(epochs),
                 received_at_ns, parsed.get("flags"))
    return QuoteRecord(meta, parsed["bid"], parsed["ask"])


def single_contract(records: Iterable[TradeRecord | QuoteRecord | BookSnapshotRecord]) -> bool:
    """True only when every record is DECLARED under one and the same contract — the precondition for a
    tape, CVD, book or cache built from them. Empty input is not a contract: False. It does NOT look at
    `reconfirmed`: whether an unconfirmed declaration may feed a series is the consumer's policy (T6)."""
    contracts = set()
    for r in records:
        ident = r.meta.identity
        if ident.status is not EpochStatus.DECLARED:
            return False
        contracts.add(ident.contract)
    return len(contracts) == 1
