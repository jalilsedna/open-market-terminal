"""The SYNTHETIC venue — a labelled test venue that exercises every sequencer path. NOT market data.

Its wire format is deliberately shaped like the real venues in scope, so the generic code is
tested against the same failure modes the adapters in briefs 42/44 will meet:

    {"type": "snapshot", "seq": 1000, "ts": <exchange ns>, "bids": [["4500.00", "12"], ...],
     "asks": [...]}
    {"type": "delta", "U": 1001, "u": 1002, "ts": <exchange ns>, "b": [[price, size], ...],
     "a": [...], "cs": <crc32 of the top 10 levels after this message>}
    {"type": "reset", "reason": "..."}

`U`/`u` is Binance's ranged sequence; `cs` is a Kraken-style CRC32 over the top of book; a size
of "0" removes a level. Every instrument this venue knows has provider `synthetic` and every event
it produces carries `DataState.SYNTHETIC` (or `REPLAY`, when rebuilt from a recording) — so a
fixture can never be mistaken for evidence.

`generate` is deterministic for a seed and keeps its OWN reference book (plain dicts, no code
shared with `marketdata.book`), so tests can compare the engine against an independent answer.
"""

from __future__ import annotations

import random
import zlib
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from marketdata.book import BookView
from marketdata.events import Action, BookEvent, Side, Timestamps
from marketdata.identity import Instrument, MarketType, to_price, to_size
from marketdata.sequencer import Delta, Reset, Snapshot
from marketdata.states import DataState

PROVIDER = "synthetic"
CHECKSUM_LEVELS = 10

SYNTHETIC_FUTURE = Instrument(
    provider=PROVIDER, venue="SYNTH", market_type=MarketType.FUTURE, native_symbol="SYNZ6",
    currency="USD", size_unit="contracts", root="SYN", contract_month="2026-12",
    tick_size=Decimal("0.25"), multiplier=Decimal("50"))


def _fmt(d: Decimal) -> str:
    return format(d.normalize(), "f")


def checksum_levels(bids: list[tuple[Decimal, Decimal]],
                    asks: list[tuple[Decimal, Decimal]]) -> int:
    """CRC32 of `b<price>:<size>;` for the best 10 bids then `a…` for the best 10 asks."""
    text = "".join(f"b{_fmt(p)}:{_fmt(s)};" for p, s in bids[:CHECKSUM_LEVELS]) + \
        "".join(f"a{_fmt(p)}:{_fmt(s)};" for p, s in asks[:CHECKSUM_LEVELS])
    return zlib.crc32(text.encode("ascii"))


class SyntheticRules:
    name = "synthetic"
    sequenced = True
    requires_snapshot = True

    def checksum(self, book: BookView) -> int | None:
        return checksum_levels(book.bids(), book.asks())


def _level_events(instrument: Instrument, side: Side, rows: list, *, schema: str,
                  ts: Timestamps, state: DataState, seq: int | None,
                  snapshot: bool) -> list[BookEvent]:
    out = []
    for price, size in rows:
        out.append(BookEvent(
            instrument_key=instrument.key, schema=schema, action=Action.UPDATE, side=side,
            data_state=state, ts=ts, price=to_price(price, instrument.tick_size),
            size=to_size(size), sequence=seq, is_snapshot=snapshot))
    return out


def normalize(raw: Mapping[str, Any], *, instrument: Instrument = SYNTHETIC_FUTURE,
              recv_ns: int | None = None,
              data_state: DataState = DataState.SYNTHETIC) -> Snapshot | Delta | Reset:
    """The synthetic venue's adapter: one raw message → one sequencer input.

    Raises `ValueError` on a malformed message (unknown type, missing field, off-tick price) —
    the caller counts it and never guesses."""
    kind = raw.get("type")
    if kind == "reset":
        return Reset(reason=str(raw.get("reason", "venue reset")), recv_ns=recv_ns)
    ts = Timestamps(exchange_ts_ns=raw.get("ts"), local_recv_ts_ns=recv_ns)
    try:
        if kind == "snapshot":
            seq = int(raw["seq"])
            evs = (_level_events(instrument, Side.BID, raw["bids"], schema="mbp-10", ts=ts,
                                 state=data_state, seq=seq, snapshot=True)
                   + _level_events(instrument, Side.ASK, raw["asks"], schema="mbp-10", ts=ts,
                                   state=data_state, seq=seq, snapshot=True))
            return Snapshot(events=tuple(evs), sequence=seq, recv_ns=recv_ns)
        if kind == "delta":
            first, last = int(raw["U"]), int(raw["u"])
            evs = (_level_events(instrument, Side.BID, raw.get("b", []), schema="mbp-10", ts=ts,
                                 state=data_state, seq=last, snapshot=False)
                   + _level_events(instrument, Side.ASK, raw.get("a", []), schema="mbp-10",
                                   ts=ts, state=data_state, seq=last, snapshot=False))
            cs = raw.get("cs")
            return Delta(events=tuple(evs), sequence=last, sequence_first=first,
                         checksum=None if cs is None else int(cs), recv_ns=recv_ns)
    except (KeyError, TypeError) as exc:
        raise ValueError(f"malformed synthetic {kind} message: missing {exc}") from exc
    raise ValueError(f"unknown synthetic message type {kind!r}")


def generate(n_deltas: int, *, seed: int = 7, start_seq: int = 1000, levels: int = 10,
             mid: str = "4500.00", tick: str = "0.25", start_ts_ns: int = 1_760_000_000_000_000_000,
             step_ns: int = 1_000_000) -> tuple[list[dict], list[str]]:
    """A snapshot then `n_deltas` deltas, plus the independent reference digest after each.

    Returns `(messages, reference)`, where `reference[i]` is the expected CRC32-style text digest
    (`checksum_levels` input) of the FULL book after message i — computed from plain dicts here,
    never from `marketdata.book`.
    """
    rnd = random.Random(seed)
    t, m = Decimal(tick), Decimal(mid)
    bids = {m - t * i: Decimal(rnd.randint(1, 40)) for i in range(1, levels + 1)}
    asks = {m + t * i: Decimal(rnd.randint(1, 40)) for i in range(1, levels + 1)}

    def full_text() -> str:
        b = sorted(bids.items(), reverse=True)
        a = sorted(asks.items())
        return "".join(f"b{_fmt(p)}:{_fmt(s)};" for p, s in b) + \
            "".join(f"a{_fmt(p)}:{_fmt(s)};" for p, s in a)

    def crc() -> int:
        b = sorted(bids.items(), reverse=True)
        a = sorted(asks.items())
        return checksum_levels(b, a)

    seq, ts = start_seq, start_ts_ns
    msgs = [{"type": "snapshot", "seq": seq, "ts": ts,
             "bids": [[_fmt(p), _fmt(s)] for p, s in sorted(bids.items(), reverse=True)],
             "asks": [[_fmt(p), _fmt(s)] for p, s in sorted(asks.items())]}]
    ref = [full_text()]
    for _ in range(n_deltas):
        span = rnd.randint(1, 3)                     # ids this message covers (U..u)
        first, seq = seq + 1, seq + span
        ts += step_ns
        changes: dict[str, list[list[str]]] = {"b": [], "a": []}
        for _c in range(rnd.randint(1, 4)):
            side = rnd.choice("ba")
            book = bids if side == "b" else asks
            best_bid = max(bids) if bids else m
            best_ask = min(asks) if asks else m + t
            if side == "b":
                price = best_ask - t * rnd.randint(1, levels + 2)
            else:
                price = best_bid + t * rnd.randint(1, levels + 2)
            size = Decimal(rnd.choice([0, 0] + list(range(1, 60))))
            if size == 0:
                book.pop(price, None)
            else:
                book[price] = size
            changes[side].append([_fmt(price), _fmt(size)])
        msgs.append({"type": "delta", "U": first, "u": seq, "ts": ts, "b": changes["b"],
                     "a": changes["a"], "cs": crc()})
        ref.append(full_text())
    return msgs, ref
