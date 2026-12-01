"""TickStream tick-built candles to the closed-candle contract (brief 69 T4) — no I/O.

Pure: no clock, socket, provider call or setting. Its one consumer is the owner's bar read
(`services/tickstream_feed.verified_bars`, MAR-230, owner decision 2026-11-23): `build_tail_candles`
gives the live forming candle on the chart, display only (`tests/test_tickstream_candles.py`). It turns TickStream canonical trade records (`providers/tickstream/canonical.py`,
read by shape, not imported) into `marketdata/candles.py` candles and decides NOTHING the S3
contract already decides: windows, the CME trading day, statuses and closure all come from there.

🔑 The rules:
  * **Event time only.** A print's time is the vendor's `event_at` as sent: whole seconds on the
    stream (× 1,000,000 to the contract's `ts_us`, so same-second prints tie and keep input order),
    microseconds on REST rows. Receipt time never places a print and never closes a candle. A print
    whose event second is ahead of the caller's clock is rejected as `future_event_time`, counted —
    no clock-skew tolerance (owner decision 2026-10-28, brief 65 S2). The caller's clock is whole
    seconds, so a microsecond row inside the current second passes.
  * **A contract only when declared.** A record whose identity is not `declared` reaches the
    contract with no contract (`identity_unknown`); prints of two contracts in one window are
    `roll_partial` (S3). A declared print the vendor had not re-confirmed by receipt
    (`reconfirmed` False → `declaration_not_reconfirmed`) is COUNTED on its candle, and a candle
    holding one is not usable whatever its status — a roll the caller had not yet seen is not ruled
    out. It is never dropped and never upgraded.
  * **The live tape never closes a candle.** No sequence numbers are documented, so the stream's
    continuity is never proven: `data_through_s` is None and live candles stop at `ended_unproven`.
    Every loss window `FeedState` opened (disconnect, silence, consumer drop, vendor warning,
    upstream change, roll) is passed to the contract as a loss — `lossy` — unless a REST
    reconciliation (`dataservices/tickstream_reconcile.py`, status `reconciled`) covered exactly
    that window — and only a reconcilable kind (disconnect, silence, consumer drop) is ever settled;
    a roll, warning or upstream change in the same hole stays a loss. Then the REST rows REPLACE every live print in its seconds (inclusive); the live
    prints there are dropped and counted, never merged — whole-second live prints cannot be matched
    to microsecond rows (T3). Where reconciled windows overlap, the first one listed owns a second.
  * **Only a REST-proven span can close a candle.** `build_rest_span_candles` reads one span a
    `reconcile_window` call returned. `reconciled` proves every print in seconds
    `from_ts_s`..`to_ts_s` (a row past the end was read), so the contract gets
    `data_through_s = to_ts_s + 1` and a loss reaching up to `from_ts_s - 1` (a window that starts
    before the span is missing its early prints). Anything else proves nothing: every candle is
    `lossy`. A record the build rejected (other than one outside the span or every session) may
    have been any candle's print, so it leaves NO candle of the result usable. Historical REST
    rows carry the identity the caller's `/symbols` epochs give them (`canonical.tick_row_trades`).
  * **No invented history, no substitution.** A window with no print has no candle (absent ≠ quiet).
    Nothing here fetches, back-fills, forward-fills or reads another provider.
  * **Duplicates.** REST pages are de-duplicated by the reconciliation (`frames.merge_tick_pages`);
    identical live prints in one second are legitimate (no trade id is documented) and are kept.
  * **Late data** is placed by its event time at every build: the builder is a pure function of the
    records it is given, so a late print lands in its own window, and a window it reopens shows it.
    A closed candle can only come from a proven span, which a late print cannot be missing.

Layering: `dataservices/` — the standard library and `marketdata/` only.
"""
from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from decimal import Decimal
from typing import Any

from marketdata import bars
from marketdata import candles as contract

PROVIDER = "tickstream"
#: `dataservices/tickstream_state.RECONCILABLE_LOSSES`, restated: this module imports only
#: `marketdata/` (pinned equal in `tests/test_tickstream_candles.py`).
RECONCILABLE_KINDS = frozenset({"disconnect", "silence", "consumer_dropped"})
DECLARED = "declared"
_US = 1_000_000
_UNIT_US = {"s": _US, "us": 1}


def _print_of(record: Any, *, now_s: int, rejected: Counter) -> dict[str, Any] | None:
    """A canonical TradeRecord → the contract's print dict, or None (counted in `rejected`)."""
    try:
        meta = record.meta
        ident = meta.identity
        value, unit = meta.event_at.value, str(meta.event_at.unit)
        price, size = record.price, record.size
        status, reconfirmed = str(ident.status), ident.reconfirmed
        contract_code = ident.contract
        generation = meta.connection_generation
    except AttributeError:
        rejected["malformed_record"] += 1
        return None
    if unit not in _UNIT_US or isinstance(value, bool) or not isinstance(value, int):
        rejected["unreadable_ts"] += 1
        return None
    ts_us = value * _UNIT_US[unit]
    if ts_us // _US > now_s:
        rejected["future_event_time"] += 1
        return None
    declared = status == DECLARED and isinstance(contract_code, str) and bool(contract_code)
    return {"ts_us": ts_us, "price": price, "size": size,
            "contract": contract_code if declared else None,
            "unconfirmed": declared and reconfirmed is not True,
            "unit": unit, "generation": generation}


def _placeable(p: dict[str, Any]) -> bool:
    """The contract's own acceptance test for a print (`candles.build_candles`), so quality counts
    only prints that reached a candle."""
    price, size = p["price"], p["size"]
    return (contract.valid_ts_us(p["ts_us"]) and isinstance(price, Decimal) and isinstance(size, Decimal)
            and price.is_finite() and size.is_finite() and size > 0)


def _prints(records: Iterable[Any], *, now_s: int, rejected: Counter) -> list[dict[str, Any]]:
    out = []
    for r in records:
        p = _print_of(r, now_s=now_s, rejected=rejected)
        if p is not None:
            out.append(p)
    return out


#: Rejections that cannot hide a print from a candle: the print belongs to no candle at all.
_HARMLESS = frozenset({"outside_span", "outside_session", "live_replaced_by_rest",
                       "reconciliation_not_applied"})


def _result(root: str, interval: str, source: str, prints: list[dict[str, Any]], *, now_s: int,
            data_through_s: int | None, losses: list[tuple[int | None, int | None]],
            rejected: Counter, **extra: Any) -> dict[str, Any]:
    built = contract.build_candles(root, prints, interval, now_s=now_s,
                                   data_through_s=data_through_s, losses=losses)
    rejected.update(built["rejected"])
    # A rejected record may have belonged to any candle (an unreadable one names no window), so a
    # proven span with one is not proven whole: no candle of the result is usable.
    lost = sum(n for reason, n in rejected.items() if reason not in _HARMLESS)
    # Per-candle quality, from the same prints the contract placed (its own window and contract).
    quality: dict[tuple[int, str | None], Counter] = {}
    for p in prints:
        if not _placeable(p):
            continue
        window = contract.window_of(p["ts_us"], interval)
        if window is None:
            continue
        q = quality.setdefault((window[0], p["contract"]), Counter())
        q["prints_" + ("rest" if p["unit"] == "us" else "live")] += 1
        if p["unconfirmed"]:
            q["declaration_not_reconfirmed"] += 1
        if p["generation"] is not None:
            q[f"generation_{p['generation']}"] += 1
    out = []
    for c in built["candles"]:
        q = dict(sorted(quality.get((c.start_s, c.contract), Counter()).items()))
        unconfirmed = q.get("declaration_not_reconfirmed", 0)
        usable = c.usable and not unconfirmed and not lost
        if usable:
            why = None
        elif not c.usable:
            why = c.reason
        elif lost:
            why = f"{lost} record(s) of this build were rejected — the prints are not proven whole"
        else:
            why = (f"{unconfirmed} print(s) under a declaration not re-confirmed by receipt — a roll "
                   "not yet seen is not ruled out")
        out.append({"candle": c, "quality": q, "usable": usable, "why_not_usable": why})
    return {"provider": PROVIDER, "root": root, "interval": interval, "source": source,
            "now_s": now_s, "data_through_s": data_through_s, "losses": losses,
            "candles": out, "rejected": dict(sorted(rejected.items())), **extra}


def build_live_candles(root: str, records: Iterable[Any], interval: str, *, now_s: int,
                       loss_windows: Iterable[dict[str, Any]] = (),
                       reconciliations: Iterable[dict[str, Any]] = ()) -> dict[str, Any]:
    """Candles of `root` from the live stream's trade records.

    `loss_windows`: `FeedState.losses[root]` entries (`from_ts_s`, `to_ts_s`, inclusive vendor
    seconds; None = unknown / still open). `reconciliations`: `reconcile_window` results for this
    root, each with `records` — its `rows` as canonical TradeRecords (the caller maps them with
    `canonical.tick_row_trades`, which assigns their identity). Only status `reconciled` replaces
    anything. `data_through_s` is always None: the live tape proves no continuity."""
    rejected: Counter[str] = Counter()
    settled: list[tuple[int, int]] = []
    rest_prints: list[dict[str, Any]] = []
    owned: set[int] = set()
    for rec in reconciliations:
        if rec.get("status") != "reconciled" or rec.get("root", root) != root:
            rejected["reconciliation_not_applied"] += 1
            continue
        lo, hi = rec.get("from_ts_s"), rec.get("to_ts_s")
        if not all(isinstance(v, int) and not isinstance(v, bool) for v in (lo, hi)) or lo > hi:
            rejected["unreadable_reconciliation"] += 1
            continue
        settled.append((lo, hi))
        new_seconds = set(range(lo, hi + 1)) - owned
        for p in _prints(rec.get("records") or (), now_s=now_s, rejected=rejected):
            if p["ts_us"] // _US in new_seconds:
                rest_prints.append(p)
        owned |= new_seconds
    live = []
    for p in _prints(records, now_s=now_s, rejected=rejected):
        if p["ts_us"] // _US in owned:
            rejected["live_replaced_by_rest"] += 1
        else:
            live.append(p)
    losses: list[tuple[int | None, int | None]] = []
    for w in loss_windows:
        bounds = (w.get("from_ts_s"), w.get("to_ts_s"))
        # Only a window REST can fill is settled by REST: a roll, a vendor warning or an upstream
        # change in the same hole carries the same bounds and stays a loss (FeedState closes every
        # open window at the same first print).
        if (w.get("reconcilable") is True and w.get("kind") in RECONCILABLE_KINDS
                and bounds in settled):
            continue
        losses.append(bounds)
    return _result(root, interval, "tickstream_live", live + rest_prints, now_s=now_s,
                   data_through_s=None, losses=losses, rejected=rejected,
                   continuity="unproven (no sequence numbers are documented)",
                   reconciled_windows=settled)


def build_rest_span_candles(root: str, span: dict[str, Any], interval: str, *,
                            now_s: int) -> dict[str, Any]:
    """Candles of `root` from ONE REST span (`reconcile_window`'s result plus `records`, its rows as
    canonical TradeRecords). Only a `reconciled` span proves continuity, and only inside itself."""
    rejected: Counter[str] = Counter()
    lo, hi = span.get("from_ts_s"), span.get("to_ts_s")
    bounded = all(isinstance(v, int) and not isinstance(v, bool) for v in (lo, hi)) and lo <= hi
    prints = []
    for p in _prints(span.get("records") or (), now_s=now_s, rejected=rejected):
        if bounded and not lo <= p["ts_us"] // _US <= hi:
            rejected["outside_span"] += 1
        else:
            prints.append(p)
    if span.get("status") == "reconciled" and bounded and span.get("root", root) == root:
        data_through_s: int | None = hi + 1
        losses: list[tuple[int | None, int | None]] = [(None, lo - 1)]
        continuity = "proven inside the span"
    else:
        data_through_s, losses = None, [(None, None)]
        continuity = f"not proven ({span.get('reason') or 'span not reconciled'})"
    return _result(root, interval, "tickstream_rest", prints, now_s=now_s,
                   data_through_s=data_through_s, losses=losses, rejected=rejected,
                   continuity=continuity, span=(lo, hi), span_status=span.get("status"))


def build_tail_candles(root: str, prints: Iterable[dict[str, Any]], interval: str, *, now_s: int,
                       from_s: int | None, contract_code: str) -> dict[str, Any]:
    """Display candles of `root` from the live tail that `Runtime.flow_window` returns (MAR-230).

    The tail holds every print of one connection and one declared contract from `from_s` to now.
    Each print is a dict with `ts_s` (a whole vendor second), `price`, `size` and `side`. A candle
    that starts before `from_s` misses its early prints, so the loss `(None, from_s - 1)` makes it
    `lossy` when it has ended. The live tape proves no continuity: no candle is `closed`, and none
    is usable. `flows` gives the buy and sell volume of each window start, from the vendor's side.

    The bars come from the one bar builder (`marketdata.bars.fold`, MAR-304 step 2). The checks
    of `candles.build_candles` run first, so `fold` gets only sized, finite trades."""
    rejected: Counter[str] = Counter()
    events: list[bars.Event] = []
    for p in prints:
        ts_s = p.get("ts_s")
        if isinstance(ts_s, bool) or not isinstance(ts_s, int):
            rejected["unreadable_ts"] += 1
            continue
        if ts_s > now_s:
            rejected["future_event_time"] += 1
            continue
        ts_us, price, size = ts_s * _US, p.get("price"), p.get("size")
        # The checks of `candles.build_candles`, in its order and with its reasons.
        if not contract.valid_ts_us(ts_us):
            rejected["unreadable_ts"] += 1
            continue
        if not isinstance(price, Decimal) or not isinstance(size, Decimal) or not price.is_finite() \
                or not size.is_finite():
            rejected["not_decimal"] += 1
            continue
        if size <= 0:
            rejected["non_positive_size"] += 1
            continue
        events.append(bars.Event(symbol=root, ts_us=ts_us, price=price, size=size,
                                 side=p.get("side"), contract=contract_code))
    if interval != contract.DAILY and interval not in contract.INTERVAL_S:
        raise ValueError(f"unknown interval {interval!r}")
    folded, counted = bars.fold(events, interval, window_fn=_tail_window, market="futures",
                                source="tickstream_live", sides=True)
    rejected.update(counted)
    losses = [] if from_s is None else [(None, from_s - 1)]
    contracts: Counter[int] = Counter(b.start_s for b in folded)
    candles: list[contract.Candle] = []
    flows: dict[int, tuple[Decimal, Decimal]] = {}
    for b in folded:
        status, reason = contract.candle_status(b.start_s, b.end_s, now_s=now_s,
                                                data_through_s=None, losses=losses)
        # The contract rules of `candles.build_candles`, applied the same way.
        if status != "forming":
            if contracts[b.start_s] > 1:
                status, reason = "roll_partial", "prints of more than one contract fall in this window"
            elif b.contract is None:
                status, reason = "identity_unknown", "no declared contract on the prints"
        # `Decimal(0) +` gives the same Decimal spelling (exponent) as the old sums from zero.
        candles.append(contract.Candle(
            root=root, contract=b.contract, interval=interval, start_s=b.start_s, end_s=b.end_s,
            open=b.open, high=b.high, low=b.low, close=b.close, volume=Decimal(0) + b.volume,
            trades=b.trades, first_ts_us=b.first_ts_us, last_ts_us=b.last_ts_us, status=status,
            reason=reason))
        buy, sell = flows.get(b.start_s, (Decimal(0), Decimal(0)))
        flows[b.start_s] = (buy + b.buy_volume, sell + b.sell_volume)
    return {"provider": PROVIDER, "root": root, "interval": interval, "source": "tickstream_live",
            "now_s": now_s, "from_s": from_s, "candles": candles,
            "flows": flows, "rejected": dict(sorted(rejected.items())),
            "continuity": "unproven (no sequence numbers are documented)"}


def _tail_window(ts_s: int, interval: str) -> tuple[int, int] | None:
    """The `bars.fold` window rule: the candle contract's own window of a whole second."""
    return contract.window_of(ts_s * _US, interval)


def usable_candles(result: dict[str, Any]) -> list[contract.Candle]:
    """The candles a model, structure or forecast may consume: `closed` AND every print declared
    and re-confirmed. Everything else is display or diagnosis only."""
    return [e["candle"] for e in result["candles"] if e["usable"]]

