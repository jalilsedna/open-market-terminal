"""Futures contract quote facade — brief 65 S4 (always `on` since MAR-190; `on` serves, brief 69 T6).

The contract quote / BBO row of `docs/data-upgrade/acceptance-matrix.md` §1.4 is **unavailable**: the
entry plan's futures fallback (`dataservices.quotes.latest_bar`) answers None (`dataservices/quotes.py`). This
module is the one place a TickStream contract quote is built: the newest full book snapshot a
publisher applied (`providers/tickstream/canonical.py` `BookSnapshotRecord`), its touch as bid / ask,
classified by brief 65 S2's event-time rule (`marketdata/event_freshness.py`). Only `serve`, with the
mode `on`, returns a quote to a caller, and only a `live` one from the shared feed.

## Mode

The facade is always `on` (MAR-190 group 2 removed the switch `futures_live_quotes`, box value `on`).
Publishers publish their newest book and connection state. A read with no owner only RECORDS what the
facade would serve (the shadow record). `serve` returns the shared feed's quote to the caller when, and
only when, its freshness is `live`.

## The quote and its freshness

* **Source (publisher):** `feed` — the shared feed runtime (`dataservices/tickstream_runtime.py`,
  every configured root). It is the only publisher since the NQ collector was removed (MAR-230).
  `serve` and the shadow record read it. No socket, key or provider read here. A root nobody
  published is `no book published for this root`.
* **Price:** the snapshot's `bids[0]` / `asks[0]` — the only quote evidence a frame carries
  (`dataservices/tickstream_state.py`). A last trade is never a quote.
* **Freshness:** S2's rule, with the owner's book window `BOOK_LIVE_WINDOW_S` as the threshold, the
  CALLER's session state (this layer cannot read `services/session_clock`), the record's own delay
  class (set by the feed runtime from the operator's entitlement declaration AND the root's own
  measured frames; None otherwise, so never `live` on a guess), the record's declared contract, and
  these faults: `disconnected` (the publishing connection ended), `stale_buffer` (the book is from an
  earlier connection generation), `empty_book`, and every quality flag the canonical record carries
  (`future_ts`, `crossed_or_locked`, `contract_<status>`, …), fail closed.
* **Declaration re-confirmation** (the cause of `declaration_not_reconfirmed` on every live row): a
  live record is always newer than the newest `/symbols` read, so at receipt it can never be
  re-confirmed after the fact. A quote accepts it when that read is at most `RECONFIRM_MAX_AGE_S`
  older than the record's vendor second; the feed runtime re-reads `/symbols` every `SYMBOLS_POLL_S`,
  so a roll the runtime has not yet seen is bounded by that age. An older read keeps the fault. A
  roll that a read shows drops the published book (`drop_book`).
* **Clock lead:** an event time ahead of the caller's clock is S2's `future_event_time` — no tolerance
  is chosen here.

The report is shown on the owner-only status routes. `services/entry.py`, `services/futures_price.py`
and `services/actionability.py` (the Act-now board, owner decision 2026-11-20) ask `serve` for a quote.
Records follow `dataservices/futures_identity.py`'s convention — the newest row per (consumer, root), a
bounded log of rows whose state CHANGED, a tally — in process: a restart forgets them.
"""

from __future__ import annotations

import logging
import re
import threading
import time
from collections import Counter, deque
from decimal import Decimal
from typing import Any

from dataservices.tickstream_state import BOOK_LIVE_WINDOW_S
from marketdata import event_freshness

_log = logging.getLogger(__name__)

SOURCE = "tickstream"
SHADOW_ROWS = 200
_LATEST_MAX = 500
_FLAG = re.compile(r"[a-z][a-z0-9_]*")
NO_BOOK = "no book published for this root"
PUBLISHERS = ("feed",)
#: The feed runtime's `/symbols` cadence (`dataservices/tickstream_runtime.py` reads this value).
SYMBOLS_POLL_S = 30
#: A quote's declaration may be at most this much older than its vendor second (two polls and a
#: margin). It is ACCEPTED risk, bounded: frames carry only the root, so for up to this long after a
#: vendor roll the runtime has not yet seen, a quote can carry the old contract's label on the new
#: contract's price. One failed read still passes; reads failing for longer stop every quote.
RECONFIRM_MAX_AGE_S = 2 * SYMBOLS_POLL_S + 15
RECONFIRM_FLAG = "declaration_not_reconfirmed"

_lock = threading.Lock()
_books: dict[tuple[str, str], Any] = {}              # (publisher, root) → newest BookSnapshotRecord
_connections: dict[tuple[str, str], tuple[bool, int | None]] = {}  # → (connected, generation)
_latest: dict[tuple[str, str], dict] = {}
_changes: deque[dict] = deque(maxlen=SHADOW_ROWS)
_tally: Counter[tuple[str, str]] = Counter()
_reasons: Counter[str] = Counter()


def mode() -> tuple[str, str | None]:
    """(effective mode, note). Always `on`: MAR-190 group 2 removed the switch `futures_live_quotes`."""
    return "on", None


def _root(symbol: str | None) -> str:
    r = (symbol or "").strip().upper()
    return r[:-2] if r.endswith("=F") else r


def _dec(value: object) -> str | None:
    return format(value.normalize(), "f") if isinstance(value, Decimal) else None


def _publisher(name: str) -> str:
    if name not in PUBLISHERS:
        raise ValueError(f"unknown publisher {name!r}")
    return name


# --- publishing (the feed runtime) ------------------------------------------------------------- #

def publish_book(root: str, record: Any, *, publisher: str = "feed") -> None:
    """The newest full book snapshot the publisher RECEIVED for this root — a repeated vendor
    second included, exactly as the publisher replaces its own book."""
    key = (_publisher(publisher), _root(root))
    if record is None:
        return
    with _lock:
        _books[key] = record


def publish_connection(root: str, *, connected: bool, generation: int | None,
                       publisher: str = "feed") -> None:
    """The publisher's connection state: a new generation at START/RECONNECT, `connected` False at a
    disconnect or the run's end. A new connection drops the published book — a book never survives a
    connection, and generations restart at 1 with each run, so a matching number alone cannot prove
    the book is this run's."""
    key = (_publisher(publisher), _root(root))
    with _lock:
        _connections[key] = (bool(connected), generation)
        if connected:
            _books.pop(key, None)


def drop_book(root: str, *, publisher: str) -> None:
    """The publisher saw the root's declared contract change: a book never spans two contracts."""
    key = (_publisher(publisher), _root(root))
    with _lock:
        _books.pop(key, None)


# --- the facade ---------------------------------------------------------------------------------- #

def _reconfirmation(meta: Any, faults: set[str]) -> dict[str, Any] | None:
    """Apply the re-confirmation rule (module docstring) to `faults`, in place; return what it read."""
    if RECONFIRM_FLAG not in faults:
        return None
    confirmed = meta.identity.confirmed_through_s
    lag = None if confirmed is None else meta.event_at.second - confirmed
    accepted = lag is not None and 0 <= lag <= RECONFIRM_MAX_AGE_S
    if accepted:
        faults.discard(RECONFIRM_FLAG)
    return {"confirmed_through_s": confirmed, "declaration_age_s": lag,
            "max_age_s": RECONFIRM_MAX_AGE_S, "accepted": accepted}


def quote_from_record(record: Any, *, now_ns: int, connected: bool, generation: int | None,
                      session_open: bool | None) -> dict[str, Any]:
    """One canonical book record → the contract quote this facade would serve, with S2 freshness.
    Pure: every input is passed in. None → a clean negative, never a fake quote."""
    if record is None:
        return {"ok": False, "source": SOURCE, "reason": NO_BOOK}
    meta = record.meta
    ident = meta.identity
    declared = str(ident.status) == "declared"
    faults = {f if isinstance(f, str) and _FLAG.fullmatch(f) else "unrecognized_quality_flag"
              for f in meta.quality}
    reconfirmation = _reconfirmation(meta, faults)
    if not connected:
        faults.add("disconnected")
    if meta.connection_generation != generation:
        faults.add("stale_buffer")
    bid = record.bids[0][0] if record.bids else None
    ask = record.asks[0][0] if record.asks else None
    if bid is None or ask is None:
        faults.add("empty_book")
    fresh = event_freshness.classify(
        event_ns=meta.event_at.ns, now_ns=now_ns, threshold_s=BOOK_LIVE_WINDOW_S,
        session_open=session_open, delay_class=meta.delay_class, identity_declared=declared,
        faults=sorted(faults))
    return {"ok": True, "source": SOURCE, "root": ident.root,
            "contract": ident.contract if declared else None, "identity": str(ident.status),
            "bid": _dec(bid), "ask": _dec(ask), "event_ns": meta.event_at.ns,
            "received_at_ns": meta.received_at_ns, "threshold_s": BOOK_LIVE_WINDOW_S,
            "delay_class": meta.delay_class, "reconfirmation": reconfirmation,
            "freshness": fresh.as_dict()}


def _quote(publisher: str, root: str, *, now_ns: int, session_open: bool | None) -> dict[str, Any]:
    with _lock:
        record = _books.get((publisher, root))
        connected, generation = _connections.get((publisher, root), (False, None))
    return quote_from_record(record, now_ns=now_ns, connected=connected, generation=generation,
                             session_open=session_open)


# --- shadow observation and serving (the entry plan's live-price read) --------------------------- #

def observe(consumer: str, symbol: str | None, *, session_open: bool | None,
            now_ns: int | None = None) -> None:
    """Record what this facade WOULD serve `consumer` for `symbol` now. Returns None: a shadow read is
    never a quote. Never raises."""
    try:
        root = _root(symbol)
        now = time.time_ns() if now_ns is None else now_ns
        q = _quote("feed", root, now_ns=now, session_open=session_open)
        _record({"consumer": consumer, "root": root, "mode": "on", "publisher": "feed",
                 "quote": q, "observed_ns": now})
    except Exception as exc:  # noqa: BLE001 — a shadow read must never touch the caller
        _log.warning("futures-quote: %s %s shadow failed (%s)", consumer, _root(symbol),
                     type(exc).__name__)
    return None


def serve(consumer: str, symbol: str | None, *, session_open: bool | None,
          now_ns: int | None = None) -> dict[str, Any] | None:
    """The shared feed's quote for `symbol` when its freshness is `live`; else None. Never raises.

    `live` means every S2 condition held (module docstring): a fault, an undeclared contract, an
    unmeasured or delayed class, a closed or unknown session, or an age over the window is None — the
    caller then has no quote, never another source's number in its place."""
    try:
        root = _root(symbol)
        now = time.time_ns() if now_ns is None else now_ns
        q = _quote("feed", root, now_ns=now, session_open=session_open)
        _record({"consumer": consumer, "root": root, "mode": "on", "publisher": "feed",
                 "quote": q, "observed_ns": now})
        if q.get("ok") and q["freshness"]["state"] == "live":
            return q
    except Exception as exc:  # noqa: BLE001 — a failed read is no quote, never a crash
        _log.warning("futures-quote: %s %s serve failed (%s)", consumer, _root(symbol),
                     type(exc).__name__)
    return None


def _record(row: dict) -> None:
    q = row["quote"]
    state = q["freshness"]["state"] if q.get("ok") else "no_quote"
    reasons = q["freshness"]["reasons"] if q.get("ok") else []
    key = (row["consumer"], row["root"])
    with _lock:
        prev = _latest.pop(key, None)
        _latest[key] = row
        while len(_latest) > _LATEST_MAX:
            _latest.pop(next(iter(_latest)))
        prev_state = None if prev is None else (prev["quote"]["freshness"]["state"]
                                                if prev["quote"].get("ok") else "no_quote")
        if prev_state != state:
            _changes.append(row)
        _tally[(row["consumer"], state)] += 1
        _reasons.update(reasons)


def shadow_report(limit: int = 50) -> dict:
    """What the facade served or would have served, per consumer and root (owner-only surface)."""
    effective, note = mode()
    with _lock:
        latest = [_latest[k] for k in sorted(_latest)]
        changes = list(_changes)[-limit:]
        tally = [{"consumer": c, "state": s, "count": n} for (c, s), n in sorted(_tally.items())]
        reasons = dict(sorted(_reasons.items()))
        roots = sorted(f"{p}:{r}" for p, r in _books)
    role = "on: the entry plan's live price is the shared feed's quote when it is live"
    return {"flag": None, "mode": effective, "note": note, "source": SOURCE,
            "threshold_s": BOOK_LIVE_WINDOW_S, "reconfirm_max_age_s": RECONFIRM_MAX_AGE_S,
            "published_roots": roots, "latest": latest, "changes": changes, "tally": tally,
            "reasons": reasons, "role": role, "retention": "in-process: a restart forgets it"}


def reset() -> None:
    """Forget everything (tests)."""
    with _lock:
        _books.clear()
        _connections.clear()
        _latest.clear()
        _changes.clear()
        _tally.clear()
        _reasons.clear()
