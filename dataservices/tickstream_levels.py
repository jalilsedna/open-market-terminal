"""TickStream ETF and index levels — the in-process store the feed runtime publishes (MAR-230).

Owner rule (2026-11-20, MAR-230): TickStream serves a symbol, so the symbol is read only from
TickStream. For the ETF and index symbols in `tickstream_feed.LEVEL_SYMBOLS`, the live value is the
level that the shared feed receives on its `ticks` channel. There is no Twelve Data fallback.

Vendor facts (TickStream docs, read 2026-11-20):
  * `/docs/streaming`: "ETFs give live quotes and indices the live level — both with size 0 and side
    "unknown"." (`providers/tickstream/frames.py` parses that form as `level`.)
  * `/docs/symbols`: "Index and ETF levels are polled roughly every 2 seconds and published on
    change". A flat level sends no frame, so its age grows. This store does not hide that.

This module stores what the runtime received and classifies nothing. `services/tickstream_level.py`
classifies a level with the market clock, which this layer cannot read. Per symbol it holds the
newest level (price, vendor second, receipt time, connection generation, delay class, flags). For
the feed it holds the connection state, the symbols the runtime subscribed, and the newest
readable `/v1/symbols` listing. A new connection drops every level: a level never survives a
connection. Layering: `dataservices/`, the standard library and `tickstream_feed` only.
"""
from __future__ import annotations

import threading
from decimal import Decimal
from typing import Any

from dataservices.tickstream_feed import LEVEL_SYMBOLS

SOURCE = "tickstream"
#: Our cash-index spelling → the TickStream symbol (`/docs/symbols`, "Indices & ETFs").
INDEX_SPELLING = {"^GSPC": "SPX", "^NDX": "NDX", "^RUT": "RUT", "^VIX": "VIX"}
_FUTURES_GROUP = "futures"

_lock = threading.Lock()
_levels: dict[str, dict[str, Any]] = {}
_feed: dict[str, Any] = {"subscribed": frozenset(), "running": False, "connected": False,
                         "generation": None, "dropped": None}
_listing: dict[str, Any] = {"symbols": None, "observed_at_s": None}


def level_symbol(symbol: str | None) -> str | None:
    """Our spelling (`SPY`, `^GSPC`, `spx`) → its TickStream level symbol, or None when TickStream
    serves no level for it."""
    s = str(symbol or "").strip().upper()
    s = INDEX_SPELLING.get(s, s)
    return s if s in LEVEL_SYMBOLS else None


def listed_symbols(body: object) -> frozenset[str] | None:
    """The symbols of a `/v1/symbols` body outside the `futures` group (the box read of 2026-11-20
    found the ETFs and indices only in `options`). None when the body is not an object."""
    if not isinstance(body, dict):
        return None
    out: set[str] = set()
    for group, rows in body.items():
        if group == _FUTURES_GROUP or not isinstance(rows, list):
            continue
        for row in rows:
            raw = row.get("symbol") if isinstance(row, dict) else row
            if isinstance(raw, str) and raw.strip():
                out.add(raw.strip().upper())
    return frozenset(out)


# --- publishing (the feed runtime only) ------------------------------------------------------------ #

def publish_subscribed(symbols: tuple[str, ...] | frozenset[str]) -> None:
    """The level symbols the running feed asks for. Empty when the feed stops: then the levels and
    the listing are dropped too."""
    with _lock:
        _feed["subscribed"], _feed["running"], _feed["dropped"] = frozenset(symbols), bool(symbols), None
        if not symbols:
            _feed["connected"], _feed["generation"] = False, None
            _levels.clear()
            _listing.update(symbols=None, observed_at_s=None)


def publish_dropped(reason: str) -> None:
    """The feed still runs, but it asks for no level any more (`tickstream_feed.LEVEL_REFUSAL_CODES`).
    Every level symbol then reads as not on the feed, with this reason on the status route."""
    with _lock:
        _feed["subscribed"], _feed["dropped"] = frozenset(), reason
        _levels.clear()


def publish_connection(*, connected: bool, generation: int | None) -> None:
    """A new connection drops every level: a level from an earlier connection is never served."""
    with _lock:
        _feed["connected"], _feed["generation"] = bool(connected), generation
        if connected:
            _levels.clear()


def publish_listing(symbols: frozenset[str] | None, observed_at_s: int) -> None:
    """The newest `/v1/symbols` read: its non-futures symbols, or None for a failed read or an
    unreadable body. A None listing makes every level `unknown`."""
    with _lock:
        _listing["symbols"], _listing["observed_at_s"] = symbols, observed_at_s


def publish_level(symbol: str, *, price: Decimal, ts_s: int, received_at_ns: int, generation: int,
                  delay_class: str | None, flags: frozenset[str] = frozenset()) -> None:
    with _lock:
        held = _levels.get(symbol)
        if held is not None and held["generation"] == generation and ts_s < held["ts_s"]:
            return                                   # an older vendor second never replaces a newer one
        _levels[symbol] = {"price": price, "ts_s": ts_s, "received_at_ns": received_at_ns,
                           "generation": generation, "delay_class": delay_class,
                           "flags": frozenset(flags)}


# --- read ------------------------------------------------------------------------------------------ #

def snapshot(symbol: str | None) -> dict[str, Any]:
    """Everything a classifier needs for one symbol, copied under the lock. `level` is None when no
    level was received on this connection. `listed` is None before the first readable read."""
    sym = level_symbol(symbol)
    with _lock:
        level = dict(_levels[sym]) if sym in _levels else None
        listed_set = _listing["symbols"]
        return {"symbol": sym, "subscribed": sym is not None and sym in _feed["subscribed"],
                "running": _feed["running"], "connected": _feed["connected"],
                "generation": _feed["generation"], "level": level,
                "listed": None if listed_set is None else sym in listed_set,
                "listed_observed_at_s": _listing["observed_at_s"]}


def status() -> dict[str, Any]:
    """The feed-wide view for the owner-only status route: symbols, prices omitted."""
    with _lock:
        listed_set = _listing["symbols"]
        return {"subscribed": sorted(_feed["subscribed"]), "dropped": _feed["dropped"],
                "connected": _feed["connected"],
                "generation": _feed["generation"],
                "listing_observed_at_s": _listing["observed_at_s"],
                "not_listed": None if listed_set is None else sorted(_feed["subscribed"] - listed_set),
                "received": {s: {"ts_s": v["ts_s"], "delay_class": v["delay_class"]}
                             for s, v in sorted(_levels.items())}}


def reset() -> None:
    """Forget everything (tests)."""
    with _lock:
        _levels.clear()
        _feed.update(subscribed=frozenset(), running=False, connected=False, generation=None,
                     dropped=None)
        _listing.update(symbols=None, observed_at_s=None)
