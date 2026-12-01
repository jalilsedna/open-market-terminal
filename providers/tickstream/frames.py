"""TickStream futures feed — pure frame and reference parsers (brief 69 T1a).

The I/O-free half of the TickStream adapter: it decodes and normalizes the payloads the vendor
DOCUMENTS and nothing else. No socket, no HTTP client, no key, no URL, no state. Moved here from
`obb_layer/tickstream_frames.py` unchanged (brief 76 R2 shape; owner GO 2026-10-17 for the NQ
observation slice); the I/O half is `providers/tickstream/transport.py`.

Source: TickStream's official docs, read 2026-10-17 — `/docs/streaming`, `/docs/level2`,
`/docs/rest`, `/docs/symbols`, `/docs/historical`, `/docs/limits`. Documented, not observed: no
frame here was captured from a live feed. What the docs state and this module relies on:
  * WS `tick`: `symbol` (a ROOT, e.g. "ES"), `price`, `size` (contracts), `side` ("buy"/"sell",
    the aggressor, or "unknown" when the exchange sent none), `exch`, `ts` = exchange time in Unix seconds.
  * WS `book`: a FULL snapshot of the aggregated ladder ("not a delta"), `bids` best-first
    descending, `asks` best-first ascending, each `[price, size]`; `imbalance` in [-1, 1]
    (top-of-book, positive = bid-heavy); `ts` in Unix seconds; coalesced to ≤ ~7 frames/s.
  * WS `error`: `{"type":"error","error":{"code":…,"message":…}}`; `ping`/`pong` heartbeats.
    `welcome`, `feed` and `warning` exist but their FIELDS ARE NOT DOCUMENTED, so they are
    classified by type only; a `warning` (e.g. `ticks_lagged`: prints dropped) makes continuity
    unproven, whatever it carries.
  * REST times are Unix seconds, except tick rows, whose `ts` is Unix MICROSECONDS. `/quote` →
    `symbol, price, bid, ask, ts, price_ts, quote_ts`. `/symbols` → `contract` (the current front
    contract) and `contractSince` (when it became front; `null` = unverified, fail closed); a
    specific expiry cannot be addressed. Tick pages carry `count`, `truncated`, rows oldest
    first; the next page starts at `last_ts // 1_000_000` and repeats rows you already hold.

Conservative choices BEYOND the docs, each failing closed: timestamps must be integers (every
documented example is one; a fractional value is rejected, never truncated); an integer
`contractSince` is read as seconds by the REST-wide rule (the `/symbols` page shows no example);
a `ticks` frame with size 0, or with a side outside "buy", "sell" and "unknown", is not a trade.
The documented ETF and index form (size 0, side "unknown", `/docs/streaming` read 2026-11-20) is a
`level` (MAR-230). A futures print with size above 0 and side "unknown" is a trade with side None:
the exchange sent no aggressor (TickStream support, 2026-11-21, MAR-231). REST rows carry the same
form, so both paths keep it. One bad book level rejects the whole snapshot.

🔑 Kept apart on purpose: a TRADE print, a bid/ask QUOTE and an aggregated L2 SNAPSHOT are three
different objects. Nothing here derives a quote from a trade or from the book, fills a missing
field, parses the (undocumented) contract-code format, or infers a field a frame does not define.
Every function returns a dict with a `kind`; a malformed payload is a `rejected` result with a
fixed reason code. No payload text leaves this module: an unknown frame type is reported as
`frame_type: None`, and a vendor error `code` only when it is a short `[a-z0-9_]` token. Nothing
raises on payload input.
"""

from __future__ import annotations

import json
import re
from collections import Counter
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from config import get_settings
from marketdata.identity import to_price, to_size
from marketdata.ticks import master_ticks, snap_root


def _tick_map() -> dict[str, Decimal]:
    """The live tick map: the instrument master tick of each scope root (MAR-302). The map is built once
    per UTC day, so this never reads the store. A parser calls it once per parse call (MAR-292)."""
    settings = get_settings()
    path = (Path(settings.instruments_db_path) if settings.instruments_db_path
            else Path(settings.db_path).parent / "instruments.db")
    return master_ticks(path)


class _LazyTicks:
    """The tick map of ONE parse call. It is built on the first `get()` and kept for the rest of the call, so
    a parse reads the settings once, and a parse that rejects early reads nothing (MAR-292)."""

    __slots__ = ("_map",)

    def __init__(self) -> None:
        self._map: dict[str, Decimal] | None = None

    def get(self) -> dict[str, Decimal]:
        if self._map is None:
            self._map = _tick_map()
        return self._map


def _snap(root: str | None, price: Decimal, ticks: _LazyTicks) -> Decimal:
    """`snap_root` with the tick map: the master tick of a scope root, the code tick of any other root."""
    return snap_root(root, price, ticks.get())


# Timestamp units are documented (seconds on the stream and REST, microseconds on tick rows);
# these bounds only tell the two apart. Seconds stay below 1e11 until the year 5138; any
# microsecond stamp after 1973 is above 1e14.
_MAX_EPOCH_S = 10**11
_MIN_EPOCH_US = 10**14
_MAX_EPOCH_US = 10**17

_TRADE_SIDES = frozenset({"buy", "sell"})
_CONTROL_TYPES = frozenset({"ping", "pong", "welcome"})
# Documented channels outside T1a — named back to the caller; any other type is reported as None.
_KNOWN_UNSUPPORTED = frozenset({"l3", "flash", "options", "option_trades"})
_CODE_TOKEN = re.compile(r"[a-z0-9_]{1,64}")   # used with fullmatch


def _reject(frame_type: str | None, reason: str) -> dict:
    return {"kind": "rejected", "frame_type": frame_type, "reason": reason}


def _epoch_s(value: object) -> int | None:
    """A whole-second Unix time, or None (not an integer, non-positive, or microsecond-sized)."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if 0 < value < _MAX_EPOCH_S else None


def _epoch_us(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value if _MIN_EPOCH_US < value < _MAX_EPOCH_US else None


def _is_microseconds(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= _MAX_EPOCH_S


def _symbol(value: object) -> str | None:
    return value.strip() if isinstance(value, str) and value.strip() else None


def _trade_side(value: object) -> str | None:
    """The documented aggressor, or None — membership is only tested on a string, so a list or
    dict `side` can never raise."""
    return value if isinstance(value, str) and value in _TRADE_SIDES else None


def _future(ts_s: int, now_s: float | None) -> frozenset[str]:
    return frozenset({"future_ts"}) if now_s is not None and ts_s > now_s else frozenset()


# --- WebSocket frames ---------------------------------------------------------------------- #

def parse_ws_frame(raw: str | bytes | None, *, now_s: float | None = None) -> dict:
    """One raw WS frame → a typed result. The docs show one JSON object per frame; anything else
    (an array, a scalar, invalid or pathologically nested JSON, no `type`) is rejected rather
    than guessed at."""
    try:
        obj = json.loads(raw) if raw is not None else None
    except (ValueError, TypeError, RecursionError):
        return _reject(None, "undecodable")
    if not isinstance(obj, dict) or not isinstance(obj.get("type"), str):
        return _reject(None, "untyped")
    ftype = obj["type"]
    if ftype == "tick":
        return _parse_tick(obj, now_s)
    if ftype == "book":
        return _parse_book(obj, now_s)
    if ftype == "error":
        return _parse_error(obj)
    if ftype == "warning":
        return {"kind": "warning", "frame_type": "warning", "continuity": "unproven"}
    if ftype == "feed":
        return {"kind": "control", "frame_type": "feed", "upstream_state_changed": True}
    if ftype in _CONTROL_TYPES:
        return {"kind": "control", "frame_type": ftype}
    if ftype in _KNOWN_UNSUPPORTED:
        return {"kind": "unsupported", "frame_type": ftype, "reason": "unsupported_type"}
    return {"kind": "unsupported", "frame_type": None, "reason": "unknown_type"}


def _parse_tick(obj: dict, now_s: float | None) -> dict:
    symbol = _symbol(obj.get("symbol"))
    if symbol is None or not all(k in obj for k in ("price", "size", "side", "ts")):
        return _reject("tick", "missing_field")
    if _is_microseconds(obj["ts"]):
        return _reject("tick", "ts_unit")
    ts_s = _epoch_s(obj["ts"])
    if ts_s is None:
        return _reject("tick", "bad_ts")
    ticks = _LazyTicks()
    try:
        price, size = _snap(symbol, to_price(obj["price"]), ticks), to_size(obj["size"])
    except (TypeError, ValueError):
        return _reject("tick", "bad_number")
    side = _trade_side(obj["side"])
    # ETF last prices and index levels share the `ticks` channel "with size 0 and side "unknown""
    # (`/docs/streaming`, read 2026-11-20). That exact form is a `level` (MAR-230): a price at a
    # vendor second, never a trade print. Any other size-0 or side-less frame stays unsupported.
    if size == 0 and obj["side"] == "unknown":
        if price <= 0:
            return _reject("tick", "bad_level")
        return {"kind": "level", "symbol": symbol, "price": price, "ts_s": ts_s,
                "flags": _future(ts_s, now_s)}
    # A print with no exchange aggressor comes as "side":"unknown" on the socket and on REST (TickStream
    # support, 2026-11-21, MAR-231). It is a trade with side None, as `_tick_row` reads it.
    if size == 0 or (side is None and obj["side"] != "unknown"):
        return {"kind": "unsupported", "frame_type": "tick", "reason": "not_a_trade_print"}
    exch = obj.get("exch") if isinstance(obj.get("exch"), str) else None
    return {"kind": "trade", "symbol": symbol, "price": price, "size": size,
            "side": side, "exch": exch, "ts_s": ts_s, "flags": _future(ts_s, now_s)}


def _levels(value: object, descending: bool, root: str | None,
            ticks: _LazyTicks) -> tuple[tuple[Decimal, Decimal], ...] | None:
    """`[[price, size], …]` best-first → exact pairs, or None when any level is malformed, a size
    is not positive, or the documented price order (strict, so no duplicate level) is broken."""
    if not isinstance(value, list):
        return None
    out: list[tuple[Decimal, Decimal]] = []
    for level in value:
        if not isinstance(level, list) or len(level) != 2:
            return None
        try:
            price, size = _snap(root, to_price(level[0]), ticks), to_size(level[1])
        except (TypeError, ValueError):
            return None
        if size <= 0:
            return None
        if out and (price >= out[-1][0] if descending else price <= out[-1][0]):
            return None
        out.append((price, size))
    return tuple(out)


def _parse_book(obj: dict, now_s: float | None) -> dict:
    symbol = _symbol(obj.get("symbol"))
    if symbol is None or "ts" not in obj:
        return _reject("book", "missing_field")
    if _is_microseconds(obj["ts"]):
        return _reject("book", "ts_unit")
    ts_s = _epoch_s(obj["ts"])
    if ts_s is None:
        return _reject("book", "bad_ts")
    ticks = _LazyTicks()
    bids, asks = _levels(obj.get("bids"), True, symbol, ticks), _levels(obj.get("asks"), False, symbol, ticks)
    if bids is None or asks is None:
        return _reject("book", "bad_levels")
    imbalance = None
    if obj.get("imbalance") is not None:
        try:
            imbalance = to_price(obj["imbalance"])
        except (TypeError, ValueError):
            return _reject("book", "bad_imbalance")
        if not Decimal(-1) <= imbalance <= Decimal(1):
            return _reject("book", "bad_imbalance")
    flags = set(_future(ts_s, now_s))
    if not bids:
        flags.add("empty_bids")
    if not asks:
        flags.add("empty_asks")
    if bids and asks and bids[0][0] >= asks[0][0]:
        flags.add("crossed_or_locked")
    return {"kind": "book", "symbol": symbol, "snapshot": True, "bids": bids, "asks": asks,
            "imbalance": imbalance, "ts_s": ts_s, "flags": frozenset(flags)}


def _parse_error(obj: dict) -> dict:
    """Keeps the vendor's stable `code` when it is a short token; drops `message` on purpose so no
    vendor text reaches a reason, a log or a surface."""
    err = obj.get("error") if isinstance(obj.get("error"), dict) else {}
    code = err.get("code")
    code = code if isinstance(code, str) and _CODE_TOKEN.fullmatch(code) else None
    return {"kind": "error", "frame_type": "error", "code": code}


# --- REST payloads ------------------------------------------------------------------------- #

def _quote_half(payload: dict, keys: tuple[str, ...], root: str | None,
                ticks: _LazyTicks) -> tuple[tuple | None, str | None]:
    """The values for `keys` (prices first, the seconds stamp last), or None with why: "absent"
    when none of the keys is present, "unreadable" when any is present but the half is unusable
    (a missing partner, a bad number, a wrong-unit or non-integer stamp)."""
    if not any(k in payload for k in keys):
        return None, "absent"
    try:
        *prices, stamp = keys
        values = [_snap(root, to_price(payload[k]), ticks) for k in prices]
        ts = _epoch_s(payload[stamp])
    except (KeyError, TypeError, ValueError):
        return None, "unreadable"
    return (None, "unreadable") if ts is None else ((*values, ts), None)


def parse_quote(payload: object, *, now_s: float | None = None) -> dict:
    """A `/quote` body → the last PRICE (`price` at `price_ts`; for an ETF or index this is not a
    trade print) and the bid/ask QUOTE (`bid`, `ask` at `quote_ts`), kept apart. A missing or
    unreadable half of the quote means NO quote — never a bid or ask filled from the last price.
    Flags tell absent (`no_last`, `no_quote`) from present-but-unreadable (`last_unreadable`,
    `quote_unreadable`, `ts_unreadable`). `ts` is kept as given; the docs do not say which event
    it stamps."""
    if not isinstance(payload, dict) or _symbol(payload.get("symbol")) is None:
        return _reject("quote", "missing_field")
    flags: set[str] = set()
    root = _symbol(payload.get("symbol"))
    ticks = _LazyTicks()
    last_vals, last_why = _quote_half(payload, ("price", "price_ts"), root, ticks)
    quote_vals, quote_why = _quote_half(payload, ("bid", "ask", "quote_ts"), root, ticks)
    last = None
    if last_vals is None:
        flags.add("no_last" if last_why == "absent" else "last_unreadable")
    else:
        last = {"price": last_vals[0], "ts_s": last_vals[1]}
        flags |= _future(last_vals[1], now_s)
    bid = ask = quote_ts = None
    if quote_vals is None:
        flags.add("no_quote")
        if quote_why == "unreadable":
            flags.add("quote_unreadable")
    else:
        bid, ask, quote_ts = quote_vals
        flags |= _future(quote_ts, now_s)
        if bid >= ask:
            flags.add("crossed_or_locked")
    ts_s = _epoch_s(payload.get("ts"))
    if "ts" in payload and ts_s is None:
        flags.add("ts_unreadable")
    if last is None and bid is None:
        return _reject("quote", "no_usable_fields")
    return {"kind": "quote", "symbol": _symbol(payload["symbol"]), "last": last, "bid": bid,
            "ask": ask, "quote_ts_s": quote_ts, "ts_s": ts_s, "flags": frozenset(flags)}


def _contract_since(value: object) -> int | None:
    """`contractSince` → Unix seconds. An integer is read as seconds by the docs' REST-wide rule
    (inferred: the `/symbols` page shows no example); a string must be ISO-8601 WITH an explicit
    UTC offset. Either way the result must fall in the seconds range. Anything else → None."""
    if isinstance(value, str):
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return _epoch_s(int(dt.timestamp())) if dt.tzinfo is not None else None
    return _epoch_s(value)


def parse_symbol_ref(row: object) -> dict:
    """One `/symbols` row → its front-contract identity AS DECLARED by the vendor. `identity` is
    "declared" only when both `contract` and `contractSince` are present and readable, else
    "unverified" (the docs: treat `null` as unverified and fail closed). "declared" is not
    verified: whether a contract may be used is brief 65 S1's decision. `contract` stays an opaque
    string — its code format is not documented."""
    if not isinstance(row, dict) or _symbol(row.get("symbol")) is None:
        return _reject("symbol_ref", "missing_field")
    contract = _symbol(row.get("contract"))
    since = _contract_since(row.get("contractSince"))

    def _text(key: str) -> str | None:
        return row[key] if isinstance(row.get(key), str) else None

    def _flag(key: str) -> bool | None:
        return row[key] if isinstance(row.get(key), bool) else None

    return {"kind": "symbol_ref", "symbol": _symbol(row["symbol"]), "name": _text("name"),
            "exchange": _text("exchange"), "contract": contract, "contract_since_s": since,
            "subscribed": _flag("subscribed"), "streaming": _flag("streaming"),
            "identity": "declared" if contract and since is not None else "unverified"}


def contract_changed(previous: object, current: object) -> bool | None:
    """Did the declared front contract change between two `/symbols` reads? None unless both are
    declared `symbol_ref` results — an unknown identity is never reported as "no roll"."""
    if not all(isinstance(r, dict) and r.get("kind") == "symbol_ref"
               and r.get("identity") == "declared" for r in (previous, current)):
        return None
    return (previous["contract"], previous["contract_since_s"]) != (
        current["contract"], current["contract_since_s"])


def _tick_row(row: object, root: str | None, ticks: _LazyTicks) -> dict | None:
    """A tick row (`ts` µs, `price`, `size`, `side` — the fields `/docs/historical` lists) → exact
    values, or None. An unrecognised `side` is kept as None with a flag: the print itself is
    documented, the side vocabulary on rows is not."""
    if not isinstance(row, dict):
        return None
    ts_us = _epoch_us(row.get("ts"))
    if ts_us is None:
        return None
    try:
        price, size = _snap(root, to_price(row["price"]), ticks), to_size(row["size"])
    except (KeyError, TypeError, ValueError):
        return None
    if size <= 0:
        return None
    side = _trade_side(row.get("side"))
    flags = frozenset() if side else frozenset({"side_unrecognised"})
    return {"ts_us": ts_us, "price": price, "size": size, "side": side, "flags": flags}


def parse_ticks_page(payload: object) -> dict:
    """A `/ticks` or `/history/ticks` page → rows, the rejected-row count, and the documented
    next-page start (`last_ts // 1_000_000`) when — and only when — `truncated` is true. A
    truncated page that sits inside one second yields the same start again; a caller must treat
    a follow-up page that merges to no new rows as a stall, not as progress.

    Order: a row earlier than the row before it sets the page flag `out_of_order`. When both rows
    share one vendor second, the later row also carries the row flag `out_of_order_in_second`
    (measured on NQ 2026-10-30: one such pair, 625 µs, in 140,816 rows); when they do not, the page
    also carries `out_of_order_cross_second`. Nothing is sorted: the rows stay in vendor order."""
    if not isinstance(payload, dict) or not isinstance(payload.get("ticks"), list):
        return _reject("ticks_page", "missing_field")
    rows: list[dict] = []
    rejected = 0
    root = payload.get("symbol") if isinstance(payload.get("symbol"), str) else None
    ticks = _LazyTicks()
    for raw in payload["ticks"]:
        row = _tick_row(raw, root, ticks)
        if row is None:
            rejected += 1
        else:
            rows.append(row)
    flags = set()
    for i in range(1, len(rows)):
        a, b = rows[i - 1], rows[i]
        if b["ts_us"] >= a["ts_us"]:
            continue
        flags.add("out_of_order")
        if b["ts_us"] // 1_000_000 == a["ts_us"] // 1_000_000:
            rows[i] = {**b, "flags": b["flags"] | {"out_of_order_in_second"}}
        else:
            flags.add("out_of_order_cross_second")
    truncated = payload.get("truncated") if isinstance(payload.get("truncated"), bool) else None
    count = payload.get("count")
    count = count if isinstance(count, int) and not isinstance(count, bool) else None
    clamped = payload.get("history_clamped")
    return {"kind": "ticks_page", "rows": rows, "rejected": rejected, "truncated": truncated,
            "count": count, "history_clamped": clamped if isinstance(clamped, bool) else None,
            "next_start_s": rows[-1]["ts_us"] // 1_000_000 if truncated and rows else None,
            "flags": frozenset(flags)}


def _row_key(row: dict) -> tuple:
    return (row["ts_us"], row["price"], row["size"], row["side"])


def merge_tick_pages(previous: list[dict], new: list[dict]) -> list[dict]:
    """The rows of `new` not already held in `previous`. A next page restarts at the whole second
    of the newest held row, so it repeats that second's rows. Rows up to the newest held stamp
    are matched one-for-one against the held rows — so a repeated row is dropped, while a
    genuinely new print that is identical to an old one but extra in count is kept, never
    deduplicated away. Rows after the newest held stamp are always new."""
    if not previous:
        return list(new)
    last_us = max(r["ts_us"] for r in previous)
    held = Counter(_row_key(r) for r in previous)
    out = []
    for row in new:
        key = _row_key(row)
        if row["ts_us"] <= last_us and held[key] > 0:
            held[key] -= 1
            continue
        out.append(row)
    return out
