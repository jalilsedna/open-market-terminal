"""The shared TickStream feed — lifecycle and the owner's reads (brief 69 T6).

Thin: the runtime is `dataservices/tickstream_runtime.py`, the verified bars
`dataservices/tickstream_bars.py`. `app/main.py` calls `start()` at boot (a no-op unless the operator set
`tickstream_feed_roots`) and `stop()` at shutdown; the owner-only routes `GET /tickstream/feed/status`
and `GET /tickstream/feed/bars` call `status()` and `verified_bars()`. Nothing here opens a socket or
calls the vendor.
"""
from __future__ import annotations

import time
from typing import Any

from dataservices import tickstream_bars, tickstream_candles, tickstream_runtime

#: The longest window one bars read may span (bounded work per request).
MAX_BARS_HOURS = 24 * 10
#: The source of a bar built only from live prints, and of a stored bar that live prints extend.
SOURCE_LIVE = "tickstream-live"
SOURCE_STORED_AND_LIVE = "tickstream-verified+live"


def start() -> dict[str, Any]:
    return tickstream_runtime.start_from_settings()


def stop() -> None:
    tickstream_runtime.stop()


def status() -> dict[str, Any]:
    return tickstream_runtime.status()


#: The rows a live tail may extend: a window that the verifier has not decided yet.
_EXTENDABLE = frozenset({"forming", "ended_unproven", "lossy"})


def _last_span_end(store: tickstream_bars.BarStore, root: str) -> tuple[bool, int | None]:
    """(read, newest decided span end). A store fault is `(False, None)`: no live bar is joined."""
    try:
        return True, store.last_span_end(root)
    except Exception:  # noqa: BLE001 — a store fault: the stored bars stay, no live bar is joined
        return False, None


def _with_live_tail(store: tickstream_bars.BarStore, root: str, interval: str, bars: list[dict[str, Any]],
                    *, cut_read: tuple[bool, int | None], start_s: int,
                    now_s: int) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """The stored bars plus the live forming candles of the shared feed (MAR-230, owner 2026-11-23).

    The stored minutes reach the newest decided span end (`cut`). `cut_read` is read before the stored
    bars, and it is read again here. When the two differ, the verifier stored a span between them, so
    no live bar is joined: a print could be counted twice or lost. Live prints at or after `cut` extend
    the stored bar of their window, or make a new bar. A live bar is never usable. Its status is
    `forming` before the window end, else `ended_unproven`. It is `lossy` when the live tail starts after
    `cut` inside its window, because those seconds are neither stored nor held. With no live tail, the
    stored bars stay as they are, and `live` gives the reason."""
    rt = tickstream_runtime.current()
    if rt is None:
        return bars, {"ok": False, "reason": "the shared feed is not running"}
    read, cut = cut_read
    if not read or _last_span_end(store, root) != cut_read:
        reason = ("the bar store could not give its newest span" if not read
                  else "the verifier stored a span during this read: read again")
        return bars, {"ok": False, "reason": reason}
    tail = rt.flow_window(root, since_s=cut)
    if not tail.get("ok"):
        return bars, {"ok": False, "reason": tail.get("reason")}
    from_s, code = tail["from_s"], tail["contract"]
    gap = cut is None or cut < from_s        # seconds before the tail that the store does not hold
    held_from = from_s if cut is None else max(cut, from_s)
    live = {"ok": True, "source": "tickstream-ws", "from_s": held_from, "to_s": tail["to_s"],
            "generation": tail["generation"], "contract": code, "delay_class": tail["delay_class"],
            "stored_through_s": cut}
    # A print before `cut` belongs to a decided span: the store holds it, or the span failed without it.
    prints = [p for p in tail["prints"] if cut is None or p["ts_s"] >= cut]
    if not prints:
        return bars, {**live, "candles": 0}
    built = tickstream_candles.build_tail_candles(root, prints, interval, now_s=now_s,
                                                  from_s=from_s if gap else None, contract_code=code)
    by_start = {b["start_s"]: i for i, b in enumerate(bars)}
    out, joined = list(bars), 0
    for c in built["candles"]:
        if c.end_s <= start_s:
            continue
        buy, sell = built["flows"].get(c.start_s, (None, None))
        hole = gap and c.start_s < from_s
        status, reason = ("lossy", f"the live tail starts at {from_s}: the seconds before it in this window "
                          "are neither stored nor held") if hole else (c.status, c.reason)
        row = {"root": root, "interval": interval, "start_s": c.start_s, "end_s": c.end_s, "contract": code,
               "open": c.open, "high": c.high, "low": c.low, "close": c.close, "volume": c.volume,
               "trades": c.trades, "buy_volume": buy, "sell_volume": sell, "status": status,
               "reason": reason + " (live prints, not verified)" if not hole else reason, "usable": False,
               "source": SOURCE_LIVE, "live_from_s": held_from, "live_through_s": c.last_ts_us // 1_000_000}
        i = by_start.get(c.start_s)
        if i is None:
            out.append(row)
            joined += 1
            continue
        stored = out[i]
        if stored["status"] not in _EXTENDABLE:
            continue                         # a decided bar is never changed by unverified prints
        if stored["open"] is not None:
            if stored["contract"] != code:
                row.update(status="roll_partial", reason=f"the stored minutes are of {stored['contract']}, "
                           f"the live prints of {code}: the live prints alone are shown")
            else:
                row.update(open=stored["open"], high=max(stored["high"], c.high), low=min(stored["low"], c.low),
                           volume=stored["volume"] + c.volume, trades=stored["trades"] + c.trades,
                           buy_volume=_add(stored["buy_volume"], buy), sell_volume=_add(stored["sell_volume"], sell),
                           source=SOURCE_STORED_AND_LIVE)
                if stored["status"] == "lossy":
                    row.update(status="lossy", reason=stored["reason"])
        else:
            # A stored row with no prices is a hole of an ended window (a failed or undecided span).
            # The live prints never hide it: the row keeps the hole's reason, and a failed span keeps `lossy`.
            row.update(status="lossy" if "lossy" in (stored["status"], row["status"]) else row["status"],
                       reason=f"{stored['reason']}; {row['reason']}")
        out[i] = row
        joined += 1
    out.sort(key=lambda b: b["start_s"])
    return out, {**live, "candles": joined}


def _add(a: Any, b: Any) -> Any:
    """Missing is not zero: a sum with a missing side is missing."""
    return None if a is None or b is None else a + b


def backfill(root: str, days: int = tickstream_bars.BACKFILL_DAYS) -> dict[str, Any]:
    """Start the owner's REST-only backfill of `root`'s missing spans (runs in the background)."""
    return tickstream_runtime.backfill_start(root, days)


def backfill_status() -> dict[str, Any]:
    return tickstream_runtime.backfill_status()


def verified_bars(root: str, interval: str, hours: int = 24, *, now_s: int | None = None) -> dict[str, Any]:
    """Stored TickStream bars of `root` over the last `hours`, each with its status; only `closed`
    is `usable`. Reads the local store only (bars verified while the feed ran); `{ok: False, reason}`
    when there is none or an argument is outside its range."""
    now = int(time.time()) if now_s is None else now_s
    if isinstance(hours, bool) or not isinstance(hours, int) or not 1 <= hours <= MAX_BARS_HOURS:
        return {"ok": False, "reason": f"hours is 1..{MAX_BARS_HOURS}"}
    try:
        roots = tickstream_runtime.parse_roots(root) if root else []
    except ValueError:
        return {"ok": False, "reason": "root must be a futures root code (letters and digits)"}
    if len(roots) > 1:
        return {"ok": False, "reason": "one root per read"}
    root = roots[0] if roots else ""
    if not root:
        return {"ok": False, "reason": "a root is required"}
    path = tickstream_bars.default_path()
    if not path.exists():
        return {"ok": False, "reason": "no verified bars are stored (the verifier has not run)"}
    store = tickstream_bars.BarStore(path)
    cut_read = _last_span_end(store, root)
    try:
        bars = tickstream_bars.read_bars(store, root, interval, now - hours * 3600, now, now_s=now)
    except ValueError:
        return {"ok": False, "reason": "interval must be one of 1m, 5m, 15m, 30m, 1h, 4h, 1d"}
    bars, live = _with_live_tail(store, root, interval, bars, cut_read=cut_read,
                                 start_s=now - hours * 3600, now_s=now)
    return {"ok": True, "root": root, "interval": interval, "hours": hours, "now_s": now, "live": live,
            "bars": [{k: (str(v) if v is not None and k in ("open", "high", "low", "close", "volume",
                                                             "buy_volume", "sell_volume") else v)
                      for k, v in b.items()} for b in bars],
            "usable": sum(1 for b in bars if b["usable"]),
            "rest_only": sum(1 for b in bars if b["status"] == "closed_rest_only"),
            "rule": "closed = every in-session 5-minute span verified: live and REST agree per second, "
                    "contract re-confirmed after the span; closed_rest_only = covered, some spans by REST "
                    "only (not cross-verified), never usable"}
