"""Live crypto prices from the Coinbase Exchange public `ticker` socket (owner decision 2026-11-20).

The owner chose the Coinbase WebSocket (2026-11-20). Its venue matches the crypto daily candles,
so a row reads one USD product. MAR-300 removes the separate Binance depth and futures reads.

The worker connects only when the kv switch `crypto_stream:enabled` is on (default OFF), the same as
every other streaming worker. Otherwise it stays off with a reason on `/crypto/stream/status`. The
provider half is `providers/coinbase/ticker_ws.py`, reached through `dataservices/coinbase_ticker.py`.

Readers: `services/live_price.py` (the entry plan, the Morning Run, the VWAP live side) and
`services/actionability.py` (the Act-now board). No verdict reads it.

Freshness (hard rule 4): `live` needs the switch on, a connected socket, a best bid and a best ask, a
vendor time not ahead of our clock, and both the vendor time and our receipt within
`LIVE_MAX_AGE_S`. The vendor sends a ticker on each match, so a quiet product goes `stale`. Crypto
trades every day, so no calendar applies. The price is the mid of the best bid and ask.
"""
from __future__ import annotations

import datetime as _dt
import logging
import math
import threading
import time
from decimal import Decimal
from typing import Any

from app import db
from dataservices import coinbase_ticker as cbt
from services.freshness import freshness_metadata
from services.user_text import price_time, user_text

_log = logging.getLogger("uvicorn.error")

ENABLED_KV = "crypto_stream:enabled"
PRODUCTS = ("BTC-USD", "ETH-USD")
LIVE_MAX_AGE_S = 20.0
_FUTURE_SKEW_S = 5.0
_RECONNECT_BACKOFF_S = 15
#: Repeated connect failures (a refusal, a block) wait longer, up to this.
_BACKOFF_MAX_S = 240

_lock = threading.Lock()
_ticks: dict[str, dict[str, Any]] = {}
_heartbeat: dict[str, float | None] = {"received_at": None}
_state: dict[str, Any] = {"connected": False, "reason": "not started", "since": None}
_counts: dict[str, int] = {}
#: Raw frames and bytes received since the process started (MAR-304). Never reset on a reconnect or
#: `stop()`, so two reads 24 h apart give the frames and bytes of that day.
_raw: dict[str, Any] = {"frames": 0, "bytes": 0, "since": None}
_worker: _Worker | None = None


def enabled() -> bool:
    return bool(db.kv_get(ENABLED_KV, False))


def product_of(symbol: str | None) -> str | None:
    """Our crypto spelling (`BTC-USD`, `btc-usd`) → its Coinbase product, or None when not streamed."""
    s = str(symbol or "").strip().upper()
    return s if s in PRODUCTS else None


def streamed(symbol: str | None) -> bool:
    return product_of(symbol) is not None


def _set_state(connected: bool, reason: str) -> None:
    with _lock:
        _state.update(connected=connected, reason=reason, since=time.time())


def _iso(ts: float | None) -> str | None:
    if not isinstance(ts, (int, float)) or not math.isfinite(ts):
        return None
    return _dt.datetime.fromtimestamp(float(ts), tz=_dt.UTC).isoformat().replace("+00:00", "Z")


def _supersedes(new: dict[str, Any], old: dict[str, Any] | None, received_at: float) -> bool:
    """May `new` replace the stored observation `old`? (MAR-255, owner-visible semantics)

    * No stored observation: yes.
    * A vendor time OLDER than the stored one: no. A late or replayed frame never rewinds the quote.
    * The SAME vendor time: yes only when both carry a sequence and the new one is higher. The
      vendor sequence rises per product. With a missing or equal sequence the order is unknown, so
      the stored observation stays.
    * A NEWER vendor time: yes.
    * A stored vendor time ahead of this frame's receipt by more than the skew limit: yes. That
      stored quote is already `unknown`, and it must not block every later correct frame.
    The receipt time is never compared: it says when we heard a frame, not when the market moved.
    A reconnect clears the store first (`subscriptions`), so the first frame after it always lands.
    """
    if old is None or old["ts"] > received_at + _FUTURE_SKEW_S:
        return True                  # a stored time ahead of our clock is unverifiable: it never blocks a frame
    if new["ts"] != old["ts"]:
        return new["ts"] > old["ts"]
    new_seq, old_seq = new.get("sequence"), old.get("sequence")
    return new_seq is not None and old_seq is not None and new_seq > old_seq


def on_frame(frame: dict[str, Any], received_at: float) -> None:
    """Store one parsed frame. Only a product we subscribed is kept."""
    kind = frame.get("kind")
    with _lock:
        _counts[kind] = _counts.get(kind, 0) + 1
        if kind == "ticker" and frame.get("product") in PRODUCTS:
            if _supersedes(frame, _ticks.get(frame["product"]), received_at):
                _ticks[frame["product"]] = {"price": frame["price"], "bid": frame.get("bid"),
                                            "ask": frame.get("ask"), "ts": frame["ts"],
                                            "sequence": frame.get("sequence"),
                                            "received_at": received_at}
            else:                               # an older or unordered frame: the receipt stays too
                _counts["ticker_rejected_not_newer"] = _counts.get("ticker_rejected_not_newer", 0) + 1
        elif kind == "heartbeat":
            _heartbeat["received_at"] = received_at
        elif kind == "subscriptions":           # the vendor confirmed the subscribe: connected
            _ticks.clear()                      # a quote never survives a connection
            _state.update(connected=True, reason="streaming", since=received_at)
        elif kind == "error":                   # the vendor refused: no quote is trusted after it
            _state.update(connected=False, reason="the vendor sent an error frame", since=received_at)


def freshness(connected: bool, tick: dict[str, Any], *, now: float) -> dict[str, Any]:
    """The ONE rule for "is this crypto quote live" (module docstring). Pure."""
    received, ts = tick.get("received_at"), tick.get("ts")
    provider_age = None if ts is None else round(max(0.0, now - ts), 1)

    def out(state: str, reason: str, code: str, age: float | None = None) -> dict[str, Any]:
        meta = freshness_metadata(state=state, observed_at=_iso(ts) if age is not None else None,
                                  age_seconds=age, provider=cbt.PROVIDER,
                                  tradeability_verified=state == "live")
        meta.update({"received_at": _iso(received), "provider_age_seconds": provider_age,
                     "age_basis": "receipt" if age is not None else None, "reason": reason,
                     "user": user_text(code, quote_time=price_time(code, received, ts))})
        return meta

    if received is None or ts is None:
        return out("unknown", "no quote received", "quote_none_received")
    if ts > now + _FUTURE_SKEW_S:
        return out("unknown", "the vendor's time is ahead of the server clock — the age is unverifiable",
                   "quote_future_time")
    age = round(max(0.0, now - received), 1)
    if not connected:
        return out("stale", "socket disconnected — this is the last quote received",
                   "quote_feed_down", age)
    bid, ask = tick.get("bid"), tick.get("ask")
    if bid is None or ask is None:
        return out("unknown", "the vendor sent no best bid or ask — missing is not a quote",
                   "quote_one_sided", age)
    if bid > ask:
        return out("unknown", "the vendor's best bid is above its best ask — the quote is not usable",
                   "quote_crossed", age)
    if not math.isfinite(float((bid + ask) / 2)):
        return out("unknown", "the vendor's best bid and ask are out of range — the quote is not usable",
                   "quote_out_of_range", age)
    if provider_age > LIVE_MAX_AGE_S:
        return out("stale", f"the last match is {provider_age:.0f}s old by the vendor's time",
                   "quote_old", age)
    if age > LIVE_MAX_AGE_S:
        return out("stale", f"the quote is {age:.0f}s old by our receipt", "quote_old", age)
    return out("live", f"the quote is {age:.0f}s old by our receipt (last match {provider_age:.0f}s "
                       "old)", "quote_live", age)


def quote(symbol: str | None, *, now: float | None = None) -> dict[str, Any] | None:
    """`{symbol, bid, ask, mid, price, provider, freshness}` for a streamed product, or None (the switch
    is off, the product is not streamed, or no ticker arrived). Pure in-memory read."""
    product = product_of(symbol)
    if product is None or not enabled():
        return None
    now = time.time() if now is None else now
    with _lock:
        connected = _state["connected"]
        tick = dict(_ticks[product]) if product in _ticks else None
    if tick is None:
        return None
    fresh = freshness(connected, tick, now=now)
    bid, ask = tick.get("bid"), tick.get("ask")
    mid = None
    if bid is not None and ask is not None and bid <= ask:
        value = float((Decimal(bid) + Decimal(ask)) / 2)
        mid = value if math.isfinite(value) else None
    return {"symbol": product, "bid": None if bid is None else format(bid, "f"),
            "ask": None if ask is None else format(ask, "f"), "mid": mid, "price": mid,
            "last_trade": format(tick["price"], "f"), "provider": cbt.PROVIDER, "freshness": fresh}


def live_tick(symbol: str | None) -> dict[str, Any] | None:
    """`{price, age_s, source}` when the quote classifies LIVE, else None."""
    q = quote(symbol)
    if q is None or q["freshness"]["state"] != "live" or q["mid"] is None:
        return None
    return {"price": q["mid"], "age_s": q["freshness"]["age_seconds"], "source": cbt.PROVIDER}


def _count_raw(n: int, now: float | None = None) -> None:
    """Add one received frame of `n` bytes to the raw counters."""
    with _lock:
        _raw["frames"] += 1
        _raw["bytes"] += n
        if _raw["since"] is None:
            _raw["since"] = time.time() if now is None else now


def status() -> dict[str, Any]:
    now = time.time()
    on = enabled()                       # a database read: never under the store lock
    with _lock:
        hb = _heartbeat["received_at"]
        ticks = {p: dict(t) for p, t in _ticks.items()}
        out = {"enabled": on, "connected": _state["connected"], "reason": _state["reason"],
               "since": _state["since"], "provider": cbt.PROVIDER, "products": list(PRODUCTS),
               "frames": dict(sorted(_counts.items())), "raw": dict(_raw),
               "heartbeat_age_seconds": None if hb is None else round(max(0.0, now - hb), 1)}
        connected = _state["connected"]
    out["quotes"] = {p: freshness(connected, t, now=now)["state"] for p, t in ticks.items()}
    return out


class _Worker:
    def __init__(self) -> None:
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._run, name="crypto-stream", daemon=True)

    def _run(self) -> None:
        if not cbt.client_installed():
            _set_state(False, "the websocket client is not installed")
            return
        def frame(parsed: dict[str, Any], received_at: float) -> None:
            if not self.stop_event.is_set():      # a stopped worker never writes the store
                on_frame(parsed, received_at)

        failures = 0
        while not self.stop_event.is_set():
            try:
                _set_state(False, "connecting")
                why = cbt.run_session(PRODUCTS, on_frame=frame, stop=self.stop_event, on_raw=_count_raw)
                if self.stop_event.is_set():      # a newer worker may own the state now
                    return
                failures = 0
                _set_state(False, f"{why}; retrying")
            except Exception as exc:  # noqa: BLE001 — reconnect on any transport error
                if self.stop_event.is_set():
                    return
                failures += 1
                _set_state(False, f"disconnected ({type(exc).__name__}); retrying")
                _log.warning("crypto stream worker error: %s", type(exc).__name__)
            delay = min(_RECONNECT_BACKOFF_S * 2 ** min(failures, 4), _BACKOFF_MAX_S)
            if self.stop_event.wait(delay):
                return


_worker_lock = threading.Lock()


def start() -> None:
    """Start the worker if the switch is on. A safe no-op otherwise."""
    global _worker
    with _worker_lock:
        if _worker is not None:
            return
        if not enabled():
            _set_state(False, f"streaming disabled ({ENABLED_KV}=false)")
            return
        _worker = _Worker()
        _worker.thread.start()


def stop() -> None:
    global _worker
    with _worker_lock:
        if _worker is not None:
            _worker.stop_event.set()
            _worker = None
        with _lock:
            _ticks.clear()
            _heartbeat["received_at"] = None
        _set_state(False, "stopped")


def set_enabled(on: bool) -> bool:
    db.kv_set(ENABLED_KV, bool(on))
    if on:
        start()
    else:
        stop()
    return bool(on)
