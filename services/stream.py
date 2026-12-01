"""Real-time price streaming via the Twelve Data WebSocket (curated majors).

**Build-now / activate-on-upgrade.** The tick store + worker are always present, but the
socket only connects when ALL of these hold:
  * streaming is ENABLED (`stream:enabled` kv, default OFF), AND
  * a Twelve Data key is set, AND
  * the opt-in SDK is installed (`requirements-stream.txt`) on a paid (Grow+) tier that permits
    WebSocket.
Any missing → the worker stays in a clean **DEGRADED** state (no socket, empty store) and every
consumer just falls back to the existing cached/delayed reads. Nothing breaks when it's off.

**Near-real-time delivery.** The worker keeps the freshest tick per symbol in a lock-guarded
in-memory store (like `services/notify.py`'s kv). The frontend polls `GET /stream/latest`, which
reads this store — zero credits, ~1s latency. (A true SSE/WebSocket push can layer on later.)

Mirrors the pre-cache scheduler's daemon-thread + stop-event pattern (`app/precache.py`). The
provider half — the key read, the lazy SDK import, connect / heartbeat / disconnect — lives in
`providers/twelvedata/stream.py` (hard rule 3), so the core + CI never depend on the SDK and this
module never sees the key or an SDK type; the worker keeps its state, reconnect and backoff.
"""
from __future__ import annotations

import datetime as _dt
import functools
import logging
import math
import re
import threading
import time
from typing import Any

from app import db
from dataservices import quote_stream as tds
from marketdata.health import HealthMetrics, as_ms
from services import quote_usability
from services.freshness import freshness_metadata
from services.user_text import price_time, user_text

_log = logging.getLogger("uvicorn.error")

# Operator's curated 8 majors (fits the 8 WS credits). Twelve Data pair/symbol form; override
# live via `PUT /stream/symbols` / the `stream:symbols` kv (bump the count on a paid Pro+ tier).
# NOTE: US30/US100 are the operator's convention for Dow/Nasdaq-100 — if TD doesn't tick them,
# its symbols are typically DJI (Dow) and NDX/IXIC (Nasdaq-100); swap via PUT /stream/symbols.
_DEFAULT_SYMBOLS = ["EUR/USD", "GBP/USD", "USD/JPY", "USD/CAD",
                    "XAU/USD", "US30", "US100", "SPY"]
_ENABLED_KV = "stream:enabled"
_SYMBOLS_KV = "stream:symbols"
_RECONNECT_BACKOFF_S = 15
# Same boundary `live_tick()` already used as "fresh enough to trade against" (its own
# `max_age_s` default below) — reused here rather than inventing a second threshold for the
# same signal (Phase 5 freshness contract: classification is backend-owned, not presentation).
_LIVE_MAX_AGE_S = 20.0
# How far past our clock a provider event may be stamped before its market time is implausible
# (Twelve Data stamps whole seconds, so a sub-second skew is normal; a millisecond value
# mistaken for seconds, or a skewed feed, is not). Such a quote's age cannot be measured.
_FUTURE_SKEW_S = 5.0
# Twelve Data stamps a live quote to the MINUTE (box-measured 2026-09-26, docs/database-phase1.md
# F1): a quote received a second ago carries a stamp up to 59 s old. While the stamp is within one
# minute plus this tolerance it is CURRENT, and the quote's age is measured from OUR receipt.
# Past it, the frame is a re-send of an old print (the closed-market Saturday feed), and its age is
# the provider-stamp age, which is past the live window, so it can never read live (owner decision
# Q4, 2026-09-26).
_STAMP_TOLERANCE_S = 5.0
_STAMP_CURRENT_S = 60.0 + _STAMP_TOLERANCE_S

_lock = threading.Lock()
# symbol -> {price, ts, received_at}. `ts` is the PROVIDER's event time (market-data time);
# `received_at` is when WE got the frame. Receipt sets the age ONLY while `ts` is current
# (`_STAMP_CURRENT_S`): a re-sent old print arrives with a fresh `received_at`, and letting that
# reset the clock unbounded is how a two-day-old weekend print read "live" (box, 2026-08-22).
_ticks: dict[str, dict] = {}
_state: dict[str, Any] = {"connected": False, "reason": "not started", "since": None}
#: The current connection's number (MAR-253). Each connect, stop and restart takes a new one. A
#: quote of an older number is retired, and a late callback of an older number is dropped.
_generation: dict[str, int] = {"n": 0}
# Twelve Data replies to every subscribe with a `subscribe-status` event listing which
# symbols it ACCEPTED and which it REJECTED. We keep it to explain a symbol with no tick. A
# rejected symbol is a plan, entitlement or format problem, not a dropped feed. The vendor docs
# show `"fails": []` only. So no reason field name is known. `rejected_detail` keeps the scalar
# fields of each `fails` item as sent (box 2026-11-05: GBP/USD was rejected, and nothing kept why).
_sub: dict[str, Any] = {"accepted": [], "rejected": [], "rejected_detail": []}
_DETAIL_TEXT_MAX = 200
# symbol -> measured receipt cadence (`marketdata/health.py`), measurement only: no freshness state,
# label or consumer reads it. Transport delay is NOT measured: the minute stamp above cannot carry it.
_timing: dict[str, HealthMetrics] = {}
_EVENT_AGE_UNMEASURABLE = {"status": "unknown",
                           "reason": "Twelve Data stamps a live quote to the minute — a transport "
                                     "delay cannot be measured from it"}
_worker: _Worker | None = None


# --- config (kv-backed) ----------------------------------------------------- #
def enabled() -> bool:
    return bool(db.kv_get(_ENABLED_KV, False))


def _tickstream_only(symbol: str | None) -> bool:
    """A TickStream ETF or index (MAR-230): its live value is never read from Twelve Data."""
    from dataservices import tickstream_levels

    return tickstream_levels.level_symbol(symbol) is not None


def configured_symbols() -> list[str]:
    """The `stream:symbols` kv as stored (or the default), before the MAR-230 exclusion."""
    s = db.kv_get(_SYMBOLS_KV, None)
    return [str(x) for x in s] if isinstance(s, list) and s else list(_DEFAULT_SYMBOLS)


def symbols() -> list[str]:
    """The symbols this stream subscribes: the configured ones less every TickStream ETF and index
    (owner rule 2026-11-20, MAR-230). An excluded symbol is named in `status()["tickstream_only"]`."""
    return [s for s in configured_symbols() if not _tickstream_only(s)]


def set_symbols(syms: list[str]) -> list[str]:
    clean = [str(x).strip().upper() for x in (syms or []) if str(x).strip()]
    db.kv_set(_SYMBOLS_KV, clean or list(_DEFAULT_SYMBOLS))
    if enabled():                                    # apply live
        restart()
    return symbols()


# --- the in-memory tick store ----------------------------------------------- #
def _set_state(connected: bool, reason: str) -> None:
    with _lock:
        _state["connected"] = connected
        _state["reason"] = reason
        _state["since"] = time.time()
        for h in _timing.values():
            h.break_sequence()                  # an outage is never measured as a slow update


def _epoch(raw: object) -> float | None:
    """A provider timestamp as unix seconds, or None when it is not a finite number.

    Finite matters: `float("nan")` parses, and `max(0.0, now - nan)` is 0.0 — a NaN event time
    would otherwise age to zero and read LIVE."""
    if isinstance(raw, bool) or raw is None:
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) else None


def _new_generation(stop_event: threading.Event | None = None) -> int | None:
    """Take the next connection number, or None when `stop_event` is set. The check and the bump
    hold one lock, so a worker that `stop()` retired cannot retire its successor's quotes."""
    with _lock:
        if stop_event is not None and stop_event.is_set():
            return None
        _generation["n"] += 1
        return _generation["n"]


def _update(symbol: str, price: object, ts: object = None, *, generation: int) -> None:
    """Store one price event of connection `generation`. An event of a retired connection is
    dropped (MAR-253). An event with no price is ignored, as before. A price that is present but
    unusable is kept, so it replaces the older quote, and `_tick_freshness` refuses it with its
    reason. A NaN price is stored as None."""
    if not symbol or price is None:
        return
    with _lock:
        if generation != _generation["n"]:
            return
        received = time.time()
        _ticks[str(symbol)] = {"price": quote_usability.finite_or_none(price), "ts": _epoch(ts),
                               "received_at": received, "gen": generation,
                               "price_problems": tuple(
                                   c for c in (quote_usability.problem(price),) if c)}
        _timing.setdefault(str(symbol), HealthMetrics()).observe(
            "price", local_recv_ts_ns=int(received * 1e9))


def _set_sub(accepted: list[str], rejected: list[str],
             rejected_detail: list[dict] | None = None, *, generation: int | None = None) -> None:
    with _lock:
        if generation is not None and generation != _generation["n"]:
            return                                  # a late reply of a retired socket (MAR-253)
        _sub["accepted"] = list(accepted)
        _sub["rejected"] = list(rejected)
        _sub["rejected_detail"] = [dict(d) for d in (rejected_detail or [])]


def _norm(s: str | None) -> str:
    """Normalize a symbol for cross-form matching: 'EUR/USD'->'EURUSD', 'XAU/USD'->'XAUUSD',
    'AAPL'->'AAPL'. Lets a plan symbol ('EURUSD') match its streamed pair form ('EUR/USD')."""
    return re.sub(r"[^A-Z0-9]", "", str(s or "").upper())


def is_streamed(symbol: str | None) -> bool:
    """Is `symbol` (any form: 'XAUUSD' or 'XAU/USD') one of the configured stream symbols?"""
    want = _norm(symbol)
    return bool(want) and any(_norm(s) == want for s in symbols())


def quote(symbol: str | None, *, now: float | None = None,
          max_age_s: float = _LIVE_MAX_AGE_S) -> dict | None:
    """The streamed quote for `symbol` with the backend's own classification of it, as
    `{symbol, price, freshness}`, or None when streaming is off or no quote for it is held.

    `symbol` may be in either form ('XAUUSD' or 'XAU/USD'); `symbol` in the result is the stream's
    own form. `freshness` is `_tick_freshness` — the ONE rule for "is this quote live" — so this
    and `live_tick` can never disagree. Pure in-memory read."""
    if not enabled():
        return None
    want = _norm(symbol)
    if not want or _tickstream_only(symbol):         # MAR-230: never a Twelve Data ETF or index
        return None
    now = time.time() if now is None else now
    with _lock:
        connected, generation = _state["connected"], _generation["n"]
        hit = next(((sym, dict(t)) for sym, t in _ticks.items() if _norm(sym) == want), None)
    if hit is None:
        return None
    sym, tick = hit
    price = tick.get("price")
    return {"symbol": sym, "price": None if price is None else float(price),
            "freshness": _tick_freshness(connected, tick, symbol=sym, now=now,
                                         generation=generation, max_age_s=max_age_s)}


def live_tick(symbol: str, max_age_s: float = _LIVE_MAX_AGE_S) -> dict | None:
    """Freshest **streamed** tick for `symbol` as `{price, age_s}`, or None unless that tick
    classifies LIVE by `_tick_freshness` — streaming on and connected, the provider's own event
    time within `max_age_s`, and the instrument's market open. Pure in-memory read: the bridge
    the decision surfaces use to prefer a live price over the delayed quote, degrading to None
    (caller falls back) whenever the tick is not live. `age_s` is `_tick_freshness`'s age: our
    receipt age while the provider's minute stamp is current (a live tick always is)."""
    q = quote(symbol, max_age_s=max_age_s)
    if q is None or q["freshness"]["state"] != "live":
        return None
    return {"price": q["price"], "age_s": q["freshness"]["age_seconds"]}


def _iso(ts: float | None) -> str | None:
    """Unix seconds -> UTC ISO-8601 ('...Z'), or None for an unusable timestamp."""
    if not isinstance(ts, (int, float)):
        return None
    try:
        return _dt.datetime.fromtimestamp(float(ts), tz=_dt.UTC).isoformat().replace("+00:00", "Z")
    except (TypeError, ValueError, OSError, OverflowError):
        return None


def _stream_freshness(tick_meta: dict[str, dict]) -> dict:
    """Phase 5 freshness presentation metadata for the stream as a whole (see
    docs/freshness-contract.json), built FROM the per-quote classifications so it
    can never overrule them. It used to take the newest frame in the store: one fresh BTC tick
    then made the whole panel read TRADEABILITY VERIFIED over shut FX quotes.

    * no quote ever received -> unknown (never a fabricated 'live'/'stale' guess);
    * every quote live -> live;
    * some live -> degraded, naming the quotes that are not;
    * none live -> closed when every quote is a closed market's last print, else stale if any
      quote is stale, else unknown.
    `observed_at`/`age_seconds` describe the freshest market time among the quotes."""
    if not tick_meta:
        return freshness_metadata(state="unknown", observed_at=None, age_seconds=None,
                                   provider="twelvedata-ws")
    aged = [m for m in tick_meta.values() if m.get("age_seconds") is not None]
    newest = min(aged, key=lambda m: m["age_seconds"]) if aged else None
    live = [s for s, m in tick_meta.items() if m.get("state") == "live"]
    states = {m.get("state") for m in tick_meta.values()}
    if len(live) == len(tick_meta):
        state = "live"
    elif live:
        state = "degraded"
    elif states == {"closed"}:
        state = "closed"
    elif "stale" in states:
        state = "stale"
    else:
        state = "unknown"
    partial = state == "degraded"
    return freshness_metadata(
        state=state,
        observed_at=newest["observed_at"] if newest else None,
        age_seconds=newest["age_seconds"] if newest else None,
        provider="twelvedata-ws",
        available_sources=len(live) if partial else None,
        required_sources=len(tick_meta) if partial else None,
        missing_sources=[s for s in tick_meta if s not in live] if partial else (),
        tradeability_verified=state == "live",
    )


def _market_for(symbol: str, now: float) -> dict:
    """`session_clock.market_status` for a streamed symbol, on the SAME clock the age uses."""
    from dataservices.symbol_map import stream_market_class
    from services import session_clock

    asset = stream_market_class(symbol)
    if asset is None:
        return {"open": None, "state": "unknown", "reopens_ct": None,
                "note": f"no trading calendar for {symbol}"}
    return session_clock.market_status(asset, _dt.datetime.fromtimestamp(now, tz=_dt.UTC))


def _tick_freshness(connected: bool, tick: dict, *, symbol: str, now: float,
                    generation: int, max_age_s: float = _LIVE_MAX_AGE_S) -> dict:
    """Backend-owned freshness for one streamed quote — the ONE rule for "is this quote live".

    LIVE needs all three, and each failure says which:
    * a provider event time (`ts`) that is not in the future. Missing or implausible -> unknown:
      we received a frame, not when the market printed it;
    * a quote of the current connection with a usable price -> otherwise unknown with
      `rejection` (`services/quote_usability.py`, MAR-253);
    * a connected stream whose quote is at most `max_age_s` old -> otherwise stale. The age is
      measured from OUR receipt while the provider's minute stamp is current (within
      `_STAMP_CURRENT_S`; `age_basis` "receipt"), else from the stamp (`age_basis`
      "provider_stamp"): a re-sent old print can never reset the clock past one minute;
    * the instrument's market OPEN per `session_clock` -> a closed market is `closed` with
      `market_state` set, so the surface can say "closed" instead of "broken feed". A symbol
      with no calendar is unknown: nothing can tell its closure from a stall.

    Adds `received_at` (OUR receipt, kept apart from `observed_at`, the market time),
    `provider_age_seconds` (the stamp's own age), `age_basis`, `market_state`, `reopens_ct`,
    `reason` and `holiday_aware` to the contract shape. The browser renders this verbatim."""
    received = _epoch(tick.get("received_at"))
    ts = _epoch(tick.get("ts"))
    market = _market_for(symbol, now)

    basis: str | None = None
    provider_age: float | None = None

    def out(state: str, reason: str, code: str, *, age: float | None = None) -> dict:
        meta = freshness_metadata(state=state, observed_at=_iso(ts) if age is not None else None,
                                  age_seconds=age, provider="twelvedata-ws",
                                  tradeability_verified=state == "live")
        meta.update({"received_at": _iso(received), "provider_age_seconds": provider_age,
                     "age_basis": basis if age is not None else None,
                     "market_state": market.get("state"),
                     "reopens_ct": market.get("reopens_ct"), "reason": reason,
                     "holiday_aware": False, "rejection": rejected,
                     "user": user_text(code, quote_time=price_time(code, received, ts))})
        return meta

    if tick.get("gen") != generation:
        rejected = quote_usability.rejection("retired_connection")
    else:
        rejected = quote_usability.check(price=tick.get("price"),
                                         problems=tuple(tick.get("price_problems") or ()))
    if received is None:
        return out("unknown", "no quote received", "quote_none_received")
    if ts is None:
        return out("unknown", "the provider sent no event time — the quote's age is unverifiable",
                   "quote_no_time")
    if ts > now + _FUTURE_SKEW_S:
        return out("unknown", "the provider's event time is ahead of the server clock — "
                              "the quote's age is unverifiable", "quote_future_time")
    provider_age = round(max(0.0, now - ts), 1)
    if now - ts <= _STAMP_CURRENT_S:
        basis, age = "receipt", round(max(0.0, now - received), 1)
    else:
        basis, age = "provider_stamp", provider_age
    if rejected is not None:
        return out("unknown", rejected["reason"], rejected["code"], age=age)
    if not connected:
        return out("stale", "stream disconnected — this is the last quote received",
                   "quote_feed_down", age=age)
    if market.get("open") is None:
        return out("unknown", f"{market.get('note')} — a closed market cannot be told from a "
                              "stalled feed", "quote_hours_unknown", age=age)
    if market.get("open") is False:
        return out("closed", f"market closed ({market.get('note') or market.get('state')}) — last "
                              "print, not a live quote (weekly hours; no holiday calendar)",
                   "quote_closed_print", age=age)
    if basis == "provider_stamp":
        return out("stale", f"market open but the quote is {age:.0f}s old by the provider's stamp "
                            f"(received {max(0.0, now - received):.0f}s ago)", "quote_old", age=age)
    if age > max_age_s:
        return out("stale", f"market open but the quote is {age:.0f}s old by our receipt",
                   "quote_old", age=age)
    return out("live", f"market open, the quote is {age:.0f}s old by our receipt (provider "
                       f"minute stamp {provider_age:.0f}s old)", "quote_live", age=age)


def latest() -> dict:
    """Snapshot of the store + connection state (what `GET /stream/latest` returns)."""
    with _lock:
        connected, generation = _state["connected"], _generation["n"]
        ticks = {k: dict(v) for k, v in _ticks.items()}
        for k, tick in ticks.items():
            h = _timing.get(k)
            if h is not None:
                tick["timing"] = {"messages": h.counts["price"],
                                  "receipt_interval": as_ms(h.receipt_interval()),
                                  "event_age": dict(_EVENT_AGE_UNMEASURABLE)}
        result = {
            "connected": connected,
            "reason": _state["reason"],
            "since": _state["since"],
            "symbols": symbols(),
            "ticks": ticks,
            "count": len(_ticks),
            "accepted": list(_sub["accepted"]),
            "rejected": list(_sub["rejected"]),
        }
    # Presentation consumers need measured freshness for EACH quote, not just for the newest
    # quote in the stream-wide envelope. Compute it once against the server clock and add it to
    # the response snapshot. The browser must never derive freshness from Date.now(): a client
    # clock can be skewed, and a quote tile must not look actionable because of local clock error.
    now = time.time()
    for sym, tick in ticks.items():
        tick["freshness"] = _tick_freshness(connected, tick, symbol=sym, now=now,
                                            generation=generation)
        tick.pop("gen", None)                       # internal: the connection number
        tick.pop("price_problems", None)            # internal: read into `rejection`
    # Additive-only: every pre-existing key/value above is unchanged, this is a new key.
    result["freshness"] = _stream_freshness({s: t["freshness"] for s, t in ticks.items()})
    return result


def status() -> dict:
    """Worker status without the full tick payload (for /stream/status + Doctor). Includes the
    provider's accept/reject verdict on the subscribed symbols, so a symbol that never ticks is
    explainable (rejected = not on plan / bad symbol) rather than a mystery. `rejected_detail`
    is each rejected item's fields as the vendor sent them (additive key)."""
    with _lock:
        return {"enabled": enabled(), "connected": _state["connected"], "reason": _state["reason"],
                "since": _state["since"], "symbols": symbols(), "streaming_count": len(_ticks),
                "accepted": list(_sub["accepted"]), "rejected": list(_sub["rejected"]),
                "rejected_detail": [dict(d) for d in _sub["rejected_detail"]],
                "tickstream_only": [s for s in configured_symbols() if _tickstream_only(s)]}


# --- worker ----------------------------------------------------------------- #
class _Connection:
    """The connection number of one SDK socket, which can change while the socket lives.

    The SDK (twelvedata 1.4.0, `websocket.py`) reconnects by itself: `on_error` calls `self_heal`,
    which builds a new socket after 1 s, and `heartbeat` never raises. The worker does not see
    that. After each connect the SDK subscribes again, and Twelve Data answers `subscribe-status`.
    That answer takes a new number (`renew`), so every quote from before it is retired (MAR-253).
    Events come in order through one SDK queue, so a price after the answer is the new socket's."""

    __slots__ = ("gen",)

    def __init__(self, gen: int) -> None:
        self.gen = gen

    def renew(self) -> int | None:
        """A new number, or None when this socket was retired (stopped or replaced) meanwhile."""
        with _lock:
            if self.gen != _generation["n"]:
                return None
            _generation["n"] += 1
            self.gen = _generation["n"]
            return self.gen


class _Worker:
    def __init__(self) -> None:
        self.stop_event = threading.Event()
        self.thread = threading.Thread(target=self._run, name="td-stream", daemon=True)
        self._ws: tds.Session | None = None

    def _on_event(self, event: dict, generation: int | None = None, *,
                  connection: _Connection | None = None) -> None:
        try:
            if not isinstance(event, dict):
                return
            ev = event.get("event")
            if connection is not None:
                generation = connection.renew() if ev == "subscribe-status" else connection.gen
                if generation is None:
                    return                          # a late reply of a retired socket
            if ev == "price":
                if generation is None:              # only the bound socket callback has a number
                    _log.debug("stream: price event without a connection number dropped")
                    return
                self._update_from(event, generation)
            elif ev == "subscribe-status":
                self._sub_status(event, generation)
        except Exception:  # noqa: BLE001 — a bad event must never kill the socket
            _log.debug("stream: bad event", exc_info=True)

    def _update_from(self, event: dict, generation: int) -> None:
        _update(event.get("symbol"), event.get("price"), event.get("timestamp"),
                generation=generation)

    def _sub_status(self, event: dict, generation: int | None = None) -> None:
        """Twelve Data's reply after a subscribe: `success`/`fails` lists of {symbol,...}. We
        record which symbols were accepted vs rejected so the UI/Doctor can explain a dead tile,
        and each rejected item's scalar fields as sent (text cut at `_DETAIL_TEXT_MAX`)."""
        def _items(items: Any) -> list[dict]:
            return [i for i in (items or []) if isinstance(i, dict) and i.get("symbol")]

        def _kept(v: Any) -> bool:
            # A NaN or infinite float is dropped: the JSON response refuses it (allow_nan=False).
            if isinstance(v, float):
                return math.isfinite(v)
            return v is None or isinstance(v, (str, int, bool))

        def _scalar(v: Any) -> Any:
            return v[:_DETAIL_TEXT_MAX] if isinstance(v, str) else v

        fails = _items(event.get("fails"))
        accepted = [str(i.get("symbol")) for i in _items(event.get("success"))]
        rejected = [str(i.get("symbol")) for i in fails]
        detail = [{str(k): _scalar(v) for k, v in i.items() if _kept(v)} for i in fails]
        _set_sub(accepted, rejected, detail, generation=generation)
        if rejected:
            _log.warning("stream: Twelve Data rejected %d symbol(s): %s (accepted: %s)",
                         len(rejected), detail, accepted or "none")

    def _run(self) -> None:
        try:
            conn = tds.connector()
        except tds.TwelveDataStreamUnavailable as exc:   # no key, or the SDK is not installed
            _set_state(False, str(exc))
            return
        syms = symbols()
        while not self.stop_event.is_set():
            # Retires the last connection's quotes. A reconnect inside the SDK is seen through its
            # `subscribe-status` answer (`_Connection`).
            generation = _new_generation(self.stop_event)
            if generation is None:
                return
            try:
                on_event = functools.partial(self._on_event, connection=_Connection(generation))
                self._ws = conn.open(syms, on_event)
                self._ws.connect()
                _set_state(True, "streaming")
                # Keep the socket alive; heartbeat until asked to stop or it drops.
                while not self.stop_event.wait(10):
                    self._ws.heartbeat()
                self._ws.disconnect()
                return
            except Exception as exc:  # noqa: BLE001 — reconnect on any socket/tier error
                _set_state(False, f"disconnected ({type(exc).__name__}); retrying")
                _log.warning("stream worker error: %s", exc)
                # MAR-260: the next loop opens a new socket, so close this one first. Otherwise each
                # failed heartbeat can leave an old SDK socket and its thread subscribed.
                self._close_socket()
                if self.stop_event.wait(_RECONNECT_BACKOFF_S):
                    return

    def _close_socket(self) -> None:
        """Disconnect the current socket, if any. A failure to disconnect is ignored: the socket is
        already broken, and the reconnect must still run."""
        ws, self._ws = self._ws, None
        if ws is None:
            return
        try:
            ws.disconnect()
        except Exception:  # noqa: BLE001
            pass

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        self._close_socket()


def start() -> None:
    """Start the worker if streaming is enabled. Safe/no-op otherwise (degraded state)."""
    global _worker
    if _worker is not None:
        return
    if not enabled():
        _set_state(False, "streaming disabled (stream:enabled=false)")
        return
    _worker = _Worker()
    _worker.start()


def stop() -> None:
    global _worker
    if _worker is not None:
        _worker.stop()
        _worker = None
    with _lock:
        _ticks.clear()
        _timing.clear()
        _generation["n"] += 1                      # a late callback of the stopped worker is dropped
        _sub["accepted"], _sub["rejected"], _sub["rejected_detail"] = [], [], []
    _set_state(False, "stopped")


def restart() -> None:
    stop()
    start()


def set_enabled(on: bool) -> bool:
    db.kv_set(_ENABLED_KV, bool(on))
    restart() if on else stop()
    return bool(on)
