"""Spot forex quotes from the OANDA v20 pricing stream (owner decision 2026-11-14, MAR-179).

A sibling of `services/stream.py` (the Twelve Data quote stream) with the same freshness contract.
The worker connects only when the kv switch `oanda_stream:enabled` is on (default OFF) and the
adapter has a token and an account id. Otherwise it stays DEGRADED: no connection, an empty store,
and a reason on `/oanda/stream/status`. `services/actionability.py` reads this store for the live
quote of every `forex` row (owner decision 2026-11-16, MAR-219). No verdict, entry plan or morning
run reads it.

The provider half (the token, the host, the HTTP request, the frame parser) is
`providers/oanda/stream.py`, reached through `dataservices/oanda_quotes.py` (hard rule 3). This module
keeps the state machine: the tick store, the published reason, reconnect and backoff.

Freshness (hard rule 4): `live` needs a connected stream, a vendor price marked tradeable, the
forex calendar open, the vendor's own stamp within `_LIVE_MAX_AGE_S`, and OUR receipt within
`_LIVE_MAX_AGE_S`. The vendor sends the last print on connect (`snapshot`), also on a weekend: its
stamp is then days old, `tradeable` is false, and the quote reads `delayed`, never `live`.
"""
from __future__ import annotations

import datetime as _dt
import logging
import math
import threading
import time
from collections import Counter
from decimal import Decimal
from time import monotonic as _monotonic
from typing import Any

from app import db
from dataservices import forex_bars as fxb
from dataservices import oanda_quotes as ods
from dataservices import oanda_recording as orec
from marketdata.bars import Bar, BarBuilder, Event
from marketdata.lineage import Mark
from services import quote_usability
from services.freshness import freshness_metadata
from services.user_text import price_time, user_text

_log = logging.getLogger("uvicorn.error")

_ENABLED_KV = "oanda_stream:enabled"
_RECONNECT_BACKOFF_S = 15
#: The vendor refused the request (a 4xx). A new try every 15 s with the same token is pointless.
_REFUSED_BACKOFF_S = 60
#: The same boundary `services/stream.py` uses for "fresh enough to trade against".
_LIVE_MAX_AGE_S = 20.0
#: How far past our clock a vendor stamp may be before the quote's age is unverifiable.
_FUTURE_SKEW_S = 5.0

_lock = threading.Lock()
# symbol -> {bid, ask, mid, ts, received_at, tradeable}. `ts` is the VENDOR's price time;
# `received_at` is when WE got the frame. Both are kept apart and both are shown.
_ticks: dict[str, dict] = {}
_heartbeat: dict[str, float | None] = {"ts": None, "received_at": None}
_state: dict[str, Any] = {"connected": False, "reason": "not started", "since": None}
_worker: _Worker | None = None
#: The current connection's number (MAR-253). Each connect, stop and restart takes a new one. A
#: quote of an older number is retired, and a late frame of an older number is dropped.
_generation: dict[str, int] = {"n": 0}
#: Raw frames and bytes received since the process started (MAR-304). Never reset on a reconnect or
#: `stop()`, so two reads 24 h apart give the frames and bytes of that day.
_raw: dict[str, Any] = {"frames": 0, "bytes": 0, "since": None}
#: The raw recording (MAR-304 step 3b). The recording thread opens the recorder and retries every
#: `_OPEN_RETRY_FAST_S` for `_OPEN_FAST_WINDOW_S`, then every `_OPEN_RETRY_SLOW_S`.
_RECORDING_PUMP_S = 0.5
_OPEN_RETRY_FAST_S = 1.0
_OPEN_FAST_WINDOW_S = 30.0
_OPEN_RETRY_SLOW_S = 30.0
_STORAGE_TTL_S = 10.0
_storage: dict[str, Any] = {"at": 0.0, "key": None, "by_date": None}
#: The 1-minute bid/ask bars (MAR-304 step 3c). Closed live bars wait in `pending` for the verifier.
#: A symbol keeps at most `PENDING_MAX` live bars there. The verifier runs every `VERIFY_EVERY_S`.
PENDING_MAX = 2_880
VERIFY_EVERY_S = 30
_VERIFY_JOIN_S = 10
_BAR_SOURCE = "oanda-live"


# --- config (kv-backed) ----------------------------------------------------- #
def enabled() -> bool:
    return bool(db.kv_get(_ENABLED_KV, False))


def symbols() -> list[str]:
    return list(ods.DEFAULT_SYMBOLS)


# --- the in-memory store ----------------------------------------------------- #
def _set_state(connected: bool, reason: str) -> None:
    with _lock:
        _state["connected"] = connected
        _state["reason"] = reason
        _state["since"] = time.time()


def _epoch(raw: object) -> float | None:
    if isinstance(raw, bool) or raw is None:
        return None
    try:
        value = float(raw)  # type: ignore[arg-type]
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


def _minute(ts_s: int, _interval: str) -> tuple[int, int]:
    """The UTC minute `[ts - ts % 60, +60)` that holds the second `ts_s`."""
    start = ts_s - ts_s % 60
    return start, start + 60


class _Bars:
    """The 1-minute bid/ask bars of one worker. The module `_lock` guards every field.

    The stream thread folds quotes into `builder` and hands closed bars to `pending`. Only the
    verifier thread reads REST and writes SQLite, and it does so outside the lock."""

    def __init__(self) -> None:
        self.builder = BarBuilder("1m", window_fn=_minute, market="forex", source=_BAR_SOURCE,
                                  sides=False)
        self.pending: dict[str, dict[int, Bar | None]] = {}
        self.counter: Counter = Counter()
        self.generation: int | None = None
        #: The first minute of the current connection. A bar that starts at or before it is partial.
        self.startup_s: int | None = None
        #: The first minute of the first connection of this worker. It seeds the read cursor of a
        #: symbol that has no stored row.
        self.first_startup_s: int | None = None
        self.store: fxb.ForexBarStore | None = None
        self.verifier: dict[str, Any] = {"state": None, "last_pass_at": None, "last_error": None,
                                         "rest_errors": 0, "written": 0, "rest_missing": 0,
                                         "incomplete": 0, "gap_skipped": 0}

    def counts(self) -> dict[str, int]:
        """The builder counter and the hand-off counter, as one dict."""
        return dict(self.builder.counter + self.counter)

    def _begin_locked(self, generation: int, now: float, vendor_ts: float | None) -> None:
        """The first minute of a connection is the later of our receipt minute and the vendor
        minute. An older vendor stamp (the connect snapshot) cannot move it back."""
        if generation != self.generation:
            self.generation = generation
            first = int(now) if vendor_ts is None else max(int(now), int(vendor_ts))
            self.startup_s = _minute(first, "1m")[0]
            if self.first_startup_s is None:
                self.first_startup_s = self.startup_s

    def hand_off_locked(self, bars: list[Bar], *, usable: bool = True) -> None:
        """Move closed bars to `pending`. A partial bar goes in as None, so its REST candle is
        stored as "no live bar". `usable=False` marks bars that a dropped connection cut short."""
        for bar in bars:
            pend = self.pending.setdefault(bar.symbol, {})
            if self.startup_s is not None and bar.start_s <= self.startup_s:
                self.counter["startup_partial"] += 1
                pend[bar.start_s] = None
                continue
            if not usable:
                self.counter["cut_short"] += 1
                pend[bar.start_s] = None
                continue
            pend[bar.start_s] = bar
            live = [start for start, b in pend.items() if b is not None]
            if len(live) > PENDING_MAX:
                pend[min(live)] = None               # the minute stays pending with no live bar
                self.counter["pending_dropped"] += 1

    def cut_locked(self) -> None:
        """The connection ended. Close every forming bar and hand it off as None (`cut_short`).
        A later quote for a cut minute is then late, so a cut minute never becomes usable."""
        ends = [bar.end_s for sym in symbols() if (bar := self.builder.forming(sym)) is not None]
        if ends:
            self.hand_off_locked(self.builder.close_through(max(ends)), usable=False)

    def on_price_locked(self, frame: dict, generation: int, now: float) -> None:
        self._begin_locked(generation, now, _epoch(frame.get("time")))
        if frame.get("tradeable") is not True:
            self.counter["not_tradeable"] += 1
            return
        bid, ask = frame.get("bid"), frame.get("ask")
        if bid is None or ask is None:
            self.counter["one_side"] += 1
            return
        if quote_usability.check(bid=bid, ask=ask, two_sided=True,
                                 problems=tuple(frame.get("price_problems") or ())) is not None:
            self.counter["unusable"] += 1
            return
        ts = _epoch(frame.get("time"))
        if ts is None:
            self.counter["no_time"] += 1
            return
        event = Event(str(frame.get("symbol")), int(Decimal(repr(ts)) * 1_000_000),
                      bid=Decimal(repr(float(bid))), ask=Decimal(repr(float(ask))))
        self.hand_off_locked(self.builder.add(event))

    def on_beat_locked(self, frame: dict, generation: int, now: float) -> None:
        ts = _epoch(frame.get("time"))
        self._begin_locked(generation, now, ts)
        if ts is not None:
            self.hand_off_locked(self.builder.close_through(int(ts)))


def _update(frame: dict, generation: int, bars: _Bars | None = None, *,
            now: float | None = None) -> None:
    """Store one PRICE frame of connection `generation`. A frame without our symbol is dropped. A
    frame of a retired connection is dropped (MAR-253). A frame with no price at all is ignored,
    as before. A frame with a price that is present but unusable, or with one side only, is kept,
    so it replaces the older quote, and `_tick_freshness` refuses it with its reason.

    With `bars`, a frame of the current connection also goes to the minute-bar builder."""
    symbol = frame.get("symbol")
    if not symbol:
        return
    bid, ask = frame.get("bid"), frame.get("ask")
    problems = tuple(frame.get("price_problems") or ())
    raw = tuple(c for c in (quote_usability.problem(bid), quote_usability.problem(ask)) if c)
    now = time.time() if now is None else now
    with _lock:
        if generation != _generation["n"]:
            return
        if bars is not None:
            bars.on_price_locked(frame, generation, now)
        if bid is None and ask is None and not problems:
            return                                  # no price at all: ignored, as before
        _ticks[str(symbol)] = {"bid": quote_usability.finite_or_none(bid),
                               "ask": quote_usability.finite_or_none(ask),
                               "mid": quote_usability.finite_or_none(frame.get("mid")),
                               "ts": _epoch(frame.get("time")), "received_at": now,
                               "tradeable": frame.get("tradeable"), "gen": generation,
                               "price_problems": (*problems, *raw)}


def _beat(frame: dict, generation: int | None = None, bars: _Bars | None = None, *,
          now: float | None = None) -> None:
    """Store one heartbeat. With `bars`, it also closes every minute that ended before its time."""
    now = time.time() if now is None else now
    with _lock:
        if generation is not None and generation != _generation["n"]:
            return                                  # a late heartbeat of a retired connection
        _heartbeat["ts"] = _epoch(frame.get("time"))
        _heartbeat["received_at"] = now
        if bars is not None and generation is not None:
            bars.on_beat_locked(frame, generation, now)


def _iso(ts: float | None) -> str | None:
    if not isinstance(ts, (int, float)):
        return None
    try:
        return _dt.datetime.fromtimestamp(float(ts), tz=_dt.UTC).isoformat().replace("+00:00", "Z")
    except (TypeError, ValueError, OSError, OverflowError):
        return None


def _market_for(symbol: str, now: float) -> dict:
    """`session_clock.market_status` for a streamed pair, on the SAME clock the age uses. The map
    takes the slash form ('GBP/USD'), the one map for every stream."""
    from dataservices.symbol_map import stream_market_class
    from services import session_clock

    s = str(symbol or "").upper()
    asset = stream_market_class(f"{s[:3]}/{s[3:]}") if len(s) == 6 else None
    if asset is None:
        return {"open": None, "state": "unknown", "reopens_ct": None,
                "note": f"no trading calendar for {symbol}"}
    return session_clock.market_status(asset, _dt.datetime.fromtimestamp(now, tz=_dt.UTC))


def _tick_freshness(connected: bool, tick: dict, *, symbol: str, now: float,
                    generation: int, max_age_s: float = _LIVE_MAX_AGE_S) -> dict:
    """Backend-owned freshness for one streamed quote — the ONE rule for "is this quote live".

    * no receipt or no vendor time -> `unknown`;
    * a vendor time ahead of our clock -> `unknown`;
    * a quote of a retired connection, or an unusable price -> `unknown` with `rejection`
      (`services/quote_usability.py`, MAR-253);
    * disconnected -> `stale` (the last quote received);
    * the vendor marks the price not tradeable -> `delayed` (a closed market's last print);
    * no tradeable flag at all -> `unknown` (missing is not tradeable);
    * the forex calendar says closed -> `delayed`; no calendar -> `unknown`;
    * the vendor stamp or our receipt older than `max_age_s` -> `stale`;
    * else `live`. `age_seconds` is OUR receipt age; `provider_age_seconds` is the stamp's age.
    """
    received = _epoch(tick.get("received_at"))
    ts = _epoch(tick.get("ts"))
    market = _market_for(symbol, now)
    provider_age: float | None = None

    def out(state: str, reason: str, code: str, *, age: float | None = None) -> dict:
        meta = freshness_metadata(state=state, observed_at=_iso(ts) if age is not None else None,
                                  age_seconds=age, provider=ods.PROVIDER,
                                  tradeability_verified=state == "live")
        meta.update({"received_at": _iso(received), "provider_age_seconds": provider_age,
                     "age_basis": "receipt" if age is not None else None,
                     "tradeable": tick.get("tradeable"),
                     "market_state": market.get("state"), "reopens_ct": market.get("reopens_ct"),
                     "reason": reason, "holiday_aware": False, "rejection": rejected,
                     "user": user_text(code, quote_time=price_time(code, received, ts))})
        return meta

    if tick.get("gen") != generation:
        rejected = quote_usability.rejection("retired_connection")
    else:
        rejected = quote_usability.check(bid=tick.get("bid"), ask=tick.get("ask"), two_sided=True,
                                         problems=tuple(tick.get("price_problems") or ()))
    if received is None:
        return out("unknown", "no quote received", "quote_none_received")
    if ts is None:
        return out("unknown", "the vendor sent no price time — the quote's age is unverifiable",
                   "quote_no_time")
    if ts > now + _FUTURE_SKEW_S:
        return out("unknown", "the vendor's price time is ahead of the server clock — the quote's "
                              "age is unverifiable", "quote_future_time")
    provider_age = round(max(0.0, now - ts), 1)
    age = round(max(0.0, now - received), 1)
    if rejected is not None:
        return out("unknown", rejected["reason"], rejected["code"], age=age)
    if not connected:
        return out("stale", "stream disconnected — this is the last quote received",
                   "quote_feed_down", age=age)
    if tick.get("tradeable") is False:
        return out("closed", "the vendor marks this price not tradeable (a halt or a holiday close). "
                             "It is the last print, not a live quote", "quote_marked_not_tradeable", age=age)
    if tick.get("tradeable") is not True:
        return out("unknown", "the vendor sent no tradeable flag — missing is not tradeable",
                   "quote_no_tradeable_flag", age=age)
    if market.get("open") is None:
        return out("unknown", f"{market.get('note')} — a closed market cannot be told from a "
                              "stalled feed", "quote_hours_unknown", age=age)
    if market.get("open") is False:
        return out("closed", f"market closed ({market.get('note') or market.get('state')}) — last "
                              "print, not a live quote (weekly hours; no holiday calendar)",
                   "quote_closed_print", age=age)
    if provider_age > max_age_s:
        return out("stale", f"market open but the vendor's price time is {provider_age:.0f}s old "
                            f"(received {age:.0f}s ago)", "quote_old", age=age)
    if age > max_age_s:
        return out("stale", f"market open but the quote is {age:.0f}s old by our receipt",
                   "quote_old", age=age)
    return out("live", f"market open, the quote is {age:.0f}s old by our receipt (vendor price "
                       f"time {provider_age:.0f}s old)", "quote_live", age=age)


def quote(symbol: str | None, *, now: float | None = None,
          max_age_s: float = _LIVE_MAX_AGE_S) -> dict | None:
    """The streamed quote for `symbol` ('GBPUSD' or 'GBP/USD') with its classification, as
    `{symbol, bid, ask, mid, provider, freshness}`, or None when the stream is off or holds no quote.
    Pure in-memory read. `services/actionability.py` is the one reader (MAR-219)."""
    if not enabled():
        return None
    want = str(symbol or "").upper().replace("/", "").replace("_", "")
    if not want:
        return None
    now = time.time() if now is None else now
    with _lock:
        connected, generation = _state["connected"], _generation["n"]
        tick = dict(_ticks[want]) if want in _ticks else None
    if tick is None:
        return None
    return {"symbol": want, "bid": tick["bid"], "ask": tick["ask"], "mid": tick["mid"],
            "provider": ods.PROVIDER,
            "freshness": _tick_freshness(connected, tick, symbol=want, now=now,
                                         generation=generation, max_age_s=max_age_s)}


def latest() -> dict:
    """Snapshot of the store + connection state (what `GET /oanda/stream/latest` returns). Every
    quote carries its own freshness, computed here against the server clock, never in a browser."""
    with _lock:
        connected, generation = _state["connected"], _generation["n"]
        ticks = {k: dict(v) for k, v in _ticks.items()}
        beat = dict(_heartbeat)
        result = {"connected": connected, "reason": _state["reason"], "since": _state["since"],
                  "provider": ods.PROVIDER, "symbols": symbols(), "count": len(ticks)}
    now = time.time()
    for sym, tick in ticks.items():
        tick["freshness"] = _tick_freshness(connected, tick, symbol=sym, now=now,
                                            generation=generation)
        tick.pop("gen", None)                       # internal: the connection number
        tick.pop("price_problems", None)            # internal: read into `rejection`
    result["ticks"] = ticks
    hb_recv = _epoch(beat.get("received_at"))
    result["heartbeat"] = {"received_at": _iso(hb_recv), "time": _iso(_epoch(beat.get("ts"))),
                           "age_seconds": round(max(0.0, now - hb_recv), 1) if hb_recv else None}
    return result


def _count_raw(n: int, now: float | None = None) -> None:
    """Add one received line of `n` bytes to the raw counters."""
    with _lock:
        _raw["frames"] += 1
        _raw["bytes"] += n
        if _raw["since"] is None:
            _raw["since"] = time.time() if now is None else now


def _bytes_by_date(rec: orec.OandaRecorder) -> dict | None:
    """Bytes per UTC date of closed chunks, read from disk at most every 10 s. None when the read
    fails: the counters stay, the figure is missing."""
    now = _monotonic()
    with _lock:
        if _storage["key"] is rec and now - _storage["at"] < _STORAGE_TTL_S:
            return _storage["by_date"]
    try:
        from marketdata.recorder import storage_report

        days = storage_report(rec.recorder.feed_dir).get("closed_by_utc_date", {})
        by_date: dict | None = {d: v.get("bytes", 0) for d, v in days.items()}
    except Exception:  # noqa: BLE001
        by_date = None
    with _lock:
        _storage.update(at=now, key=rec, by_date=by_date)
    return by_date


def _recording_status() -> dict | None:
    """None when the stream is off. Never raises."""
    worker = _worker
    try:
        return worker.recording_status() if worker is not None else None
    except Exception:  # noqa: BLE001
        _log.debug("oanda stream: recording status failed", exc_info=True)
        return None


def forming_bar(symbol: str, *, now: float | None = None) -> dict | None:
    """The forming 1-minute bid/ask bar of `symbol` as decimal text, or None when there is none.

    `state` is `forming`, or `stale` when the stream is down or the bar's last quote is older than
    `_LIVE_MAX_AGE_S`. A live bar is never stored. Only the verifier stores the REST candle."""
    worker = _worker
    if worker is None:
        return None
    now = time.time() if now is None else now
    with _lock:
        bar = worker.bars.builder.forming(str(symbol or "").upper().replace("/", "").replace("_", ""))
        connected = _state["connected"]
    if bar is None:
        return None
    out: dict[str, Any] = {f: None if getattr(bar, f) is None else str(getattr(bar, f))
                           for f in fxb.FIELDS}
    fresh = connected and now - bar.last_ts_us / 1_000_000 <= _LIVE_MAX_AGE_S
    out.update(start_s=bar.start_s, state="forming" if fresh else "stale", source=_BAR_SOURCE)
    return out


def stored_bars(symbol: str, from_s: int, to_s: int) -> list[dict]:
    """The verified minutes of `symbol` in `[from_s, to_s)`, oldest first. Uses the worker's store
    when it is open, else the one store path. The store keys rows by the builder form 'EURUSD'."""
    worker = _worker
    store = None
    if worker is not None:
        with _lock:
            store = worker.bars.store
    if store is None:
        store = fxb.ForexBarStore(fxb.default_path())
    return store.bars(str(symbol or "").upper().replace("/", "").replace("_", ""), from_s, to_s)


def _bars_status(worker: _Worker | None) -> dict | None:
    """The bars block of `status()`. None when the stream is off. `today` is None when the store
    is not open or its read fails: missing is not zero. No fault is set from the counts."""
    if worker is None:
        return None
    b = worker.bars
    with _lock:
        block: dict[str, Any] = {
            "forming": sum(1 for s in symbols() if b.builder.forming(s) is not None),
            "pending": sum(len(p) for p in b.pending.values()),
            "counter": b.counts(), "verifier": dict(b.verifier), "bound": None}
        store = b.store
    block["today"] = None
    if store is not None:
        try:
            block["today"] = store.day_counts(_dt.datetime.fromtimestamp(time.time(), tz=_dt.UTC).date())
        except Exception:  # noqa: BLE001
            _log.debug("oanda stream: bar counts failed", exc_info=True)
    return block


def status() -> dict:
    """Worker status without the tick payload (for `/oanda/stream/status`)."""
    recording = _recording_status()
    bars = _bars_status(_worker)
    with _lock:
        hb = _epoch(_heartbeat.get("received_at"))
        return {"enabled": enabled(), "connected": _state["connected"], "reason": _state["reason"],
                "since": _state["since"], "provider": ods.PROVIDER, "symbols": symbols(),
                "streaming_count": len(_ticks),
                "heartbeat_age_seconds": round(max(0.0, time.time() - hb), 1) if hb else None,
                "raw": dict(_raw), "recording": recording, "bars": bars}


# --- worker ----------------------------------------------------------------- #
class _Worker:
    def __init__(self, *, store: fxb.ForexBarStore | None = None, read: Any = None) -> None:
        self.stop_event = threading.Event()
        # The minute bars and the verifier. A new worker starts with a new builder and pending.
        self.bars = _Bars()
        self.bars.store = store
        self._read = read                            # None: `verify_pass` reads OANDA REST
        self._verify_stop = threading.Event()
        self._verify_thread: threading.Thread | None = None
        # The newest decided minute of each symbol. Only the verifier thread reads or writes it.
        self._cursor: dict[str, int] = {}
        self.thread = threading.Thread(target=self._run, name="oanda-stream", daemon=True)
        self._session: ods.Session | None = None
        # The raw recording. `_mlock` guards `_rec`, the counters and the mark flags.
        # `_rec` is the recorder that takes lines. It is None before the open and after the close.
        # `_status_rec` keeps the last recorder for the status block after the close.
        self._mlock = threading.Lock()
        self._rec: orec.OandaRecorder | None = None
        self._status_rec: orec.OandaRecorder | None = None
        self._rec_state: str | None = None           # None, "opening", "open", "stopped"
        self._open_error: str | None = None
        self._unrecorded = 0                         # lines that came before the recorder opened
        self._unrecorded_after_close = 0             # lines that came after the recorder closed
        self._connected = False
        self._start_written = False
        self._count_reported = False
        self._rec_stop = threading.Event()
        self._rec_thread: threading.Thread | None = None

    # --- the raw recording: no call here may raise into the stream, none waits on the disk ---
    def recording_state(self) -> str | None:
        return self._rec_state

    def recording_status(self) -> dict | None:
        with self._mlock:
            state, rec = self._rec_state, self._status_rec
            block: dict[str, Any] = {"state": state, "open_error": self._open_error,
                                     "unrecorded_before_open": self._unrecorded,
                                     "unrecorded_after_close": self._unrecorded_after_close}
        if state is None:
            return None
        block["bytes_by_date"] = None
        if rec is not None:
            try:
                block.update(rec.status())
            except Exception:  # noqa: BLE001
                pass
            block["bytes_by_date"] = _bytes_by_date(rec)
        return block

    def _start_recording(self) -> None:
        try:
            self._rec_state = "opening"
            self._rec_thread = threading.Thread(target=self._record_loop, name="oanda-recording",
                                                daemon=True)
            self._rec_thread.start()
        except Exception as exc:  # noqa: BLE001
            self._open_error = type(exc).__name__
            self._rec_state = "stopped"
            _log.warning("oanda stream: recording not started (%s)", type(exc).__name__)

    def _open_recorder(self) -> orec.OandaRecorder | None:
        began = _monotonic()
        while not self._rec_stop.is_set():
            try:
                return orec.build(symbols())
            except Exception as exc:  # noqa: BLE001 - RecorderBusy while an old run closes, or a disk error
                self._open_error = type(exc).__name__
            fast = _monotonic() - began < _OPEN_FAST_WINDOW_S
            if self._rec_stop.wait(_OPEN_RETRY_FAST_S if fast else _OPEN_RETRY_SLOW_S):
                break
        return None

    def _record_loop(self) -> None:
        rec = self._open_recorder()
        if rec is not None:
            with self._mlock:
                self._rec, self._status_rec = rec, rec
                self._rec_state, self._open_error = "open", None
                if self._connected:                  # the stream is up: this is the run's first mark
                    self._connect_mark_locked()
            while not self._rec_stop.wait(_RECORDING_PUMP_S):
                try:
                    rec.pump()
                except Exception:  # noqa: BLE001
                    _log.debug("oanda stream: recording pump failed", exc_info=True)
            with self._mlock:                        # no line can reach the recorder after this
                self._rec = None
            try:
                rec.close("worker stopped")
            except Exception:  # noqa: BLE001
                _log.debug("oanda stream: recording close failed", exc_info=True)
        self._rec_state = "stopped"

    def _stop_recording(self) -> None:
        self._rec_stop.set()
        thread = self._rec_thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=10)

    def _offer(self, line: str) -> None:
        try:
            # The offer stays under `_mlock`, so the close never starts between the read and the
            # offer. `offer` only appends to a queue. It never waits on the disk.
            with self._mlock:
                rec = self._rec
                if rec is not None:
                    rec.offer(line, time.time_ns())
                elif self._status_rec is None:
                    self._unrecorded += 1
                else:
                    self._unrecorded_after_close += 1
        except Exception:  # noqa: BLE001
            pass

    def _connect_mark_locked(self) -> None:
        """START for the run's first mark, RECONNECT after. The first mark carries the count of lines
        that came before the recorder opened."""
        detail: dict[str, Any] = {}
        if not self._count_reported:
            detail["unrecorded_before_open"] = self._unrecorded
            self._count_reported = True
        kind = Mark.RECONNECT if self._start_written else Mark.START
        self._start_written = True
        self._rec.mark(kind, time.time_ns(), **detail)

    def _mark_connected(self) -> None:
        try:
            with self._mlock:
                self._connected = True
                if self._rec is not None:
                    self._connect_mark_locked()
        except Exception:  # noqa: BLE001
            pass

    def _mark_disconnected(self, reason: str) -> None:
        try:
            with self._mlock:
                self._connected = False
                if self._rec is not None:
                    self._rec.mark(Mark.DISCONNECT, time.time_ns(), reason=reason)
        except Exception:  # noqa: BLE001
            pass

    # --- the verifier: the only place that reads REST and writes SQLite for the bars ---
    def _start_verifier(self) -> None:
        try:
            with _lock:
                self.bars.verifier["state"] = "running"
            self._verify_thread = threading.Thread(target=self._verify_loop,
                                                   name="oanda-bar-verifier", daemon=True)
            self._verify_thread.start()
        except Exception as exc:  # noqa: BLE001 - the stream runs without the verifier
            with _lock:
                self.bars.verifier.update(state="stopped", last_error=type(exc).__name__)
            _log.warning("oanda stream: bar verifier not started (%s)", type(exc).__name__)

    def _verify_loop(self) -> None:
        try:
            while not self._verify_stop.wait(VERIFY_EVERY_S):
                self._verify_once()
        finally:
            with _lock:
                self.bars.verifier["state"] = "stopped"

    def _stop_verifier(self) -> None:
        self._verify_stop.set()
        thread = self._verify_thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=_VERIFY_JOIN_S)

    def _verify_once(self, now: float | None = None) -> None:
        """One pass. Under the lock: close the due minutes and copy pending. Outside the lock: read
        REST and store. Under the lock again: drop only the minutes that the pass decided."""
        b = self.bars
        try:
            now = time.time() if now is None else now
            with _lock:
                # A bar closed here is usable only while the current connection is up.
                live = _state["connected"] and b.generation == _generation["n"]
                b.hand_off_locked(b.builder.close_through(int(now)), usable=live)
                work = {sym: dict(b.pending.get(sym, {})) for sym in {*symbols(), *b.pending}}
                first_startup = b.first_startup_s
            taken = {sym: set(p) for sym, p in work.items()}
            store = b.store
            if store is None:
                store = fxb.ForexBarStore(fxb.default_path())
                with _lock:
                    b.store = store
            self._seed_cursors(store, work, first_startup)
            kw = {} if self._read is None else {"read": self._read}
            result = fxb.verify_pass(store, work, now_s=int(now), cursors=self._cursor, **kw)
            with _lock:
                for sym, starts in taken.items():
                    pend = b.pending.get(sym, {})
                    for start in starts - set(work[sym]):
                        pend.pop(start, None)
                v = b.verifier
                for key in ("written", "rest_errors", "rest_missing", "incomplete", "gap_skipped"):
                    v[key] += result[key]
                v["last_error"] = result["last_error"]
                v["last_pass_at"] = now
        except Exception as exc:  # noqa: BLE001 - the verifier never stops, and pending stays
            with _lock:
                b.verifier["last_error"] = type(exc).__name__
            _log.debug("oanda stream: bar verifier failed", exc_info=True)

    def _seed_cursors(self, store: fxb.ForexBarStore, symbols_: Any, first_startup: int | None) -> None:
        """Give each symbol without a cursor its newest stored minute. With no stored row, the
        cursor is the minute before the first startup minute, so the first minute read is that one.
        Without either, the symbol has no cursor yet."""
        for sym in symbols_:
            if sym in self._cursor:
                continue
            newest = store.newest_start(sym)
            if newest is None and first_startup is not None:
                newest = first_startup - 60
            if newest is not None:
                self._cursor[sym] = newest

    def _cut_bars(self) -> None:
        """The connection ended: no forming bar of it may become a usable live bar."""
        try:
            with _lock:
                self.bars.cut_locked()
        except Exception:  # noqa: BLE001 - a bar fault never stops the stream
            _log.debug("oanda stream: bar cut failed", exc_info=True)

    def _on_frame(self, frame: dict, generation: int) -> None:
        try:
            kind = frame.get("type")
            if kind == "price":
                _update(frame, generation, self.bars)
            elif kind == "heartbeat":
                _beat(frame, generation, self.bars)
        except Exception:  # noqa: BLE001 — a bad frame must never kill the stream
            _log.debug("oanda stream: bad frame", exc_info=True)

    def _run(self) -> None:
        try:
            conn = ods.connector()
        except ods.OandaStreamUnavailable as exc:   # no token, no account id or a bad env
            _set_state(False, str(exc))
            return
        instruments = [ods.instrument_for(s) for s in symbols()]
        self._start_recording()
        self._start_verifier()
        try:
            self._loop(conn, instruments)
        finally:
            self._stop_verifier()
            self._stop_recording()

    def _loop(self, conn: Any, instruments: list[str]) -> None:
        while not self.stop_event.is_set():
            backoff = _RECONNECT_BACKOFF_S
            connected = False
            generation = _new_generation(self.stop_event)   # retires the last connection's quotes
            if generation is None:
                return
            try:
                self._session = conn.open(instruments)
                if self.stop_event.is_set():      # stopped while connecting: never publish "streaming"
                    return
                _set_state(True, "streaming")
                self._mark_connected()
                connected = True
                for frame in self._session.events(on_raw=_count_raw, on_line=self._offer):
                    if self.stop_event.is_set():
                        break
                    self._on_frame(frame, generation)
                if self.stop_event.is_set():
                    return
                _set_state(False, "stream ended; retrying")
                self._mark_disconnected("stream ended; retrying")
            except ods.OandaStreamHTTPError as exc:
                reason = f"refused (OANDA HTTP {exc.status}); retrying"
                _set_state(False, reason)
                if connected:
                    self._mark_disconnected(reason)
                _log.warning("oanda stream refused: HTTP %s", exc.status)
                backoff = _REFUSED_BACKOFF_S
            except Exception as exc:  # noqa: BLE001 — reconnect on any transport error
                if self.stop_event.is_set():
                    return
                reason = f"disconnected ({type(exc).__name__}); retrying"
                _set_state(False, reason)
                if connected:
                    self._mark_disconnected(reason)
                _log.warning("oanda stream worker error: %s", type(exc).__name__)
            finally:
                self._close_session()
                if connected:                     # the connection ended: cut its forming bars
                    self._cut_bars()
            if self.stop_event.wait(backoff):
                return

    def _close_session(self) -> None:
        session, self._session = self._session, None
        if session is not None:
            try:
                session.close()
            except Exception:  # noqa: BLE001
                pass

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        self._verify_stop.set()                     # the verifier ends at once, between passes
        self._rec_stop.set()                        # the recording thread writes the rest and closes
        self._close_session()


#: Serializes start / stop / restart, so two concurrent toggles cannot build two workers.
_worker_lock = threading.Lock()


def start() -> None:
    """Start the worker if the switch is on. Safe no-op otherwise (degraded state)."""
    global _worker
    with _worker_lock:
        if _worker is not None:
            return
        if not enabled():
            _set_state(False, "streaming disabled (oanda_stream:enabled=false)")
            return
        _worker = _Worker()
        _worker.start()


def stop() -> None:
    global _worker
    with _worker_lock:
        if _worker is not None:
            _worker.stop()
            _worker = None
        with _lock:
            _ticks.clear()
            _generation["n"] += 1                  # a late frame of the stopped worker is dropped
            _heartbeat["ts"] = _heartbeat["received_at"] = None
        _set_state(False, "stopped")


def restart() -> None:
    stop()
    start()


def set_enabled(on: bool) -> bool:
    db.kv_set(_ENABLED_KV, bool(on))
    restart() if on else stop()
    return bool(on)
