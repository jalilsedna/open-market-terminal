"""TickStream feed owner — one default-OFF connection, shared internally (brief 69 T2).

What brief 69 T2 asks for, and nothing beyond it: ONE owner per process opens the vendor socket for a
bounded set of roots on both channels (`ticks`, `book`) and fans every frame out to in-process
subscribers, so requests, tabs and scanner sweeps never open a socket of their own; and every
connection this process holds is counted against the account's limit. It is NOT activation: nothing
here starts at boot, no route or switch starts it, and no reader consumes what it delivers (T3–T6).

Vendor facts relied on (TickStream docs, read 2026-10-17, documented and NOT observed; see
`providers/tickstream/transport.py`): Realtime + L2 allows 3 concurrent connections; a dead socket
can hold its slot for up to 45 s; a refusal over the limit is the `too_many_connections` error; there
is no replay, so a reconnect leaves a hole the consumer must treat as lossy.

🔑 The connection budget (brief 69 T2: "1 production socket + 1 restart headroom + 1 operator/dev"):
this process may hold at most ONE `feed` connection, never more. The NQ collector held a second role
until MAR-230 removed it. The other slots stay free for the next process during a deploy or restart. The app runs one uvicorn worker (`Dockerfile`), so an
in-process budget covers every socket the app opens. After a `too_many_connections` refusal no new
lease is granted until a dead slot can have been released (`SLOT_RELEASE_S`).

🔑 What a subscriber is given — and what it is not: every frame exactly as received, its receipt
time, the parser's typed result and the connection GENERATION it arrived on. A generation change means
a reconnect: whatever a consumer built on the previous generation is no longer continuous with the
new one (no sequence numbers are documented, so continuity is never proven here). A subscriber's
queue is bounded; a frame that does not fit is dropped AND counted, and the subscriber is marked
`untrusted` from that generation on — overflow is never silent.

Layering: `dataservices/` (brief 76 R-Q1: services → dataservices → providers); imports only the
standard library and `providers/`. The key never passes through here: `transport.run_session` reads
it and every reason that leaves the transport is a fixed string or an exception type name.
"""
from __future__ import annotations

import logging
import re
import threading
import time
from collections import Counter, deque
from collections.abc import Callable
from typing import Any

from providers.tickstream import frames as tsf
from providers.tickstream import transport as tst

_log = logging.getLogger(__name__)

CHANNELS = ("ticks", "book")
#: Every futures root is asked for its book (MAR-292: a box probe on 2026-11-26 got `book` frames for
#: NQ, ES, YM, GC, SI, HG, 6E and 6B on the renewed plan). The roots here also keep what only the NQ
#: book did before: it is the realtime proof of the root, it is recorded, and it keeps the depth
#: history. Another root proves realtime from its own trades, and its book serves the live quote.
PRIMARY_BOOK_ROOTS = frozenset({"NQ"})
#: The ETF and index symbols that TickStream serves as a live level on the `ticks` channel (MAR-230).
#: Measured on the box 2026-11-20 (`scripts.source_rule_audit` at `74fbad5b`): `/v1/symbols` lists them
#: in its `options` group, and `/v1/quote` served SPY, QQQ and SPX. TLT is not listed. The runtime
#: serves a level only while the newest `/v1/symbols` read lists the symbol (`tickstream_levels`).
LEVEL_SYMBOLS = ("SPX", "XSP", "NDX", "RUT", "VIX", "SPY", "QQQ", "IWM", "DIA", "GLD", "SLV", "USO", "UNG")


def channel_symbols(symbols: list[str], levels: tuple[str, ...] | list[str] = (),
                    books: frozenset[str] | None = None) -> dict[str, list[str]]:
    """Each channel → the symbols it is asked for: `ticks` for every root and every level symbol,
    `book` for every root, or for the roots in `books` only. A level symbol has no book.

    The roots and the level symbols share one `ticks` frame. The vendor's own example frame does the
    same: `{ "op": "subscribe", "channel": "ticks", "symbols": ["ES", "QQQ", "SPX"] }`
    (`/docs/streaming`, read 2026-11-20). The page does not state whether a second `ticks` frame adds
    to the first or replaces it. A replaced frame would stop the futures ticks, so we send one.

    A refused level symbol could stop the futures ticks of the shared frame. `FeedOwner` guards it
    (`LEVEL_REFUSAL_CODES`). The transport sends one `book` frame for each root. The vendor's error
    names no channel, so the guard first limits the books to `PRIMARY_BOOK_ROOTS` and keeps the
    levels. It drops the levels only when the refusal comes again."""
    ticks = list(symbols) + [s for s in levels if s not in symbols]
    return {"ticks": ticks, "book": [s for s in symbols if books is None or s in books]}


#: The documented refusal codes of a subscription (`/docs/streaming`, read 2026-11-20:
#: "e.g. `plan_required`, `unknown_symbol`, `symbol_limit_reached`"). On a connection that asks
#: for levels, one of them ends the session, and the feed reconnects without levels until it
#: restarts (MAR-230). The futures ticks then do not depend on a level symbol. `symbol_limit_reached`
#: is not here: "the ones you already hold keep running" (`/docs/limits`, read 2026-11-20), and
#: this plan has "unlimited" symbols.
LEVEL_REFUSAL_CODES = frozenset({"plan_required", "unknown_symbol"})
#: The account's documented connection limit (Realtime + L2).
VENDOR_CONNECTIONS = 3
#: What THIS process may hold, per role. The sum stays below VENDOR_CONNECTIONS: the remaining slot
#: is the restart headroom a deploy's new process needs while the old one's socket drains.
ROLE_LIMITS = {"feed": 1}
#: A dead slot is held up to 45 s (documented); one second of margin.
SLOT_RELEASE_S = 46
#: Bounded symbol set: brief 69 T2 ("unlimited symbols is not unlimited throughput").
MAX_SYMBOLS = 16
#: A vendor root (`NQ`, `ES`, `MNQ`, `6E`) — upper-case letters and digits only.
_ROOT = re.compile(r"[A-Z0-9]{1,6}")
#: Sessions in a row that end without one data frame before the owner stops for operator attention.
MAX_FAILED_SESSIONS = 5
#: A session that lasted this long resets the reconnect backoff.
HEALTHY_SESSION_S = 60
DEFAULT_QUEUE_MAX = 10_000

_NS = 1_000_000_000

NEEDS_OPERATOR = "needs operator attention"


class BudgetRefused(RuntimeError):
    """No connection lease was granted; `reason` is a fixed, secret-free sentence."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class Lease:
    """One connection slot held by `role`; released exactly once."""

    __slots__ = ("role", "_budget", "_released")

    def __init__(self, role: str, budget: ConnectionBudget) -> None:
        self.role, self._budget, self._released = role, budget, False

    def release(self) -> None:
        self._budget._release(self)

    @property
    def released(self) -> bool:
        return self._released


class ConnectionBudget:
    """The process-wide count of TickStream connections, by role (see the module docstring)."""

    def __init__(self, limits: dict[str, int] | None = None, *,
                 clock: Callable[[], float] = time.monotonic) -> None:
        self.limits = dict(ROLE_LIMITS if limits is None else limits)
        if sum(self.limits.values()) >= VENDOR_CONNECTIONS:
            raise ValueError("the roles must leave at least one vendor slot as restart headroom")
        self._clock = clock
        self._lock = threading.Lock()
        self._held: Counter[str] = Counter()
        self._hold_off_until = 0.0
        self.refusals: Counter[str] = Counter()

    def acquire(self, role: str) -> Lease:
        with self._lock:
            if role not in self.limits:
                raise BudgetRefused(f"unknown connection role {role!r}")
            now = self._clock()
            if now < self._hold_off_until:
                self.refusals["hold_off"] += 1
                raise BudgetRefused("waiting for a refused connection's slot to be released "
                                    f"({int(self._hold_off_until - now) + 1} s)")
            if self._held[role] >= self.limits[role]:
                self.refusals["role_full"] += 1
                raise BudgetRefused(f"the {role} connection is already held "
                                    f"({self.limits[role]} allowed)")
            self._held[role] += 1
            return Lease(role, self)

    def _release(self, lease: Lease) -> None:
        with self._lock:
            if lease._released:
                return
            lease._released = True
            self._held[lease.role] -= 1

    def hold_off(self, seconds: float = SLOT_RELEASE_S) -> None:
        """After a `too_many_connections` refusal: grant nothing until a dead slot can have cleared."""
        with self._lock:
            self._hold_off_until = max(self._hold_off_until, self._clock() + seconds)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            now = self._clock()
            return {"vendor_connections": VENDOR_CONNECTIONS, "limits": dict(self.limits),
                    "held": {r: self._held[r] for r in self.limits},
                    "hold_off_s": max(0, int(self._hold_off_until - now)) if now < self._hold_off_until else 0,
                    "refusals": dict(self.refusals)}


#: The one budget every TickStream connection in this process is counted against.
BUDGET = ConnectionBudget()


class Subscription:
    """A bounded, thread-safe queue of feed events for one in-process consumer."""

    def __init__(self, name: str, maxlen: int = DEFAULT_QUEUE_MAX,
                 keep: Callable[[dict[str, Any]], bool] | None = None) -> None:
        if maxlen < 1:
            raise ValueError("maxlen must be positive")
        self.name, self.maxlen = name, maxlen
        #: The events this consumer wants. Another event never enters its queue; None = every event.
        self.keep = keep
        self.skipped = 0
        self._q: deque[dict[str, Any]] = deque()
        self._lock = threading.Lock()
        self.delivered = 0
        self.dropped = 0
        #: The first generation in which a frame was dropped for this consumer; None = never.
        self.untrusted_since: int | None = None

    def _offer(self, event: dict[str, Any]) -> bool:
        if self.keep is not None and not self.keep(event):
            with self._lock:
                self.skipped += 1
            return True
        with self._lock:
            if len(self._q) >= self.maxlen:
                self.dropped += 1
                if self.untrusted_since is None:
                    self.untrusted_since = event["generation"]
                return False
            self._q.append(event)
            self.delivered += 1
            return True

    def drain(self, limit: int | None = None) -> list[dict[str, Any]]:
        with self._lock:
            n = len(self._q) if limit is None else min(limit, len(self._q))
            return [self._q.popleft() for _ in range(n)]

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {"name": self.name, "queued": len(self._q), "maxlen": self.maxlen,
                    "delivered": self.delivered, "dropped": self.dropped, "skipped": self.skipped,
                    "untrusted_since_generation": self.untrusted_since}


def configured() -> bool:
    """Whether the TickStream key is set — presence only; the value never leaves the transport."""
    return bool(tst.configured())


def validate_symbols(symbols: list[str]) -> list[str]:
    """A bounded, de-duplicated list of vendor roots, or ValueError with a fixed reason."""
    if not isinstance(symbols, list) or not symbols:
        raise ValueError("at least one root is required")
    out: list[str] = []
    for s in symbols:
        if not isinstance(s, str) or not _ROOT.fullmatch(s):
            raise ValueError("a root is upper-case letters and digits, at most 6")
        if s not in out:
            out.append(s)
    if len(out) > MAX_SYMBOLS:
        raise ValueError(f"at most {MAX_SYMBOLS} roots per feed")
    return out


class FeedOwner:
    """ONE connection for a bounded root set, both channels, fanned out to subscribers.

    `start()` takes the `feed` lease and starts the thread; the lease is released when the thread
    ends, whatever ends it. Nothing in the app calls `start()` yet (brief 69 T8/T9 are activation)."""

    def __init__(self, symbols: list[str], *, transport: Any = tst,
                 budget: ConnectionBudget = BUDGET,
                 clock_ns: Callable[[], int] = time.time_ns,
                 backoff: Any = None,
                 max_failed_sessions: int = MAX_FAILED_SESSIONS,
                 wait: Callable[[float], bool] | None = None,
                 levels: tuple[str, ...] | list[str] = ()) -> None:
        self.symbols = validate_symbols(symbols)
        #: ETF and index symbols asked on `ticks` only (MAR-230). Empty unless the caller names them.
        self.levels = tuple(validate_symbols(list(levels))) if levels else ()
        self.transport = transport
        self.budget = budget
        self.clock_ns = clock_ns
        self.backoff = backoff or tst.Backoff()
        self.max_failed_sessions = max_failed_sessions
        self.stop_event = threading.Event()
        #: Sleeps between sessions; returns True when stopped. Injectable so tests never sleep.
        self._wait = wait or self.stop_event.wait
        self._lock = threading.Lock()
        self._subs: list[Subscription] = []
        self._lease: Lease | None = None
        self.thread: threading.Thread | None = None
        self.generation = 0
        self.phase = "idle"
        self.reason = "not started"
        self.end_reason: str | None = None
        #: Sessions in a row that ended without a trade or book frame. A quiet or closed market sends
        #: only pings, so MAX_FAILED_SESSIONS of them also stops the owner for attention — by design.
        self.failed_sessions = 0
        self.needs_operator = False
        self.frames: Counter[str] = Counter()
        #: Vendor error codes, counted. Only `too_many_connections` is documented; an auth or
        #: entitlement refusal is not told apart and is retried up to MAX_FAILED_SESSIONS times.
        self.error_codes: Counter[str] = Counter()
        self.disconnects: Counter[str] = Counter()
        #: (root, channel) → "requested" until a data frame for it arrives on the current
        #: generation, then "receiving". No acknowledgement frame is documented (transport), and
        #: that a frame's `symbol` is the bare root is documented, not observed beyond NQ.
        self.subscriptions: dict[str, str] = {}
        self._data_this_session = 0
        #: Why the levels are off (MAR-230), or None. Set once, after a refusal ends a session.
        self.levels_dropped: str | None = None
        #: Why only the primary books are asked, after a refusal; None = every book is asked.
        self.books_limited: str | None = None
        self._level_refusal: str | None = None

    # --- subscribers ------------------------------------------------------------------------ #
    def subscribe(self, name: str, maxlen: int = DEFAULT_QUEUE_MAX,
                  keep: Callable[[dict[str, Any]], bool] | None = None) -> Subscription:
        sub = Subscription(name, maxlen, keep)
        with self._lock:
            self._subs.append(sub)
        return sub

    def unsubscribe(self, sub: Subscription) -> None:
        with self._lock:
            if sub in self._subs:
                self._subs.remove(sub)

    def _fan_out(self, event: dict[str, Any]) -> None:
        """Every subscriber receives the SAME event object (no per-consumer copy at feed rate):
        consumers treat events as read-only and copy before changing anything."""
        with self._lock:
            subs = list(self._subs)
        for sub in subs:
            sub._offer(event)

    # --- lifecycle ---------------------------------------------------------------------------- #
    def start(self) -> None:
        """Raises `BudgetRefused` with a fixed reason; never opens a second connection."""
        if self.thread is not None:
            raise BudgetRefused("this feed owner has already run; build a new one")
        if not self.transport.client_installed():
            raise BudgetRefused("websocket-client not installed (requirements-stream.lock)")
        if not self.transport.configured():
            raise BudgetRefused(tst.NOT_CONFIGURED)
        self._lease = self.budget.acquire("feed")
        self.thread = threading.Thread(target=self._run, name="tickstream-feed", daemon=True)
        try:
            self.thread.start()
        except RuntimeError:
            self._lease.release()
            raise BudgetRefused("the feed thread could not start; nothing is running") from None

    def stop(self, timeout_s: float = 15.0) -> None:
        self.stop_event.set()
        t = self.thread
        if t is not None and t.is_alive():
            t.join(timeout=timeout_s)

    def _set(self, phase: str, reason: str) -> None:
        with self._lock:
            self.phase, self.reason = phase, reason

    def _end(self, reason: str) -> None:
        with self._lock:
            if self.end_reason is None:
                self.end_reason = reason
            self.phase, self.reason = "ended", self.end_reason

    def _run(self) -> None:
        try:
            self._sessions()
        except Exception as exc:  # noqa: BLE001 — the thread must leave a truthful state
            _log.warning("tickstream feed failed (%s)", type(exc).__name__)
            self._end(f"feed failed ({type(exc).__name__})")
        finally:
            if self._lease is not None:
                self._lease.release()
            self._fan_out({"event": "ended", "generation": self.generation,
                           "reason": self.end_reason})

    def _sessions(self) -> None:
        while True:
            if self.stop_event.is_set():
                return self._end(tst.STOPPED)
            with self._lock:
                self.generation += 1
                plan = channel_symbols(self.symbols, self.levels,
                                       PRIMARY_BOOK_ROOTS if self.books_limited else None)
                self.subscriptions = {f"{s}:{c}": "requested" for c, syms in plan.items() for s in syms}
                self._data_this_session = 0
                gen = self.generation
                slot_refusals_before = self.error_codes.get("too_many_connections", 0)
            self._fan_out({"event": "connecting", "generation": gen, "recv_ns": self.clock_ns()})
            self._set("connecting", "connecting — no data yet")
            started = self.clock_ns()
            try:
                reason = self.transport.run_session(
                    self.symbols, plan, on_message=self._on_message, on_tick=self._on_tick,
                    stop=self.stop_event)
            except tst.TransportError as exc:
                reason = exc.reason
            now = self.clock_ns()
            with self._lock:
                self.disconnects[reason] += 1
                got_data = self._data_this_session > 0
                self.failed_sessions = 0 if got_data else self.failed_sessions + 1
                failed = self.failed_sessions
                slot_refused = self.error_codes.get("too_many_connections", 0) > slot_refusals_before
                if self._level_refusal is not None:
                    self._after_refusal(self._level_refusal)
                    self._level_refusal = None
            self._fan_out({"event": "disconnected", "generation": gen, "recv_ns": now, "reason": reason})
            if reason == tst.NOT_CONFIGURED:
                return self._end(reason)
            # Before any exit: a refused slot must outlive this owner, or the next lease taken
            # after it ends would connect at once against an account that just refused us.
            if slot_refused:
                self.budget.hold_off(SLOT_RELEASE_S)
            if self.stop_event.is_set():
                return self._end(tst.STOPPED)
            if failed >= self.max_failed_sessions:
                with self._lock:
                    self.needs_operator = True
                return self._end(f"{NEEDS_OPERATOR}: {failed} sessions in a row ended without data "
                                 f"(last: {reason})")
            if now - started >= HEALTHY_SESSION_S * _NS:
                self.backoff.reset()
            delay = self.backoff.next_delay()
            if slot_refused:
                delay = max(delay, SLOT_RELEASE_S)
            self._set("reconnecting", reason)
            if self._wait(delay):
                return self._end(tst.STOPPED)

    def _after_refusal(self, code: str) -> None:
        """A refusal on a connection with levels. The error names no channel (MAR-292). So the first
        one limits the books and keeps the levels. A second one means the levels are refused: they go,
        and every book is asked again. Called with the lock held."""
        if self.books_limited is None and any(s not in PRIMARY_BOOK_ROOTS for s in self.symbols):
            self.books_limited = (f"the vendor refused a subscription ({code}): the feed asks the book "
                                  "of NQ only until it restarts")
            return
        self.levels_dropped = (f"the vendor refused a subscription ({code}) on a connection that "
                               "asked for levels: the feed runs without levels until it restarts")
        self.levels, self.books_limited = (), None

    def _on_tick(self, now_ns: int) -> str | None:
        return None

    def _on_message(self, raw: str | bytes, recv_ns: int) -> str | None:
        parsed = tsf.parse_ws_frame(raw, now_s=recv_ns / _NS)
        kind = parsed.get("kind", "rejected")
        end: str | None = None
        with self._lock:
            self.frames[kind] += 1
            if kind == "error":
                code = parsed.get("code") or "unknown"
                self.error_codes[code] += 1
                if self.levels and code in LEVEL_REFUSAL_CODES and self._level_refusal is None:
                    self._level_refusal = code
                    end = f"subscription refused ({code}) while levels were asked"
            if kind in ("trade", "book", "level"):
                self._data_this_session += 1
                channel = "book" if kind == "book" else "ticks"
                key = f"{parsed.get('symbol')}:{channel}"
                if key in self.subscriptions:
                    self.subscriptions[key] = "receiving"
            gen = self.generation
        self._fan_out({"event": "frame", "generation": gen, "recv_ns": recv_ns, "raw": raw,
                       "parsed": parsed})
        return end

    # --- read --------------------------------------------------------------------------------- #
    def status(self) -> dict[str, Any]:
        """Secret-free: counts, states and fixed reasons only — never a frame's content."""
        with self._lock:
            subs = list(self._subs)
            out = {"symbols": list(self.symbols), "levels": list(self.levels),
                   "levels_dropped": self.levels_dropped, "books_limited": self.books_limited,
                   "channels": list(CHANNELS),
                   "phase": self.phase, "reason": self.reason, "end_reason": self.end_reason,
                   "generation": self.generation, "failed_sessions": self.failed_sessions,
                   "needs_operator": self.needs_operator,
                   "frames": dict(self.frames), "error_codes": dict(self.error_codes),
                   "disconnects": dict(self.disconnects),
                   "subscriptions": dict(self.subscriptions),
                   "continuity": "unproven (no sequence numbers are documented)"}
        out["subscribers"] = [s.snapshot() for s in subs]
        out["budget"] = self.budget.snapshot()
        return out
