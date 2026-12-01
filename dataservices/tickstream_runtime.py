"""TickStream shared-feed runtime — brief 69 T6: the one consumer that runs the feed owner.

ONE runtime per process, started only when the operator sets `tickstream_feed_roots` (empty = OFF, the
default; an operator act, brief 69 T8/T9). It owns:

* the feed owner (`dataservices/tickstream_feed.py`, the `feed` connection lease — ONE socket for every
  configured root on both channels);
* one `FeedState` (`dataservices/tickstream_state.py`) over its subscription — books, tape labels and
  loss windows per root;
* the vendor's contract declarations: a `/symbols` read at start and every `SYMBOLS_POLL_S`; a change of
  a root's declared contract is a roll (`FeedState.note_roll`, and the published book is dropped);
* canonical records (`providers/tickstream/canonical.py`) for every book and trade frame, with the
  declarations seen by receipt, the connection generation and the delay class below;
* publication of each root's newest book and connection state into the contract quote facade
  (`dataservices/futures_quote.py`, publisher `feed`) — which serves nothing unless its own mode is `on`.

🔑 Delay class (the cause of "no delay classification"): the vendor's frames carry no entitlement, so
the class is a fact about the ACCOUNT and the CONNECTION, not about one frame. It is `realtime` for a
root only when BOTH hold:
  1. the account's entitlement is `realtime` (`DECLARED_DELAY_CLASS`, the owner's 2026-10-17 record:
     Futures Realtime + full L2, `docs/data-upgrade/decisions.md` § 69-Q1). MAR-190 group 2 removed the
     setting `tickstream_delay_class` (box value `realtime`), so this declaration is fixed in code;
  2. THIS root's own book frames on THIS connection measured realtime: `REALTIME_EVIDENCE_BOOKS` book
     frames in a row whose vendor second advanced and whose receipt lag (box receipt − vendor second)
     lay in [−MAX_FUTURE_SKEW_S, BOOK_LIVE_WINDOW_S]. One frame outside that range clears the evidence;
     a new connection starts it again. Entitlement alone is not enough, and neither is one root's
     evidence for another root. A root outside `tickstream_feed.PRIMARY_BOOK_ROOTS` (MAR-225, MAR-292)
     uses its own trades by the same rule, and a late trade that did not advance also clears it.
A root whose own frames did not measure realtime is None (unknown) — never a guessed class.

🔑 What a root needs before its quote can be `live` (each named in `status()`): listed by `/symbols`
with a readable declaration, both channels receiving on this connection, the delay class `realtime`,
and S2's own conditions in the facade. Other roots stay unavailable; nothing is inferred from NQ.

🔑 ETF and index levels (MAR-230): the same connection asks `ticks` for `tickstream_feed.LEVEL_SYMBOLS`.
A `level` frame goes to `dataservices/tickstream_levels.py` with its own delay class: the same declaration
and the same rule as a trades-only root (`DelayEvidence` on the level frames, `check_old`), measured per
symbol. A level symbol has no contract, no tape, no bars and no backfill. Each `/symbols` read also
publishes which level symbols the vendor lists outside `futures`.

🔑 Board order flow (MAR-230 task 1): every trade frame also goes into `self.flow`, the prints of the last
`FLOW_WINDOW_S`. `flow_window` gives the clean tail of it: one open realtime connection, one declared
contract, and no loss event. `services/orderflow.py` runs the order-flow compute on that tail.

🔑 Recording (MAR-230, owner decision 2026-11-23): a second subscription of the same connection goes to
`dataservices/tickstream_recording.FeedRecorder`, on its own thread. It records every event as received (but the books outside `PRIMARY_BOOK_ROOTS`),
so a replay or a strategy simulation can rebuild this feed later. A recording fault never stops the feed:
the status route shows it. The recorder never deletes a file. Its byte budget and the disk guard halt it
visibly.

Not here: candles read this runtime's state in their own slice (brief 69 T6); the depth
panel reads the published books held in `self.depth` (`dataservices/tickstream_depth.py`).
No REST `/ticks` call is made here. Layering: `dataservices/` — the standard library, `config`,
`marketdata/` and `providers/`. The status is served on an owner-only route.
"""
from __future__ import annotations

import dataclasses
import json
import logging
import threading
import time
from collections import Counter, deque
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

from config import get_settings
from dataservices import (
    futures_identity,
    futures_quote,
    tickstream_depth,
    tickstream_level_days,
    tickstream_levels,
)
from dataservices import tickstream_bars as tb
from dataservices import tickstream_feed as tf
from dataservices import tickstream_recording as tr
from dataservices.tickstream_state import (
    BOOK_LIVE_WINDOW_S,
    MAX_FUTURE_SKEW_S,
    SILENCE_LOSSY_S,
    TRADE_STALE_AFTER_S,
    FeedState,
)
from marketdata.lineage import new_run_id
from marketdata.recorder import DiskGuard, GiB, Recorder, RecorderBusy, storage_report
from providers.tickstream import canonical as tsc
from providers.tickstream import frames as tsf
from providers.tickstream import transport as tst

_log = logging.getLogger(__name__)

SYMBOLS_POLL_S = futures_quote.SYMBOLS_POLL_S
#: Book frames in a row, on one connection, whose vendor second ADVANCED and whose receipt lag proved
#: realtime — so at least 20 s of advancing vendor time. It measures receipt lag, not the entitlement
#: itself: a vendor that stamped delayed data at send time would pass, which is why the operator's
#: declaration is required too and why activation compares one mid against an independent source.
REALTIME_EVIDENCE_BOOKS = 20
DELAY_CLASSES = ("realtime", "delayed")
PUMP_INTERVAL_S = 0.25
#: Receipt lags kept per root and kind for the status route's distribution.
LAG_KEPT = 600
#: The bar verifier's step interval (its own thread; spans are 5 minutes, so this is ample).
VERIFY_INTERVAL_S = 5.0
QUEUE_MAX = 50_000
#: The scheduled backfill (owner decision 2026-10-31, always on since MAR-190): one run per root
#: 5 minutes after each UTC 4h boundary, when the closed window's last span is decided. It looks back
#: 3 days, which covers a weekend, so it does not re-read the old spans no backfill can fill.
AUTO_BACKFILL_PERIOD_S = 4 * 3600
AUTO_BACKFILL_DELAY_S = 300
AUTO_BACKFILL_DAYS = 3
#: `backfill_start`'s refusal while a run is in flight: the scheduler retries it, never drops the root.
BACKFILL_BUSY = "a backfill is already running"
#: `/symbols` observations kept per root (identity is judged from them; old ones age out).
EPOCHS_KEPT = 64
#: The live side of verified bars (brief 69 T4/T6, always on since MAR-190): live prints kept per
#: root until the verifier has decided their span, connection records and loss events kept per root.
TAPE_MAX = 500_000
GENS_KEPT = 8
TAINTS_KEPT = 500
#: The board order-flow window (MAR-230 task 1). It is a 2 h recent-flow window. `FLOW_MAX` bounds the prints that one root keeps: measured NQ had
#: 140,816 prints in one whole day (2026-10-30, `dataservices/tickstream_tape.py`).
FLOW_WINDOW_S = 2 * 3600
FLOW_MAX = 100_000
#: The shared-feed recording (MAR-230, owner decision 2026-11-23). Box read 2026-11-23: the NQ collector
#: stored 56,793,518 raw bytes as 1,236,048 bytes (20,301 records in 2.36 h), and 17.68 GiB were free.
#: The rate of the whole feed is not measured yet: the status route reports bytes per UTC date.
#: The budget counts this feed's whole tree. The reserve keeps an open chunk and a guard interval under it.
RECORDING_BUDGET_BYTES = 4 * GiB
RECORDING_RESERVE_BYTES = 64 << 20
RECORDING_ROTATE_BYTES = 32 << 20
RECORDING_GUARD_EVERY = 200
#: The status route reads the recording's bytes per date at most this often.
RECORDING_STORAGE_TTL_S = 10.0
_NS = 1_000_000_000


def parse_roots(raw: object) -> list[str]:
    """`tickstream_feed_roots` (comma-separated) → validated roots; empty → []. ValueError if invalid."""
    if not isinstance(raw, str) or not raw.strip():
        return []
    return tf.validate_symbols([r.strip().upper() for r in raw.split(",") if r.strip()])


#: The account's declared entitlement (owner record 2026-10-17). Fixed since MAR-190 group 2 removed the
#: setting `tickstream_delay_class`. A root is `realtime` only when its own frames also measure realtime.
DECLARED_DELAY_CLASS = "realtime"


def declared_delay_class() -> str | None:
    """The declaration of the account's entitlement: always `DECLARED_DELAY_CLASS`."""
    return DECLARED_DELAY_CLASS


class DelayEvidence:
    """One root's measured receipt lag on the current connection (see the module docstring)."""

    __slots__ = ("generation", "streak", "max_ts_s", "counts", "last_lag_ms")

    def __init__(self) -> None:
        self.generation: int | None = None
        self.streak = 0
        self.max_ts_s: int | None = None
        self.counts: Counter[str] = Counter()
        self.last_lag_ms: float | None = None

    def add(self, ts_s: int, recv_ns: int, generation: int, *, check_old: bool = False) -> None:
        """One frame of the root's evidence source: its book frames, or its trades when the plan
        serves it no book (MAR-225). Several frames in one vendor second count once. With
        `check_old` (trades), a frame that did not advance still clears the evidence when it is late:
        an old trade that arrives late must not carry the realtime class."""
        if generation != self.generation:
            self.generation, self.streak, self.max_ts_s = generation, 0, None
        if self.max_ts_s is not None and ts_s <= self.max_ts_s:
            self.counts["not_advanced"] += 1
            if check_old and recv_ns - ts_s * _NS > BOOK_LIVE_WINDOW_S * _NS:
                self.streak = 0
                self.counts["lag_over_window"] += 1
            return
        self.max_ts_s = ts_s
        lag_ns = recv_ns - ts_s * _NS
        self.last_lag_ms = lag_ns / 1_000_000
        if -MAX_FUTURE_SKEW_S * _NS <= lag_ns <= BOOK_LIVE_WINDOW_S * _NS:
            self.streak += 1
            self.counts["within_window"] += 1
        else:
            self.streak = 0
            self.counts["ahead_of_clock" if lag_ns < 0 else "lag_over_window"] += 1

    def measured_realtime(self, generation: int) -> bool:
        return self.generation == generation and self.streak >= REALTIME_EVIDENCE_BOOKS

    def as_dict(self, generation: int) -> dict[str, Any]:
        return {"generation": self.generation, "streak": self.streak,
                "needed": REALTIME_EVIDENCE_BOOKS,
                "measured_realtime": self.measured_realtime(generation),
                "last_lag_ms": self.last_lag_ms, "counts": dict(sorted(self.counts.items()))}


def delay_class(declared: str | None, evidence: DelayEvidence, generation: int) -> str | None:
    if declared == "delayed":
        return "delayed"
    if declared == "realtime" and evidence.measured_realtime(generation):
        return "realtime"
    return None


class _Tee:
    """The feed subscription as `FeedState` drains it, keeping each drained event for this runtime."""

    def __init__(self, sub: Any) -> None:
        self.sub = sub
        self.events: list[dict[str, Any]] = []

    def drain(self, limit: int | None = None) -> list[dict[str, Any]]:
        out = self.sub.drain(limit)
        self.events.extend(out)
        return out

    @property
    def dropped(self) -> int:
        return self.sub.dropped


class Runtime:
    """The feed owner + its state + the declarations + the canonical records, for `roots`.

    `step(now_ns)` does one unit of work (a due `/symbols` read, then every queued event) and is what
    the thread calls every PUMP_INTERVAL_S; tests call it directly with a fake clock."""

    def __init__(self, roots: list[str], *, transport: Any = tst,
                 budget: tf.ConnectionBudget = tf.BUDGET,
                 clock_ns: Callable[[], int] = time.time_ns,
                 declared: Callable[[], str | None] = declared_delay_class,
                 owner: tf.FeedOwner | None = None, verifier: Any = None,
                 levels: tuple[str, ...] | list[str] = (),
                 level_days: tickstream_level_days.Recorder | None = None,
                 recorder: Recorder | None = None) -> None:
        self.roots = tf.validate_symbols(roots)
        #: ETF and index symbols (MAR-230); a root of `roots` is never also a level symbol.
        self.levels = tuple(s for s in (tf.validate_symbols(list(levels)) if levels else [])
                            if s not in self.roots)
        self.transport = transport
        self.clock_ns = clock_ns
        self.declared = declared
        self.owner = owner or tf.FeedOwner(self.roots, transport=transport, budget=budget,
                                           clock_ns=clock_ns, levels=self.levels)
        self.level_evidence = {s: DelayEvidence() for s in self.levels}
        #: The daily bars of the levels (MAR-230 item 2), recorded from this feed only.
        self.level_days = level_days
        #: Whether this runtime asked for levels at start: its stop then clears the level store,
        #: also after the owner dropped them.
        self._asked_levels = bool(self.levels)
        self.sub = self.owner.subscribe("runtime", maxlen=QUEUE_MAX)
        #: The recording (MAR-230): its own subscription, made before the owner starts, so the first
        #: `connecting` event is in it. `recording_refusal` says why a recorder did not open.
        self.recorder = recorder
        self.recording: tr.FeedRecorder | None = None
        self.recording_refusal: str | None = None
        self.record_thread: threading.Thread | None = None
        self._closed_recording: tr.FeedRecorder | None = None
        self._storage_cache: tuple[float, dict[str, Any]] | None = None
        self._rec_sub = self.owner.subscribe(
            "recording", maxlen=QUEUE_MAX, keep=tr.keeps) if recorder is not None else None
        self._tee = _Tee(self.sub)
        self.state = FeedState(self.roots, self._tee)
        self.epochs: dict[str, deque[tsc.ContractEpoch]] = {
            r: deque(maxlen=EPOCHS_KEPT) for r in self.roots}
        self.declarations: dict[str, dict[str, Any]] = {r: {"identity": "unknown"} for r in self.roots}
        self.evidence = {r: DelayEvidence() for r in self.roots}
        self.last_book: dict[str, tsc.BookSnapshotRecord] = {}
        self.last_trade: dict[str, tsc.TradeRecord] = {}
        #: Receipt lag of the newest records (receipt clock minus WHOLE-SECOND vendor time, so each value
        #: carries 0–1000 ms of the vendor's rounding) — the activation evidence on the status route.
        self.lag_ms: dict[str, dict[str, deque[float]]] = {
            r: {"book": deque(maxlen=LAG_KEPT), "trade": deque(maxlen=LAG_KEPT)} for r in self.roots}
        #: Every published book, one per slot, in memory (the depth panel; brief 69 T6 slice 4).
        self.depth = tickstream_depth.BookHistory()
        #: Receipt time of the `/symbols` read that showed a root's roll: a book received before it
        #: (queued, pumped after the read) is never republished — it may be the old contract's.
        self.roll_cutoff_ns: dict[str, int] = {}
        #: Verified bars (default ON since MAR-158): the live view `tickstream_bars.Verifier` reads — this runtime's
        #: live prints, its connection records (first data second, when the root measured realtime,
        #: the end), loss events by receipt time, and every readable declaration with the newest
        #: second it was observed.
        self.verifier = verifier
        self.auto_backfill = AutoBackfill(self.roots)
        self.tape: dict[str, deque[tuple]] = {r: deque() for r in self.roots}
        #: The board order-flow prints (MAR-230 task 1), as (generation, vendor second, price, size,
        #: side, declared contract or None), and per root the newest vendor second that lost a print.
        self.flow: dict[str, deque[tuple]] = {r: deque() for r in self.roots}
        self.flow_cut_s: dict[str, int] = {}
        self.gens: dict[str, deque[dict[str, Any]]] = {r: deque(maxlen=GENS_KEPT) for r in self.roots}
        #: Loss events as (first, last receipt ns the loss can have damaged, kind): a silence or a queue
        #: overflow is an interval, a warning one instant (first == last).
        self.taints: dict[str, deque[tuple[int, int, str]]] = {r: deque(maxlen=TAINTS_KEPT) for r in self.roots}
        self.declared_through: dict[str, dict[tuple[str, int], int]] = {r: {} for r in self.roots}
        #: The two-read rule (owner decision 2026-11-19, MAR-225) for a root whose `/symbols` row names a
        #: contract with a null `contractSince` (GC, SI, HG, 6E, 6B). Its epoch starts at the FIRST read
        #: that named the contract, not at a vendor date. `observed_run` is the current run per root,
        #: `observed_keys` every such (contract, since) key in `declared_through`.
        self.observed_run: dict[str, tuple[str, int]] = {}
        self.observed_keys: dict[str, set[tuple[str, int]]] = {r: set() for r in self.roots}
        #: The bar store's newest identity per root, read once (`_load_stored_identities`).
        self.stored_identity: dict[str, tuple[str, int | None] | None] | None = None
        self._covering: dict[str, int] = {}
        self._last_frame_ns: int | None = None
        self._dropped_seen = 0
        self.records: Counter[str] = Counter()
        self.symbols_reads: Counter[str] = Counter()
        self.symbols_due_ns = 0
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.thread: threading.Thread | None = None
        self.verify_thread: threading.Thread | None = None

    # --- lifecycle ---------------------------------------------------------------------------- #
    def start(self) -> None:
        """Starts the feed owner (raises `tf.BudgetRefused`) and the pump thread; makes no vendor
        call on the caller's thread (boot must not wait on the network): the pump thread's first
        step reads `/symbols`, and until then every record is `unknown` (fail closed). Nothing here
        retries a refused start: that needs the operator."""
        self._open_recording()
        try:
            self.owner.start()
        except BaseException:
            self._close_recording("the feed did not start")
            raise
        if self.levels:
            tickstream_levels.publish_subscribed(self.levels)
        self.thread = threading.Thread(target=self._loop, name="tickstream-runtime", daemon=True)
        try:
            self.thread.start()
            if self.verifier is not None:
                self.verify_thread = threading.Thread(target=self._verify_loop, name="tickstream-verifier",
                                                      daemon=True)
                self.verify_thread.start()
        except RuntimeError:
            self.stop_event.set()
            self.owner.stop()
            self._close_recording("the feed was stopped")
            if self.levels:
                tickstream_levels.publish_subscribed(())
            raise tf.BudgetRefused("the runtime thread could not start; the feed was stopped") from None
        if self.recording is not None:
            try:
                self.record_thread = threading.Thread(target=self._record_loop, name="tickstream-recording",
                                                      daemon=True)
                self.record_thread.start()
            except RuntimeError:
                self.record_thread = None
                self._close_recording("the recording thread could not start")
                self.recording_refusal = "the recording thread could not start"

    def _open_recording(self) -> None:
        """Open the recorder. A refusal (another writer, a disk fault) is kept and shown, and the feed
        runs without a recording."""
        if self.recorder is None:
            return
        try:
            self.recorder.open()
        except Exception as exc:  # noqa: BLE001 — a recording fault never stops the feed
            self.recording_refusal = ("another writer holds this feed's recording"
                                      if isinstance(exc, RecorderBusy)
                                      else f"the recording could not open ({type(exc).__name__})")
            _log.warning("tickstream runtime: recording did not open (%s)", type(exc).__name__)
            self.owner.unsubscribe(self._rec_sub)
            return
        self.recording = tr.FeedRecorder(self.recorder, self._rec_sub)

    def _close_recording(self, reason: str) -> None:
        """Record what is still queued, then close the chunk and release the feed lock. Never raises:
        a recording fault never cuts short the feed's start or stop."""
        rec = self.recording
        if rec is None:
            return
        self._closed_recording = rec            # first: the status keeps the counts while it closes
        self.recording = None
        try:
            rec.pump()
        except Exception as exc:  # noqa: BLE001 — the close below must still release the lock
            _log.warning("tickstream runtime: final recording pump failed (%s)", type(exc).__name__)
        try:
            rec.close(reason)
        except Exception as exc:  # noqa: BLE001 — logged; the feed's own stop goes on
            _log.warning("tickstream runtime: recording close failed (%s)", type(exc).__name__)
        finally:
            self.owner.unsubscribe(self._rec_sub)

    def _record_loop(self) -> None:
        """The recording's own thread: disk writes never stall the pump or the `/symbols` read."""
        while not self.stop_event.wait(PUMP_INTERVAL_S):
            rec = self.recording
            if rec is None:
                return
            try:
                rec.pump()
            except Exception as exc:  # noqa: BLE001 — the loop must survive one bad step
                _log.warning("tickstream runtime: recording step failed (%s)", type(exc).__name__)

    def alive(self) -> bool:
        t = self.thread
        return t is not None and t.is_alive() and self.owner.thread is not None \
            and self.owner.thread.is_alive()

    def stop(self, timeout_s: float = 15.0) -> None:
        self.stop_event.set()
        self.owner.stop(timeout_s)
        for t in (self.thread, self.verify_thread, self.record_thread):
            if t is not None and t.is_alive():
                t.join(timeout=timeout_s)
        with self.lock:
            self._pump(self.clock_ns())      # apply the owner's final `ended` event
        if self.record_thread is None or not self.record_thread.is_alive():
            self._close_recording("feed stopped")    # never while its thread may still write
        elif self.recording is not None:
            self.recording_refusal = "the recording thread did not stop in time; its lock is still held"
        if self.level_days is not None:
            self.level_days.on_disconnect(self.clock_ns() // _NS)
            self.level_days.flush(self.clock_ns() // _NS, force=True)
        for root in self.roots:
            futures_quote.publish_connection(root, connected=False, generation=self.state.generation,
                                             publisher="feed")
        if self._asked_levels:
            tickstream_levels.publish_subscribed(())

    def _loop(self) -> None:
        while not self.stop_event.wait(PUMP_INTERVAL_S):
            try:
                now = self.clock_ns()
                self.step(now)
            except Exception as exc:  # noqa: BLE001 — the loop must survive one bad step
                _log.warning("tickstream runtime: step failed (%s)", type(exc).__name__)

    def _verify_loop(self) -> None:
        """The bar verifier's own thread: its REST reads (up to 10 s a page) never stall the `/symbols`
        re-read or the pump."""
        while not self.stop_event.wait(VERIFY_INTERVAL_S):
            try:
                self.verifier.step(self, self.clock_ns() // _NS)    # REST reads: outside the lock
                self._prune()
            except Exception as exc:  # noqa: BLE001 — the loop must survive one bad step
                _log.warning("tickstream runtime: verify step failed (%s)", type(exc).__name__)
            try:
                self.auto_backfill.step(self.clock_ns() // _NS)
            except Exception as exc:  # noqa: BLE001 — a scheduling fault never stops the verifier
                _log.warning("tickstream runtime: scheduled backfill step failed (%s)", type(exc).__name__)

    # --- one unit of work --------------------------------------------------------------------- #
    def step(self, now_ns: int) -> None:
        if now_ns >= self.symbols_due_ns:
            self.symbols_due_ns = now_ns + SYMBOLS_POLL_S * _NS
            self._read_symbols(now_ns)
        with self.lock:
            self._pump(now_ns)
        if self.level_days is not None:
            self.level_days.flush(now_ns // _NS)          # the SQLite write: outside the lock

    def _read_symbols(self, now_ns: int) -> None:
        """One `/symbols` read outside the lock; its declarations applied under it."""
        try:
            body = self.transport.fetch_symbols()
        except tst.TransportError as exc:
            with self.lock:
                self.symbols_reads[exc.reason] += 1
            _log.warning("tickstream runtime: /symbols read failed (%s)", exc.reason)
            for root in self.roots:                      # could not look: replace the last declaration
                self._publish_identity(root, {}, [], now_ns // _NS)
            if self.levels:                              # a failed read lists nothing (MAR-230)
                tickstream_levels.publish_listing(None, now_ns // _NS)
            return
        try:
            obj = json.loads(body)
        except (ValueError, TypeError, RecursionError):
            obj = None
        rows = obj.get("futures") if isinstance(obj, dict) else obj
        if self.levels:
            tickstream_levels.publish_listing(tickstream_levels.listed_symbols(obj), now_ns // _NS)
        self._load_stored_identities()                   # the bar store read: outside the lock
        with self.lock:
            if not isinstance(rows, list):
                self.symbols_reads["unreadable body"] += 1
                rows = []
            else:
                self.symbols_reads["ok"] += 1
            refs = [r for r in (tsf.parse_symbol_ref(x) for x in rows) if r.get("kind") == "symbol_ref"]
            if len(refs) < len(rows):
                self.symbols_reads["unreadable rows"] += len(rows) - len(refs)
            observed_s = now_ns // _NS
            for root in self.roots:
                self._declare(root, [r for r in refs if r["symbol"] == root], observed_s, now_ns,
                              some_rows_unreadable=len(refs) < len(rows))

    def _declare(self, root: str, refs: list[dict[str, Any]], observed_s: int, now_ns: int, *,
                 some_rows_unreadable: bool = False) -> None:
        distinct = {(r.get("contract"), r.get("contract_since_s")) for r in refs}
        if len(distinct) == 1:
            ref = refs[0]
            epoch = tsc.ContractEpoch.from_symbol_ref(ref, observed_at_s=observed_s)
            decl = {"identity": ref.get("identity"), "contract": ref.get("contract"),
                    "contract_since_s": ref.get("contract_since_s"),
                    "subscribed": ref.get("subscribed"), "streaming": ref.get("streaming")}
            if epoch is not None and epoch.contract and epoch.since_s is None:
                # The two-read rule (MAR-225). The `since` below is a first read, not a vendor date: it
                # also reaches the records' `epoch_since_s`. Only `declarations` names the basis. If the
                # vendor later declares a date, the key changes and the book is dropped once as a roll.
                since = self._first_observed(root, epoch.contract, observed_s)
                epoch = dataclasses.replace(epoch, since_s=since)
                decl.update(identity="declared", contract_since_s=since, contract_since_basis="first_observed")
        else:
            # Not listed, or listed twice with different declarations: no readable declaration —
            # the newest observation is then unreadable and every record of the root `unverified`.
            epoch = None
            decl = {"identity": "unverified",
                    "reason": ("listed with conflicting declarations" if refs else
                               "not in a readable /symbols row" if some_rows_unreadable else
                               "not listed by /symbols")}
        epoch = epoch or tsc.ContractEpoch(root, None, None, observed_s)
        previous = next((e for e in reversed(self.epochs[root]) if e.readable), None)
        if previous is not None and epoch.readable and (previous.contract, previous.since_s) != (
                epoch.contract, epoch.since_s):
            self.state.note_roll(root, now_ns, f"{previous.contract} → {epoch.contract}")
            futures_quote.drop_book(root, publisher="feed")
            self.last_book.pop(root, None)
            self.roll_cutoff_ns[root] = now_ns
        self.epochs[root].append(epoch)
        self.declarations[root] = {**decl, "observed_at_s": observed_s}
        self._publish_identity(root, decl, refs, observed_s)
        if epoch.readable:
            table, key = self.declared_through[root], (epoch.contract, epoch.since_s)
            table[key] = max(table.get(key, 0), observed_s)

    def _publish_identity(self, root: str, decl: dict[str, Any], refs: list[dict[str, Any]],
                          observed_s: int) -> None:
        """Every applied `/symbols` outcome of the shared feed goes to the one futures identity
        service, declared or not, so an unreadable read replaces the last declaration and never
        leaves it standing. It carries the read's own time and holds for two poll intervals (one
        missed read). A `first_observed` start is a first read and not a vendor date, so it is not
        passed as `effective_from_s`. Publishing never stops the feed."""
        declared = decl.get("identity") == "declared"
        first_observed = decl.get("contract_since_basis") == "first_observed"
        try:
            futures_identity.record_vendor_declaration(
                root, contract=decl.get("contract") if declared else None,
                effective_from_s=decl.get("contract_since_s") if declared and not first_observed else None,
                observed_at_s=observed_s, valid_for_s=2 * SYMBOLS_POLL_S,
                source=f"{tst.PROVIDER}:/symbols",
                exchange=refs[0].get("exchange") if declared and refs else None)
        except Exception as exc:  # noqa: BLE001 — identity publishing never stops the feed
            _log.warning("tickstream runtime: identity publish failed (%s)", type(exc).__name__)

    def _pump(self, now_ns: int) -> None:
        """Apply queued events to `FeedState`, then build and publish canonical records from them.
        Callers hold `self.lock`."""
        self._tee.events = []
        self.state.pump()
        events = self._tee.events
        for event in events:
            kind = event.get("event")
            gen = event.get("generation")
            recv = event.get("recv_ns")
            if kind in ("disconnected", "ended") and not isinstance(recv, int):
                recv = now_ns                  # the owner's last `ended` has no receipt time (MAR-261)
            if kind == "connecting":
                if self.levels and not self.owner.levels:     # the owner dropped them (MAR-230)
                    self.levels = ()
                    tickstream_levels.publish_dropped(self.owner.levels_dropped or "levels dropped")
                if self.levels:
                    tickstream_levels.publish_connection(connected=True, generation=gen)
                for root in self.roots:
                    futures_quote.publish_connection(root, connected=True, generation=gen,
                                                     publisher="feed")
                    self.gens[root].append({"gen": gen, "start_ns": recv, "first_ts_s": None,
                                            "realtime_since_ns": None, "end_ns": None})
                self.last_book.clear()
                self._last_frame_ns = None
            elif kind in ("disconnected", "ended"):
                # A dead socket goes quiet before it is seen to end: that gap is a silence too.
                if self._last_frame_ns is not None and recv - self._last_frame_ns >= SILENCE_LOSSY_S * _NS:
                    self._taint(self._last_frame_ns, "silence", until_ns=recv)
                self._last_frame_ns = None
                if self.levels:
                    tickstream_levels.publish_connection(connected=False, generation=gen)
                if self.level_days is not None:
                    self.level_days.on_disconnect(recv // _NS)
                for root in self.roots:
                    futures_quote.publish_connection(root, connected=False, generation=gen,
                                                     publisher="feed")
                    g = self._gen(root)
                    if g is not None and g["gen"] == gen and g["end_ns"] is None:
                        g["end_ns"] = recv
                self.last_book.clear()
            elif kind == "frame" and gen == self.state.generation and self.state.connected:
                if self._last_frame_ns is not None and recv - self._last_frame_ns >= SILENCE_LOSSY_S * _NS:
                    self._taint(self._last_frame_ns, "silence", until_ns=recv)
                self._last_frame_ns = recv
                parsed = event["parsed"]
                if parsed.get("kind") == "warning":
                    self._taint(recv, "vendor_warning")
                elif parsed.get("kind") == "control" and parsed.get("upstream_state_changed"):
                    self._taint(recv, "upstream_feed_changed")
                self._record(parsed, recv, gen)
        if self.sub.dropped > self._dropped_seen:
            # The full queue refused frames NEWER than the events it held, so up to now: the loss runs
            # from this drain's first event (FeedState bounds it from there too) to now.
            first = min((e["recv_ns"] for e in events if isinstance(e.get("recv_ns"), int)), default=now_ns)
            self._taint(first, "consumer_dropped", until_ns=max(first, now_ns))
            self._dropped_seen = self.sub.dropped

    def _gen(self, root: str) -> dict[str, Any] | None:
        return self.gens[root][-1] if self.gens[root] else None

    def _taint(self, at_ns: int, kind: str, roots: Iterable[str] | None = None, *,
               until_ns: int | None = None) -> None:
        for root in roots or self.roots:
            self.taints[root].append((at_ns, at_ns if until_ns is None else until_ns, kind))

    def _record_level(self, parsed: dict[str, Any], recv_ns: int, gen: int) -> None:
        """One ETF or index level (MAR-230): its own delay evidence, then the level store."""
        symbol = parsed.get("symbol")
        evidence = self.level_evidence.get(symbol)
        if evidence is None or symbol not in self.levels:   # not asked, or dropped after a refusal
            self.records["level:not_subscribed"] += 1
            return
        evidence.add(parsed["ts_s"], recv_ns, gen, check_old=True)
        dc = delay_class(self.declared(), evidence, gen)
        tickstream_levels.publish_level(
            symbol, price=parsed["price"], ts_s=parsed["ts_s"], received_at_ns=recv_ns, generation=gen,
            delay_class=dc, flags=parsed.get("flags", frozenset()))
        if self.level_days is not None:
            clean = not parsed.get("flags")
            self.level_days.on_level(symbol, price=parsed["price"], ts_s=parsed["ts_s"],
                                     recv_s=recv_ns // _NS, realtime=dc == "realtime" and clean,
                                     warming=dc is None and clean and evidence.streak > 0)
        self.records["level:published"] += 1

    def _record(self, parsed: dict[str, Any], recv_ns: int, gen: int) -> None:
        kind = parsed.get("kind")
        if kind == "level":
            self._record_level(parsed, recv_ns, gen)
            return
        root = parsed.get("symbol")
        if kind not in ("book", "trade") or root not in self.evidence:
            return
        g = self._gen(root)
        # The coverage of a connection starts at the root's first trade, or at the first book of a
        # primary book root. Another root's book only serves its quote (MAR-292).
        if g is not None and g["gen"] == gen and g["first_ts_s"] is None and (
                kind == "trade" or root in tf.PRIMARY_BOOK_ROOTS):
            g["first_ts_s"] = parsed["ts_s"]
        # The evidence source (MAR-225): book frames for a root in `tf.PRIMARY_BOOK_ROOTS`, its own
        # trades for another root. One source per root, never both, never another root's.
        evidence_kind = "book" if root in tf.PRIMARY_BOOK_ROOTS else "trade"
        if kind == evidence_kind:
            self.evidence[root].add(parsed["ts_s"], recv_ns, gen, check_old=evidence_kind == "trade")
        dc = delay_class(self.declared(), self.evidence[root], gen)
        if g is not None and g["gen"] == gen and kind == evidence_kind:
            if dc == "realtime" and g["realtime_since_ns"] is None:
                g["realtime_since_ns"] = recv_ns
            elif dc != "realtime" and g["realtime_since_ns"] is not None:
                g["realtime_since_ns"] = None
                self._taint(recv_ns, "delay_not_realtime", [root])
        epochs = list(self.epochs[root])
        if kind == "book":
            if recv_ns < self.roll_cutoff_ns.get(root, 0):
                self.records["book:before_roll"] += 1
                return
            held = self.last_book.get(root)
            if held is not None and parsed["ts_s"] < held.meta.event_at.second:
                # An OLDER vendor second than the book held: never replaces it (a same-second
                # repeat does — ~7 frames/s on whole-second stamps). Counted, not published.
                self.records["book:out_of_order"] += 1
                return
            rec = tsc.book(parsed, epochs=epochs, received_at_ns=recv_ns, connection_generation=gen,
                           delay_class=dc)
            self.last_book[root] = rec
            self.lag_ms[root]["book"].append((recv_ns - parsed["ts_s"] * _NS) / 1e6)
            futures_quote.publish_book(root, rec, publisher="feed")
            if root in tf.PRIMARY_BOOK_ROOTS:       # a history for each root would cost box memory
                try:
                    self.depth.add(root, rec)
                except Exception as exc:  # noqa: BLE001 — the depth panel's history must never stop the pump
                    self.records["depth:error"] += 1
                    _log.warning("tickstream runtime: depth history add failed (%s)", type(exc).__name__)
        else:
            rec = tsc.trade(parsed, epochs=epochs, received_at_ns=recv_ns, connection_generation=gen,
                            delay_class=dc)
            self.last_trade[root] = rec
            self.lag_ms[root]["trade"].append((recv_ns - parsed["ts_s"] * _NS) / 1e6)
            self._keep_flow(root, gen, parsed, rec)
            if self.verifier is not None:
                tape, ident = self.tape[root], rec.meta.identity
                if len(tape) >= TAPE_MAX:
                    # The lost print's own vendor second names the span it damaged, not this receipt.
                    self._taint(tape.popleft()[1] * _NS, "tape_buffer_full", [root])
                declared = str(ident.status) == "declared"
                tape.append((gen, parsed["ts_s"], rec.price, rec.size, parsed.get("side"),
                             ident.contract if declared else None,
                             ident.epoch_since_s if declared else None))
        self.records[f"{kind}:{rec.meta.identity.status}"] += 1

    def _keep_flow(self, root: str, gen: int, parsed: dict[str, Any], rec: Any) -> None:
        """Keep one print for the board order flow. A print that leaves the window or the bound moves
        `flow_cut_s`, so `flow_window` never starts inside a second that lost a print."""
        ident = rec.meta.identity
        flow = self.flow[root]
        flow.append((gen, parsed["ts_s"], rec.price, rec.size, parsed.get("side"),
                     ident.contract if str(ident.status) == "declared" else None))
        oldest = parsed["ts_s"] - FLOW_WINDOW_S
        while flow and (len(flow) > FLOW_MAX or flow[0][1] < oldest):
            lost = flow.popleft()[1]
            self.flow_cut_s[root] = max(self.flow_cut_s.get(root, lost), lost)

    def flow_window(self, root: str, *, since_s: int | None = None) -> dict[str, Any]:
        """The board order-flow tail of `root` (MAR-230 task 1): its prints on the OPEN connection, from
        the latest of these seconds to now:

        * the connection's first second of the root, and the time it measured realtime (+ clock skew);
        * now minus `FLOW_WINDOW_S`, and the second after a print the window lost;
        * the second after the newest loss event (silence, overflow, vendor warning, upstream change);
        * the second after a print with no declared contract, or of another contract than the newest.

        `{ok: False, reason}` when the root is not served: no open connection, no trade print of the root
        on it, a delay class that is not realtime, no frame for `SILENCE_LOSSY_S`, or no print of the root
        for `TRADE_STALE_AFTER_S` (the trade tape's own `receiving` rule). Other roots' frames never make
        this root fresh. `to_s` is the newest print's second. An empty tail is `ok` with no prints: the
        caller says so. Missing is never zero.

        `since_s` (the live candle read, MAR-230): give only the prints at or after it, so the walk under
        the lock stops there. A contract change before `since_s` is then not seen, so `from_s` is exact
        only when it is at or after `since_s`. When it is before `since_s`, the tail covers `since_s`."""
        with self.lock:
            now = self.clock_ns()
            if root not in self.flow:
                return {"ok": False, "reason": f"{root} is not a root of the shared feed"}
            if self.owner.end_reason is not None or self.owner.needs_operator:
                return {"ok": False, "reason": "the feed has ended "
                        f"({self.owner.end_reason or tf.NEEDS_OPERATOR})"}
            g = self._gen(root)
            if not self.state.connected or g is None or g["end_ns"] is not None:
                return {"ok": False, "reason": "no open connection"}
            channel = self.owner.subscriptions.get(f"{root}:ticks", "requested")
            if channel != "receiving":
                return {"ok": False, "reason": f"not served: no trade print of {root} on this connection "
                        f"(ticks channel {channel})"}
            dc = delay_class(self.declared(), self.evidence[root], self.state.generation)
            if dc != "realtime" or g["realtime_since_ns"] is None or g["first_ts_s"] is None:
                return {"ok": False, "reason": f"the delay class of {root} is not measured realtime "
                        "on this connection"}
            last = self._last_frame_ns
            if last is None or now - last >= SILENCE_LOSSY_S * _NS:
                return {"ok": False, "reason": f"no frame for {SILENCE_LOSSY_S} s or more (silence)"}
            flow = self.flow[root]
            newest = flow[-1][1] if flow and flow[-1][0] == g["gen"] else None
            if newest is None or now // _NS - newest > TRADE_STALE_AFTER_S:
                return {"ok": False, "reason": f"not served: no {root} print for more than "
                        f"{TRADE_STALE_AFTER_S} s on this connection"}
            start = max(g["first_ts_s"], g["realtime_since_ns"] // _NS + MAX_FUTURE_SKEW_S,
                        now // _NS - FLOW_WINDOW_S)
            if root in self.flow_cut_s:
                start = max(start, self.flow_cut_s[root] + 1)
            hit = [until for _, until, _ in self.taints[root] if until >= (start - MAX_FUTURE_SKEW_S) * _NS]
            if hit:
                start = max(start, max(hit) // _NS + MAX_FUTURE_SKEW_S + 1)
            floor = start if since_s is None else max(start, since_s)
            tail: list[tuple] = []
            contract = None
            for t in reversed(flow):
                if t[0] != g["gen"] or t[1] < floor - MAX_FUTURE_SKEW_S:
                    break
                if t[1] < floor:
                    continue
                if t[5] is None or (contract is not None and t[5] != contract):
                    start = t[1] + 1             # a whole second: never half of one
                    break
                contract = t[5]
                tail.append(t)
            prints = [{"ts_s": t[1], "price": t[2], "size": t[3], "side": t[4]}
                      for t in reversed(tail) if t[1] >= start]
            return {"ok": True, "root": root, "prints": prints, "contract": contract if prints else None,
                    "from_s": start, "to_s": newest, "generation": g["gen"], "delay_class": dc}

    # --- the live view the bar verifier reads (dataservices/tickstream_bars.py) ---------------- #
    def coverage_start_s(self, root: str) -> int | None:
        """The first vendor second from which this connection can cover the root, or None."""
        with self.lock:
            g = self._gen(root)
            if g is None or g["end_ns"] is not None or g["first_ts_s"] is None \
                    or g["realtime_since_ns"] is None:
                return None
            return max(g["first_ts_s"], g["realtime_since_ns"] // _NS + MAX_FUTURE_SKEW_S)

    def coverage(self, root: str, s: int, e: int) -> str | None:
        """Condition 1 of a verified span: None when ONE connection covered `[s, e)`, "pending"
        when that cannot be decided yet, else the failure's reason."""
        need = (e + tb.LIVE_SETTLE_S) * _NS
        with self.lock:
            now = self.clock_ns()
            for g in reversed(self.gens[root]):
                if g["first_ts_s"] is None or g["first_ts_s"] >= s:
                    continue
                since = g["realtime_since_ns"]
                if since is None or since > (s - MAX_FUTURE_SKEW_S) * _NS:
                    return tb.LIVE_NOT_REALTIME
                if g["end_ns"] is not None and g["end_ns"] < need:
                    return tb.LIVE_DISCONNECT
                if g["end_ns"] is None and now < need:
                    return "pending"
                last = self._last_frame_ns
                if g["end_ns"] is None and (last is None or last < need):
                    # No frame received since before the window closed: a gap that is still open.
                    if last is None or now - last < SILENCE_LOSSY_S * _NS:
                        return "pending"
                    return "a loss event during the span (silence)"
                lo = (s - MAX_FUTURE_SKEW_S) * _NS
                for first, until, kind in self.taints[root]:
                    if first <= need and until >= lo:
                        return f"a loss event during the span ({kind})"
                self._covering[root] = g["gen"]
                return None
            return tb.LIVE_NO_SINGLE_CONNECTION

    def prints(self, root: str, s: int, e: int) -> list[dict[str, Any]]:
        with self.lock:
            gen = self._covering.get(root)
            return [{"ts_s": t[1], "price": t[2], "size": t[3], "side": t[4], "contract": t[5],
                     "contract_since_s": t[6]} for t in self.tape[root] if t[0] == gen and s <= t[1] < e]

    def connection(self, root: str) -> dict[str, Any] | None:
        """The connection that covered the root's last judged span (MAR-231), or None. It gives the box
        clock just before the socket opened (the subscribe frames follow on that socket), the first vendor
        second of the root on it, and when the root was measured realtime on it."""
        with self.lock:
            gen = self._covering.get(root)
            for g in self.gens[root]:
                if g["gen"] == gen:
                    return {"generation": g["gen"], "connecting_at_ns": g["start_ns"],
                            "first_vendor_ts_s": g["first_ts_s"], "realtime_since_ns": g["realtime_since_ns"]}
        return None

    def declaration_table(self, root: str) -> dict[tuple[str, int], int]:
        with self.lock:
            return dict(self.declared_through[root])

    def observed_since(self, root: str) -> frozenset[tuple[str, int]]:
        """The keys of `declaration_table` whose `since` is a first observation (the two-read rule)."""
        with self.lock:
            return frozenset(self.observed_keys[root])

    def observed_epoch(self, root: str) -> tuple[str, int] | None:
        """The current two-read epoch (contract, first observed second) of `root`, or None."""
        with self.lock:
            return self.observed_run.get(root)

    def _load_stored_identities(self) -> None:
        """Read the bar store's newest identity of each root once, before the first `/symbols` read
        is applied. It runs outside the lock: a store write must not stall the pump."""
        if self.stored_identity is not None:
            return
        found: dict[str, tuple[str, int | None] | None] = {}
        for root in self.roots:
            try:
                found[root] = self.verifier.store.newest_identity(root) if self.verifier is not None else None
            except Exception as exc:  # noqa: BLE001 — a store fault only loses the bridge over a restart
                _log.warning("tickstream runtime: bar store identity read failed (%s)", type(exc).__name__)
                found[root] = None
        self.stored_identity = found

    def _first_observed(self, root: str, contract: str, observed_s: int) -> int:
        """The start of the current run of `/symbols` reads that name `contract` (the two-read rule).
        A new contract starts a new run at this read. After a restart, the run goes on from the store's
        newest verified or REST-only span when it names the same contract. The read that confirmed
        that span and this read bracket the time between them. Called under the lock."""
        run = self.observed_run.get(root)
        if run is None:
            stored = (self.stored_identity or {}).get(root)
            if stored is not None and stored[0] == contract and isinstance(stored[1], int) \
                    and stored[1] <= observed_s:
                run = stored
        if run is None or run[0] != contract:
            run = (contract, observed_s)
        self.observed_run[root] = run
        self.observed_keys[root].add(run)
        return run[1]

    def _prune(self) -> None:
        """Live prints of decided spans are no longer needed (bars hold what was verified)."""
        with self.lock:
            for root in self.roots:
                keep_from = self.verifier.next_s.get(root)
                tape = self.tape[root]
                while keep_from is not None and tape and tape[0][1] < keep_from:
                    tape.popleft()

    # --- read --------------------------------------------------------------------------------- #
    def root_status(self, root: str, now_ns: int) -> dict[str, Any]:
        """What this root still lacks before a quote can be `live` (module docstring)."""
        gen = self.state.generation
        decl = self.declarations[root]
        dc = delay_class(self.declared(), self.evidence[root], gen) if self.state.connected else None
        asked = tf.channel_symbols([root])
        channels = {c: self.owner.subscriptions.get(f"{root}:{c}", "requested") for c in tf.CHANNELS if asked[c]}
        observed = decl.get("observed_at_s")
        decl_age = None if observed is None else now_ns // _NS - observed
        missing = []
        if self.owner.end_reason is not None or self.owner.needs_operator:
            missing.append(f"the feed has ended ({self.owner.end_reason or 'needs operator attention'})")
        if not self.state.connected:
            missing.append("no open connection")
        if decl.get("identity") != "declared":
            missing.append("no readable /symbols declaration")
        if decl_age is None or decl_age > futures_quote.RECONFIRM_MAX_AGE_S:
            missing.append(f"the newest /symbols read is older than {futures_quote.RECONFIRM_MAX_AGE_S} s")
        if not self.state.connected or any(v != "receiving" for v in channels.values()):
            missing.append("a channel has not received data on this connection")
        if dc != "realtime":
            missing.append("delay class not realtime (operator declaration and this root's "
                           "measured frames are both required)")
        bstate, breason = self.state.book_state(root, now_ns, declared=decl.get("identity") == "declared")
        if bstate != "live":
            missing.append(f"the book is {bstate}: {breason}")
        return {"root": root, "declaration": {**decl, "age_s": decl_age}, "channels": channels,
                "connected": self.state.connected, "delay_class": dc,
                "delay_evidence": self.evidence[root].as_dict(gen),
                "book": {"state": bstate, "reason": breason},
                "continuity": self.state.continuity(root),
                "loss_counts": dict(sorted(self.state.loss_counts[root].items())),
                "ready_for_live_quote": not missing, "missing": missing,
                "sample": self._sample(root, now_ns)}

    def _sample(self, root: str, now_ns: int) -> dict[str, Any]:
        """The newest book and trade of `root` as received, their receipt lags and the connection log —
        what an activation check reads (owner-only route). Callers hold the lock."""
        def lags(values: deque[float]) -> dict[str, Any]:
            v = sorted(values)
            if not v:
                return {"n": 0}
            def q(p: float) -> float:
                return round(v[min(len(v) - 1, int(p * len(v)))], 1)
            return {"n": len(v), "min": round(v[0], 1), "p50": q(0.5), "p95": q(0.95), "max": round(v[-1], 1),
                    "basis": "receipt minus whole-second vendor time (0-1000 ms of it is the vendor's rounding); "
                             "per published frame (same-second repeats included), nearest-rank percentiles"}
        book, trade = self.last_book.get(root), self.last_trade.get(root)
        out: dict[str, Any] = {"book": None, "trade": None,
                               "book_lag_ms": lags(self.lag_ms[root]["book"]),
                               "trade_lag_ms": lags(self.lag_ms[root]["trade"]),
                               "connections": [{"generation": g["gen"], "start_ns": g["start_ns"],
                                                "end_ns": g["end_ns"], "first_vendor_ts_s": g["first_ts_s"],
                                                "realtime_since_ns": g["realtime_since_ns"]}
                                               for g in list(self.gens[root])[-5:]]}
        if book is not None:
            out["book"] = {**book.meta.to_dict(), "age_s": round(now_ns / _NS - book.meta.event_at.second, 1),
                           "bid": [str(book.bids[0][0]), str(book.bids[0][1])] if book.bids else None,
                           "ask": [str(book.asks[0][0]), str(book.asks[0][1])] if book.asks else None,
                           "levels": [len(book.bids), len(book.asks)]}
        if trade is not None:
            out["trade"] = {**trade.meta.to_dict(), "age_s": round(now_ns / _NS - trade.meta.event_at.second, 1),
                            "price": str(trade.price), "size": str(trade.size),
                            "aggressor": None if trade.aggressor is None else str(trade.aggressor)}
        return out

    def status(self) -> dict[str, Any]:
        now = self.clock_ns()
        with self.lock:
            roots = [self.root_status(r, now) for r in self.roots]
            out = {"roots": roots, "declared_delay_class": self.declared(),
                   "records": dict(sorted(self.records.items())),
                   "symbols_reads": dict(sorted(self.symbols_reads.items())),
                   "symbols_poll_s": SYMBOLS_POLL_S, "state_counts": dict(sorted(self.state.counts.items()))}
        out["feed"] = self.owner.status()
        out["needs_operator"] = out["feed"]["needs_operator"]
        out["verified_bars"] = ({"enabled": False, "setting": None}
                                if self.verifier is None else {"enabled": True, "thread_alive": self.verify_thread is not None and self.verify_thread.is_alive(),
                                    **self.verifier.status()})
        out["quote_facade"] = futures_quote.shadow_report(limit=20)
        # What the identity service decided from this feed's /symbols reads (MAR-230).
        out["contract_identity"] = futures_identity.shadow_report(limit=20)
        with self.lock:
            gen = self.state.generation
            evidence = {s: e.as_dict(gen) for s, e in self.level_evidence.items()}
        out["levels"] = {**tickstream_levels.status(), "delay_evidence": evidence}
        out["level_days"] = (self.level_days.status() if self.level_days is not None
                             else {"ok": False, "reason": "the level days are not recorded"})
        out["auto_backfill"] = self.auto_backfill.status(
            active=self.verify_thread is not None and self.verify_thread.is_alive())
        out["recording"] = self.recording_status()
        return out

    def recording_status(self) -> dict[str, Any]:
        """The recording's counts, halt and bytes per UTC date. Fixed reasons only, never a path."""
        if self.recorder is None:
            return {"ok": False, "reason": "the feed is not recorded"}
        if self.recording_refusal is not None and self.recording is None and self._closed_recording is None:
            return {"ok": False, "reason": self.recording_refusal}
        rec = self.recording or self._closed_recording
        active = self.recording is not None
        thread_alive = self.record_thread is not None and self.record_thread.is_alive()
        out: dict[str, Any] = {"ok": True, "active": active, "thread_alive": thread_alive,
                               "budget_bytes": RECORDING_BUDGET_BYTES,
                               "stops_at_bytes": RECORDING_BUDGET_BYTES - RECORDING_RESERVE_BYTES,
                               "retention": "none: nothing in this recording is deleted automatically"}
        if rec is not None:
            snap = rec.status()
            if snap is None:
                out["busy"] = "the recording is writing; its counts were not read"
            else:
                out.update(snap)
        # `ok` False whenever the recording is not writing as it should: a refusal, a failed write, a
        # halt or a dead thread. The reason is fixed text or the disk guard's own fixed-shape note.
        problem = (self.recording_refusal or out.get("failure") or out.get("halted")
                   or (None if thread_alive or not active else "the recording thread is not running"))
        if problem is not None:
            out["ok"], out["reason"] = False, problem
        out["storage"] = self._recording_storage()
        return out

    def _recording_storage(self) -> dict[str, Any]:
        """Bytes per UTC date, read at most once every RECORDING_STORAGE_TTL_S: the walk reads the disk."""
        now = time.monotonic()
        cached = self._storage_cache
        if cached is not None and now - cached[0] < RECORDING_STORAGE_TTL_S:
            return cached[1]
        try:
            rep = storage_report(self.recorder.feed_dir)
        except Exception as exc:  # noqa: BLE001 — a storage read never breaks the status
            out = {"ok": False, "reason": f"storage unreadable ({type(exc).__name__})"}
        else:
            out = {"ok": True, "tree_bytes": rep["tree_bytes"], "closed_by_utc_date": rep["closed_by_utc_date"]}
        self._storage_cache = (now, out)
        return out


class AutoBackfill:
    """The scheduled backfill: after each UTC 4h boundary + `AUTO_BACKFILL_DELAY_S`, one
    `backfill_start` per root, in turn (one run at a time). A restart gap then fills without the
    operator. Always on since MAR-190 group 2 removed the switch `tickstream_auto_backfill` (box value
    `on`). It runs only while the feed runs."""

    def __init__(self, roots: Iterable[str]) -> None:
        self.roots = tuple(roots)
        self.due_s: int | None = None
        self.queue: list[str] = []
        self.outcomes: Counter[str] = Counter()
        self.last: dict[str, Any] | None = None

    @staticmethod
    def next_due(now_s: int) -> int:
        due = now_s - now_s % AUTO_BACKFILL_PERIOD_S + AUTO_BACKFILL_DELAY_S
        return due if due > now_s else due + AUTO_BACKFILL_PERIOD_S

    def step(self, now_s: int, *, start: Callable[..., dict[str, Any]] | None = None) -> None:
        if self.due_s is None:
            self.due_s = self.next_due(now_s)
        if now_s >= self.due_s and not self.queue:
            self.queue, self.due_s = list(self.roots), self.next_due(now_s)
        if not self.queue:
            return
        res = (start or backfill_start)(self.queue[0], AUTO_BACKFILL_DAYS)
        if not res.get("ok") and res.get("reason") == BACKFILL_BUSY:
            return                                       # the owner's run, or the previous root's: retry
        root = self.queue.pop(0)
        self.outcomes["started" if res.get("ok") else "refused"] += 1
        self.last = {"root": root, "at_s": now_s, "started": bool(res.get("ok")), "reason": res.get("reason")}

    def status(self, *, active: bool = True) -> dict[str, Any]:
        """`active` is false with no verifier thread: then nothing steps this schedule. `last.started` is
        the thread start only; the run's result is `GET /tickstream/feed/backfill`."""
        return {"enabled": True, "active": active, "setting": None,
                "next_due_s": self.due_s, "queue": list(self.queue),
                "outcomes": dict(sorted(self.outcomes.items())), "last": self.last,
                **({} if active else {"note": "the verifier thread is not running"})}


# --- the process's one runtime ------------------------------------------------------------------- #

_lock = threading.Lock()
_runtime: Runtime | None = None
_start_refusal: str | None = None


def _level_days() -> tickstream_level_days.Recorder | None:
    """The level-day recorder (MAR-230 item 2), or None when its store cannot open. The feed then
    runs, and the status route says that the days are not recorded."""
    try:
        store = tickstream_level_days.LevelDayStore(tickstream_level_days.default_path())
    except Exception as exc:  # noqa: BLE001 — a store fault never stops the feed
        _log.warning("tickstream runtime: level-day store failed (%s)", type(exc).__name__)
        return None
    return tickstream_level_days.Recorder(store, tf.LEVEL_SYMBOLS)


def recording_root() -> Path:
    """`<db dir>/marketdata/raw`: the root that the Studio lists recordings from
    (`dataservices/research_sources.py`)."""
    return Path(get_settings().db_path).parent / "marketdata" / "raw"


def _recorder(roots: list[str], levels: Iterable[str]) -> Recorder | None:
    """The recorder of the shared feed: its own feed key, the byte budget and the disk guard. A guard
    or budget halt resumes when it clears, with a gap mark. None when it cannot be built: the feed
    then runs, and the status route says that the feed is not recorded."""
    try:
        lineage = tr.lineage(roots, new_run_id(), levels=list(levels))
        return Recorder(recording_root(), lineage, rotate_bytes=RECORDING_ROTATE_BYTES,
                        guard_every=RECORDING_GUARD_EVERY,
                        guard=DiskGuard(budget_bytes=RECORDING_BUDGET_BYTES - RECORDING_RESERVE_BYTES))
    except Exception as exc:  # noqa: BLE001 — a recording fault never stops the feed
        _log.warning("tickstream runtime: recorder not built (%s)", type(exc).__name__)
        return None


def start_from_settings() -> dict[str, Any]:
    """Start the runtime when `tickstream_feed_roots` names roots; a no-op when empty (the default).
    Never raises: a refusal is recorded and shown on the status route."""
    global _runtime, _start_refusal
    try:
        roots = parse_roots(getattr(get_settings(), "tickstream_feed_roots", ""))
    except ValueError as exc:
        _start_refusal = f"tickstream_feed_roots is invalid ({exc})"
        return status()
    if not roots:
        return status()
    with _lock:
        if _runtime is not None:
            return status()
        verifier = tb.Verifier(roots, tb.BarStore(tb.default_path()), fetch=tst.fetch_ticks)
        rt = Runtime(roots, verifier=verifier, levels=tf.LEVEL_SYMBOLS, level_days=_level_days(),
                     recorder=_recorder(roots, [s for s in tf.LEVEL_SYMBOLS if s not in roots]))
        try:
            rt.start()
        except tf.BudgetRefused as exc:
            _start_refusal = exc.reason
            return status()
        except Exception as exc:  # noqa: BLE001 — a failed start leaves the app running, feed off
            _start_refusal = f"feed start failed ({type(exc).__name__})"
            return status()
        _runtime, _start_refusal = rt, None
    return status()


def stop() -> None:
    global _runtime
    with _lock:
        rt, _runtime = _runtime, None
    if rt is not None:
        rt.stop()


def current() -> Runtime | None:
    return _runtime


def status() -> dict[str, Any]:
    """Owner-only read: whether the runtime runs, why not, and its state when it does."""
    raw = getattr(get_settings(), "tickstream_feed_roots", "")
    rt = _runtime
    base = {"setting": "tickstream_feed_roots", "configured_roots": raw or "",
            "running": rt is not None and rt.alive(), "start_refusal": _start_refusal,
            "role": "the shared TickStream feed: one `feed` connection, every configured root"}
    if rt is None:
        return {**base, "note": "OFF — set tickstream_feed_roots (an operator act) to start it"
                if not raw else "not running — see start_refusal"}
    return {**base, **rt.status()}


# --- the REST-only backfill (owner decision 2026-10-30) ------------------------------------------- #

_backfill_lock = threading.Lock()
_backfill: dict[str, Any] = {"running": False, "started_at_s": None, "last": None}


def backfill_start(root: str, days: int = tb.BACKFILL_DAYS, *, fetch: Callable[..., str] = tst.fetch_ticks,
                   fetch_symbols: Callable[[], str] = tst.fetch_symbols,
                   clock_s: Callable[[], float] = time.time, wait: bool = False) -> dict[str, Any]:
    """Start ONE background `tb.backfill` of `root` (its missing spans as `rest_only`); refused while one
    runs. `wait` joins the run (tests). Returns `backfill_status()`."""
    try:
        roots = parse_roots(root)
    except ValueError:
        return {**backfill_status(), "ok": False, "reason": "root must be a futures root code"}
    if len(roots) != 1:
        return {**backfill_status(), "ok": False, "reason": "one root per backfill"}
    if isinstance(days, bool) or not isinstance(days, int) or not 1 <= days <= tb.BACKFILL_DAYS:
        return {**backfill_status(), "ok": False, "reason": f"days is 1..{tb.BACKFILL_DAYS}"}
    with _backfill_lock:
        busy = _backfill["running"]
        if not busy:
            _backfill.update(running=True, started_at_s=int(clock_s()))
    if busy:
        return {**backfill_status(), "ok": False, "reason": BACKFILL_BUSY}

    live = current()                                     # no `_lock`: the start holds it while threads begin
    observed = live.observed_epoch(roots[0]) if live is not None and roots[0] in live.roots else None

    def run() -> None:
        try:
            res = tb.backfill(tb.BarStore(tb.default_path()), roots[0], fetch=fetch, fetch_symbols=fetch_symbols,
                              now_s=int(clock_s()), days=days, observed=observed)
        except Exception as exc:  # noqa: BLE001 — never raised into a thread; the type only
            res = {"root": roots[0], "ok": False, "reason": f"backfill failed ({type(exc).__name__})"}
        with _backfill_lock:
            _backfill.update(running=False, last={**res, "finished_at_s": int(clock_s())})

    t = threading.Thread(target=run, name="tickstream-backfill", daemon=True)
    try:
        t.start()
    except RuntimeError:                                 # no thread: never leave `running` set
        with _backfill_lock:
            _backfill.update(running=False)
        return {**backfill_status(), "ok": False, "reason": "the backfill thread could not start"}
    if wait:
        t.join()
    return {**backfill_status(), "ok": True}


def backfill_status() -> dict[str, Any]:
    with _backfill_lock:
        return {"running": _backfill["running"], "started_at_s": _backfill["started_at_s"],
                "last": _backfill["last"],
                "rule": "fills MISSING in-session spans the verifier passed, and failed spans whose only "
                        "failure was a live connection gap or a REST swap inside one second, as rest_only: "
                        "REST /ticks alone, NOT cross-verified with the live tape"}
