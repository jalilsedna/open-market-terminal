"""TickStream per-root book and trade-tape state (brief 69 T3) — pure, no clock, no socket.

`RootTape` is one root's state: the latest full book snapshot and the trade tape, with the labels
that read them. The owner's NQ collector kept this state first. It moved here unchanged, so the feed
owner's consumers build exactly the same reading. MAR-230 removed the collector.

`FeedState` is the default-OFF consumer of the feed owner (`dataservices/tickstream_feed.py`): it
drains one subscription and keeps one `RootTape` per root. Nothing in the app builds it
(`tests/test_tickstream_state.py`); reading what it holds is brief 69 T6, not this module.

🔑 The rules (owner, 2026-10-17, unchanged; brief 69 T3):
  * BOOK_LIVE_WINDOW_S (5 s) governs the BOOK only, TRADE_STALE_AFTER_S (30 s) the TRADE TAPE
    only, by the same rule (`_within`): the source `ts` last ADVANCED at most the window ago by
    receipt time, and box clock − source `ts` lies in [−MAX_FUTURE_SKEW_S, window]. A repeated
    frame, an older `ts`, a ping or a connected socket never refreshes either.
  * A book is a FULL snapshot that replaces the previous one whole — never a delta. A book from an
    earlier connection generation is no book: after a reconnect nothing is valid until a fresh
    snapshot arrives on the new generation.
  * The snapshot-derived touch (`bids[0]` / `asks[0]`) is the only quote evidence a frame carries;
    the vendor's REST `/quote` is a different source with its own cadence and is not read here.
    A last trade is a trade, never a quote.
  * Trade continuity is UNPROVEN by default (no sequence numbers are documented). In `FeedState`
    a `ticks_lagged` warning, a reconnect, a silence of SILENCE_LOSSY_S or a frame this consumer's
    queue dropped opens a LOSSY window; a new book never closes one (it cannot restore missing
    tape). A window is BOUNDED in vendor seconds — from the root's last trade before the loss to its
    first trade after — and only a disconnect, a silence or a consumer drop with a trade on both
    sides is RECONCILABLE from REST `/ticks` (`dataservices/tickstream_reconcile.py`): a
    `ticks_lagged` warning says prints were dropped but not since when, an upstream change may be a
    hole the vendor has too, and a roll spans two contracts. Continuity stays `lossy` either way.

Layering: `dataservices/`; standard library only — it reads the parser's typed results, never a
vendor frame's text.
"""
from __future__ import annotations

from collections import Counter, deque
from decimal import Decimal
from typing import Any

BOOK_LIVE_WINDOW_S = 5
TRADE_STALE_AFTER_S = 30
MAX_FUTURE_SKEW_S = 2
#: A connection silent this long (no frame of any kind) leaves a hole in the tape: a dead socket
#: can hold the vendor's slot up to 45 s (documented), the same bound brief 69 names.
SILENCE_LOSSY_S = 45
#: Loss windows kept per root (older ones are counted, never forgotten silently).
MAX_LOSS_WINDOWS = 50
#: The loss kinds whose hole REST `/ticks` can fill: the vendor kept printing, we did not receive.
RECONCILABLE_LOSSES = frozenset({"disconnect", "silence", "consumer_dropped"})
#: Reconciliation attempts per window before it is `exhausted` and offered no more (it stays lossy).
RECONCILE_MAX_ATTEMPTS = 6
#: Wait before retrying an `incomplete` window: this × 2^(attempts − 1) seconds (30 s … 16 min).
RECONCILE_RETRY_BASE_S = 30

_NS = 1_000_000_000


def age_s(now_ns: int, ts_s: int) -> float:
    """For DISPLAY only (rounded); every threshold compares exact nanoseconds."""
    return round((now_ns - ts_s * _NS) / _NS, 3)


def since_s(now_ns: int, at_ns: int) -> float:
    return round((now_ns - at_ns) / _NS, 3)


def _within(now_ns: int, *, ts_s: int, advanced_ns: int, window_s: int) -> str | None:
    """The one freshness rule, in exact integer nanoseconds: None when the source time last
    advanced at most `window_s` ago AND box clock − source time lies in
    [−MAX_FUTURE_SKEW_S, window_s]; else `clock_skew` or `stale`."""
    age_ns = now_ns - ts_s * _NS
    if age_ns < -MAX_FUTURE_SKEW_S * _NS:
        return "clock_skew"
    if now_ns - advanced_ns > window_s * _NS or age_ns > window_s * _NS:
        return "stale"
    return None


class RootTape:
    """One root's last full book and trade tape. Every method takes the time it should use."""

    def __init__(self, root: str) -> None:
        self.root = root
        self.book: dict | None = None
        self.book_generation: int | None = None
        self.book_recv_ns: int | None = None
        self.book_max_ts_s: int | None = None
        self.book_advanced_ns: int | None = None
        self.last_trade: dict | None = None
        self.trade_max_ts_s: int | None = None
        self.trade_advanced_ns: int | None = None
        self.trades: Counter[str] = Counter()
        self.volume = {"buy": Decimal(0), "sell": Decimal(0)}

    def apply_book(self, res: dict, recv_ns: int, generation: int) -> bool:
        """Replace the book with this full snapshot. True when its source `ts` advanced."""
        ts = res["ts_s"]
        advanced = self.book_max_ts_s is None or ts > self.book_max_ts_s
        if advanced:
            self.book_max_ts_s = ts
            self.book_advanced_ns = recv_ns
        self.book = res
        self.book_generation = generation
        self.book_recv_ns = recv_ns
        return advanced

    def apply_trade(self, res: dict, recv_ns: int) -> bool:
        """Count one print. True when its source `ts` advanced."""
        ts = res["ts_s"]
        advanced = self.trade_max_ts_s is None or ts > self.trade_max_ts_s
        if advanced:
            self.trade_max_ts_s = ts
            self.trade_advanced_ns = recv_ns
        self.last_trade = res
        self.trades["count"] += 1
        # A print with no exchange aggressor has side None (MAR-231). It counts as "unknown" and adds
        # to neither aggressor volume.
        side = res["side"]
        self.trades[side or "unknown"] += 1
        if side in self.volume:
            self.volume[side] += res["size"]
        return advanced

    def drop_book(self) -> None:
        """A connection ended or the contract rolled: a book never survives either."""
        self.book = None

    def current_book(self, generation: int) -> dict | None:
        return self.book if self.book is not None and self.book_generation == generation else None

    def book_state(self, now_ns: int, *, connected: bool, generation: int,
                   frames_this_connection: int, declared: bool) -> tuple[str, str]:
        """(state, reason) for the BOOK — the only label that can say `live`."""
        if not connected:
            return "disconnected", "no open connection"
        b = self.current_book(generation)
        if b is None:
            return "no_data", ("frames arriving — no book snapshot on this connection yet"
                               if frames_this_connection else
                               "session open — no frame received on this connection yet")
        age = age_s(now_ns, b["ts_s"])
        since = since_s(now_ns, self.book_advanced_ns)
        verdict = _within(now_ns, ts_s=b["ts_s"], advanced_ns=self.book_advanced_ns,
                          window_s=BOOK_LIVE_WINDOW_S)
        if verdict == "clock_skew":
            return "clock_skew", (f"book source time is {-age:.0f} s ahead of the box clock "
                                  f"(> {MAX_FUTURE_SKEW_S} s)")
        if verdict == "stale":
            return "stale", (f"book source time last advanced {since:.0f} s ago (event age "
                             f"{age:.0f} s; live needs <= {BOOK_LIVE_WINDOW_S} s) — market "
                             "session not checked (no verified calendar)")
        if not declared:
            return "identity_unverified", (f"book is advancing but the {self.root} front contract "
                                           "is not declared by the vendor")
        if b["flags"] & {"crossed_or_locked", "empty_bids", "empty_asks"}:
            return "invalid_book", "latest snapshot is crossed, locked or one-sided"
        return "live", (f"book source time advanced {since:.0f} s ago, event age {age:.0f} s "
                        "(box clock vs vendor clock, whole-second vendor time)")

    def trade_state(self, now_ns: int, *, connected: bool) -> tuple[str, str]:
        """(state, reason) for the TRADE TAPE — never `live`, never read by `book_state`."""
        t = self.last_trade
        if t is None or self.trade_advanced_ns is None:
            return "none", "no trade print received this run"
        age = age_s(now_ns, t["ts_s"])
        since = since_s(now_ns, self.trade_advanced_ns)
        verdict = _within(now_ns, ts_s=t["ts_s"], advanced_ns=self.trade_advanced_ns,
                          window_s=TRADE_STALE_AFTER_S)
        if verdict == "clock_skew":
            return "clock_skew", f"trade source time is {-age:.0f} s ahead of the box clock"
        if not connected or verdict == "stale":
            return "stale", (f"trade source time last advanced {since:.0f} s ago (receiving "
                             f"needs <= {TRADE_STALE_AFTER_S} s) — market session not checked")
        return "receiving", f"trade source time advanced {since:.0f} s ago, event age {age:.0f} s"


def _dec(value: Decimal | None) -> str | None:
    return None if value is None else format(value.normalize(), "f")


class FeedState:
    """The feed owner's events → one `RootTape` per root, plus the tape's loss windows.

    One consumer: whoever calls `pump` (no lock — a single reader drains its own subscription).
    `subscription` is a `tickstream_feed.Subscription` or anything with `drain()` and `dropped`.

    It reads no identity: the caller passes `declared` to every read and calls `note_roll` when a
    root's declared contract changes. A queue drop can take a lifecycle event too: a lost
    `connecting` makes every later frame `frame_outside_connection` (applied nowhere), a lost
    `disconnected` / `ended` leaves the book to go `stale` within its window — both fail closed, and
    the drop itself is a loss window. Silence is detected when the next frame arrives; a connection
    that never sends one reads `no_data`, never `live`."""

    def __init__(self, roots: list[str], subscription: Any) -> None:
        self.sub = subscription
        self.tapes = {r: RootTape(r) for r in roots}
        self.generation = 0
        self.connected = False
        self.frames_this_connection = 0
        self.last_frame_ns: int | None = None
        self.end_reason: str | None = None
        self.counts: Counter[str] = Counter()
        self.losses: dict[str, deque[dict[str, Any]]] = {
            r: deque(maxlen=MAX_LOSS_WINDOWS) for r in roots}
        self.loss_counts: dict[str, Counter[str]] = {r: Counter() for r in roots}
        self._dropped_seen = 0

    # --- events --------------------------------------------------------------------------- #
    def pump(self, limit: int | None = None) -> int:
        """Apply what the subscription holds; returns how many events were applied."""
        before = {r: t.trade_max_ts_s for r, t in self.tapes.items()}
        events = self.sub.drain(limit)
        for event in events:
            self.apply(event)
        dropped = self.sub.dropped
        if dropped > self._dropped_seen:
            # The queue refused frames this consumer never saw: wherever they fell, the tape has a
            # hole from here back to the last pump — so it is bounded from the tape BEFORE this drain.
            for root in self.tapes:
                self._loss(root, "consumer_dropped", self.last_frame_ns,
                           f"{dropped - self._dropped_seen} frame(s) dropped by this consumer's queue",
                           from_ts_s=before[root])
            self._dropped_seen = dropped
        return len(events)

    def apply(self, event: dict[str, Any]) -> None:
        kind = event.get("event")
        gen = event.get("generation")
        recv_ns = event.get("recv_ns")
        if kind == "connecting":
            self.generation = gen
            self.connected = True
            self.frames_this_connection = 0
            self.last_frame_ns = None
            self._drop_books()                  # nothing from an earlier generation is valid
        elif kind in ("disconnected", "ended"):
            if self.connected:
                self._loss_all("disconnect", recv_ns, event.get("reason"))
            self.connected = False
            self._drop_books()
            if kind == "ended":
                self.end_reason = event.get("reason")
        elif kind == "frame":
            if gen != self.generation or not self.connected:
                self.counts["frame_outside_connection"] += 1
                return
            self._frame(event["parsed"], recv_ns)
        else:
            self.counts["unknown_event"] += 1

    def _frame(self, res: dict[str, Any], recv_ns: int) -> None:
        self.frames_this_connection += 1
        if self.last_frame_ns is not None and recv_ns - self.last_frame_ns >= SILENCE_LOSSY_S * _NS:
            self._loss_all("silence", self.last_frame_ns,
                           f"no frame for at least {SILENCE_LOSSY_S} s on an open connection")
        self.last_frame_ns = recv_ns
        kind = res.get("kind")
        self.counts[f"frame_{kind}"] += 1
        if kind in ("book", "trade"):
            tape = self.tapes.get(res.get("symbol"))
            if tape is None:
                self.counts["foreign_root"] += 1
            elif kind == "book":
                if not tape.apply_book(res, recv_ns, self.generation):
                    self.counts["book_ts_not_advanced"] += 1
            else:
                if not tape.apply_trade(res, recv_ns):
                    self.counts["trade_ts_not_advanced"] += 1
                self._close_windows(res["symbol"], res["ts_s"])
        elif kind == "warning":
            self._loss_all("vendor_warning", recv_ns, "continuity unproven (e.g. ticks_lagged)")
        elif kind == "control" and res.get("upstream_state_changed"):
            self._loss_all("upstream_feed_changed", recv_ns, None)
        elif kind == "error":
            self.counts[f"error_{res.get('code') or 'unreadable_code'}"] += 1

    def _drop_books(self) -> None:
        for tape in self.tapes.values():
            tape.drop_book()

    def note_roll(self, root: str, at_ns: int | None, detail: str | None = None) -> None:
        """The declared contract of `root` changed (the caller's identity read, e.g. `/symbols`):
        a book never spans two contracts, and the tape across the change is lossy."""
        self.tapes[root].drop_book()
        self._loss(root, "roll", at_ns, detail, from_ts_s=self.tapes[root].trade_max_ts_s)

    def _loss(self, root: str, kind: str, at_ns: int | None, detail: str | None, *,
              from_ts_s: int | None) -> None:
        """`from_ts_s`: the root's newest trade second before the hole (None: no trade yet, so
        the window has no start and is not reconcilable)."""
        self.loss_counts[root][kind] += 1
        self.losses[root].append({"kind": kind, "generation": self.generation, "at_ns": at_ns,
                                  "detail": detail, "from_ts_s": from_ts_s, "to_ts_s": None,
                                  "reconcilable": kind in RECONCILABLE_LOSSES
                                  and from_ts_s is not None,
                                  "reconciliation": None})

    def _close_windows(self, root: str, ts_s: int) -> None:
        """The first print at or after a window's start closes it: the hole lies between."""
        for window in self.losses[root]:
            if window["to_ts_s"] is None and (window["from_ts_s"] is None
                                              or ts_s >= window["from_ts_s"]):
                window["to_ts_s"] = ts_s

    def reconcilable_windows(self, root: str, now_ns: int | None = None) -> list[dict[str, Any]]:
        """Closed, reconcilable windows of `root` not yet settled: never tried, or last tried
        `incomplete` (e.g. the vendor had no print past the window end yet) — offered again, but
        not before its retry time when the caller passes `now_ns`, and never once `exhausted`."""
        def due(r: dict[str, Any] | None) -> bool:
            if r is None:
                return True
            if r["status"] != "incomplete" or r.get("exhausted"):
                return False
            at = r.get("next_attempt_ns")
            return now_ns is None or at is None or now_ns >= at
        return [w for w in self.losses[root] if w["reconcilable"] and w["to_ts_s"] is not None
                and due(w["reconciliation"])]

    def record_reconciliation(self, window: dict[str, Any], result: dict[str, Any],
                              now_ns: int | None = None) -> None:
        """Keep the latest outcome on the window (the rows go to the caller). It closes no tape:
        `continuity` stays `lossy` — what a reconciled window may change is a later decision.
        An `incomplete` outcome is retried after RECONCILE_RETRY_BASE_S × 2^(attempts − 1) s (from
        `now_ns`, when given — a call without a clock schedules nothing, so the window is due at
        once) and is `exhausted` after RECONCILE_MAX_ATTEMPTS: bounded, visible."""
        attempts = (window["reconciliation"] or {}).get("attempts", 0) + 1
        incomplete = result["status"] == "incomplete"
        window["reconciliation"] = {
            "status": result["status"], "reason": result["reason"], "rows": len(result["rows"]),
            "attempts": attempts,
            "exhausted": incomplete and attempts >= RECONCILE_MAX_ATTEMPTS,
            "next_attempt_ns": (now_ns + RECONCILE_RETRY_BASE_S * 2 ** (attempts - 1) * _NS
                                if incomplete and now_ns is not None else None)}

    def _loss_all(self, kind: str, at_ns: int | None, detail: str | None) -> None:
        for root, tape in self.tapes.items():
            self._loss(root, kind, at_ns, detail, from_ts_s=tape.trade_max_ts_s)

    # --- read ----------------------------------------------------------------------------- #
    def continuity(self, root: str) -> str:
        """`lossy` once any loss window opened, else `unproven` — never `continuous`. A recorded
        reconciliation does not change this: a lossy tape stays lossy."""
        return "lossy" if self.loss_counts[root] else "unproven"

    def book_state(self, root: str, now_ns: int, *, declared: bool) -> tuple[str, str]:
        """`declared`: the caller's identity answer for `root` (fail closed: False is never live)."""
        return self.tapes[root].book_state(
            now_ns, connected=self.connected, generation=self.generation,
            frames_this_connection=self.frames_this_connection, declared=declared)

    def summary(self, root: str, now_ns: int, *, declared: bool) -> dict[str, Any]:
        tape = self.tapes[root]
        bstate, breason = self.book_state(root, now_ns, declared=declared)
        tstate, treason = tape.trade_state(now_ns, connected=self.connected)
        b, t = tape.current_book(self.generation), tape.last_trade

        def touch(side: list) -> dict[str, str | None] | None:
            return None if not side else {"price": _dec(side[0][0]), "size": _dec(side[0][1])}
        return {
            "root": root, "generation": self.generation, "connected": self.connected,
            "book": {"state": bstate, "reason": breason, "live": bstate == "live",
                     "source_ts_s": None if b is None else b["ts_s"],
                     "touch": None if b is None else {
                         "source": "book snapshot (bids[0] / asks[0])",
                         "bid": touch(b["bids"]), "ask": touch(b["asks"])}},
            "trades": {"state": tstate, "reason": treason, "continuity": self.continuity(root),
                       "last": None if t is None else {
                           "price": _dec(t["price"]), "size": _dec(t["size"]), "side": t["side"],
                           "source_ts_s": t["ts_s"]},
                       "counts": dict(sorted(tape.trades.items())),
                       "volume": {k: _dec(v) for k, v in tape.volume.items()}},
            "loss_signals": {"counts": dict(sorted(self.loss_counts[root].items())),
                             "recent": list(self.losses[root])},
        }
