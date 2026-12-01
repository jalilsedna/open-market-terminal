"""TickStream shared-feed recording, deterministic replay and bounded recovery (brief 69 T5).

The shared-feed runtime (`dataservices/tickstream_runtime.py`) builds the one `FeedRecorder` while the
feed runs (owner decision 2026-11-23, MAR-230). It is the only app module that imports this one
(`tests/test_tickstream_recording.py`). Nothing in the app calls `replay_feed` yet.

It reuses what the owner's NQ collector already records with, unchanged: `marketdata/recorder.py`
(append-only checksummed chunks, single-writer lock, crash recovery that keeps torn bytes, the
hostcare disk guard and a byte budget) and `marketdata/replay.py` (every chunk verified against its
manifest before a byte is used). Its feed key is not the collector's, so the two never share a lock.

🔑 The rules:
  * **What is recorded is what the feed owner fanned out.** A `FeedRecorder` drains its own
    `tickstream_feed.Subscription`: each frame as received (raw, receipt time); `connecting` →
    a `start` mark (first) or `reconnect` mark; `disconnected` → a `disconnect` mark with the
    transport's fixed reason. The connection generation is the count of those marks, so a replay
    reaches the same generations without storing them.
  * **A hole in the recording is written into it.** Frames this subscriber's bounded queue dropped
    (backpressure) and anything the recorder refused while the disk guard or the budget held a halt
    are a `gap` mark at the pump that sees them, stamped with the newest receipt time seen (the
    recorder files a record by its receipt date; an unstamped mark would sort out of place). The
    replay opens it as a `consumer_dropped` loss carrying the recorded cause and count. It is the
    RECORDING's state: the recorder's own subscription drops, not those of any live consumer; a
    full queue drops its newest frames, so the hole is bounded from the tape after the events
    drained with it. The replay applies a gap exactly as `FeedState`
    applies a live queue drop (`consumer_dropped`, bounded from the tape before it) — so the replay
    opens the loss windows the live state would have, and never presents a hole as continuous tape.
  * **Disk pressure stops recording visibly** (the recorder's halt); a guard halt resumes only
    when the guard clears, with a `gap` mark. A write that raised stops the recorder for good
    (`failure`), never silently. Nothing here deletes anything.
  * **Replay is deterministic and verified.** It rebuilds a `FeedState` through the same `apply`
    and `pump` steps the live consumer runs, re-parsing each raw frame with the same parser at the
    same receipt time, and folds every applied record into a digest the recorder computed live —
    equal digests mean the replay saw what was recorded. A chunk that fails verification refuses
    the whole replay with a fixed reason; nothing is skipped or chosen silently.
  * **A recording that does not end cleanly** — `ended_by` `truncated` (a crash: the last record
    is not the recorder's `stop`) or `halted` (its last `stop` is a halt that never resumed) — is
    never complete (`truncated` True for both; read `ended_by` for which): a connection it leaves
    open is closed with a loss window. So is a run that
    starts while the previous run's connection is still open (`run_id=None` walks every run).
  * **Digest caveat:** a write that raises after its line reached the file (an fsync) is counted
    unrecorded but replays — the digests then differ, loudly, never silently equal.
  * **A truncated recording** is replayed up to
    its last complete line (`recover` keeps a torn line apart as evidence) and reported
    `truncated`; a connection still open at the end is closed with a loss window.
  * **Bounded:** a replay reads at most `max_records` records, then refuses — never a partial
    replay presented as whole.

Layering: `dataservices/` — the standard library, `marketdata/` and `providers/` only.
"""
from __future__ import annotations

import hashlib
import json
import threading
from collections import Counter, deque
from pathlib import Path
from typing import Any

from dataservices.tickstream_feed import PRIMARY_BOOK_ROOTS
from dataservices.tickstream_state import FeedState
from marketdata.lineage import Lineage, Mark
from marketdata.recorder import Recorder, decode_payload
from marketdata.replay import ChunkCorrupt, iter_records
from marketdata.states import DataState
from providers.tickstream import frames as tsf

PROVIDER = "tickstream"
#: Records one replay reads before it refuses (a 6.5 h NQ run recorded ~10^5 frames).
REPLAY_MAX_RECORDS = 5_000_000
RECORDING_UNUSABLE = ("recording unusable: a chunk failed verification against its manifest "
                      "(detail in the server log)")
_NS = 1_000_000_000
#: The longest a status read waits for a pump to finish.
STATUS_WAIT_S = 1.0


def keeps(event: dict[str, Any]) -> bool:
    """False for a `book` or `bbo` frame of a root outside `PRIMARY_BOOK_ROOTS`. The recording keeps
    no such frame (MAR-292): eight books would use up the recording budget and stop the trade record
    too. The feed applies it before the recording queue, so those frames cost no memory there."""
    if event.get("event") != "frame":
        return True
    parsed = event.get("parsed") or {}
    kind = parsed.get("kind")
    if kind == "book":
        return parsed.get("symbol") in PRIMARY_BOOK_ROOTS
    if kind not in ("unsupported", "rejected"):
        return True
    try:
        obj = json.loads(event.get("raw"))
    except (ValueError, TypeError, RecursionError):
        return True
    if not isinstance(obj, dict) or obj.get("type") not in ("book", "bbo"):
        return True
    return obj.get("symbol") in PRIMARY_BOOK_ROOTS


def feed_key(roots: list[str]) -> str:
    """The recorder's instrument key for a shared feed of `roots` (never the NQ collector's)."""
    return "tickstream:CME:feed:" + "+".join(sorted(set(roots)))


def lineage(roots: list[str], run_id: str, *, code_version: str | None = None,
            levels: list[str] | None = None) -> Lineage:
    """The run's lineage. `levels` are the ETF and index symbols on the same connection (MAR-230):
    their frames are in the recording too, but they are not in the feed key."""
    sub: dict[str, Any] = {"roots": sorted(set(roots)), "channels": ["ticks", "book"],
                           "book_roots": sorted(set(roots) & PRIMARY_BOOK_ROOTS)}
    if levels:
        sub["levels"] = sorted(set(levels))
    return Lineage(source=PROVIDER, instrument_key=feed_key(roots), data_state=DataState.LIVE,
                   run_id=run_id, code_version=code_version, subscription=sub)


def _as_bytes(raw: str | bytes) -> bytes:
    return raw if isinstance(raw, bytes) else raw.encode("utf-8")


class _Digest:
    """What a recording reproduces: kind, mark, receipt time and the payload's hash, in order."""

    def __init__(self) -> None:
        self._h = hashlib.sha256()

    def fold(self, kind: str, mark: str | None, recv_ns: int | None, raw: str | bytes | None) -> None:
        body = "" if raw is None else hashlib.sha256(_as_bytes(raw)).hexdigest()
        self._h.update(f"{kind}|{mark or ''}|{recv_ns}|{body}\n".encode())

    @property
    def hex(self) -> str:
        return self._h.hexdigest()


class FeedRecorder:
    """One feed owner subscription → one open `Recorder`. Not a thread: whoever runs it calls
    `pump()` (one reader, like `FeedState`) and `close()` when the feed ends. A lock serializes
    `pump`, `close` and `status`, so the status route can read it while the recording thread writes."""

    def __init__(self, recorder: Recorder, subscription: Any) -> None:
        self.recorder = recorder
        self.sub = subscription
        self.digest = _Digest()
        self.started = False
        self.counts: Counter[str] = Counter()
        self.failure: str | None = None
        self._dropped_seen = 0
        self._unrecorded_since_gap = 0
        #: The newest receipt time seen; a gap mark carries it, so it files and replays in order.
        self._last_recv_ns: int | None = None
        self._lock = threading.Lock()

    def pump(self) -> int:
        """Record everything the subscription holds (all of it: a gap is placed after the events
        drained with it, which is where a full queue's drops fall). Returns the events drained."""
        with self._lock:
            return self._pump()

    def _pump(self) -> int:
        if self.recorder.halted is not None and self.failure is None and self.recorder.try_resume():
            self._gap("recorder_halt", "recording resumed after a disk-guard or budget halt",
                      self._unrecorded_since_gap)
        events = self.sub.drain()
        for i, event in enumerate(events):
            try:
                self._event(event)
            except Exception:
                # The drained events after this one are lost: counted, so the status shows it.
                self.counts["unrecorded_error"] += len(events) - i
                raise
        dropped = self.sub.dropped
        if dropped > self._dropped_seen:
            self._gap("backpressure", "subscriber queue overflow", dropped - self._dropped_seen)
            self._dropped_seen = dropped
        return len(events)

    def _event(self, event: dict[str, Any]) -> None:
        kind, recv_ns = event.get("event"), event.get("recv_ns")
        if isinstance(recv_ns, int) and not isinstance(recv_ns, bool):
            self._last_recv_ns = max(recv_ns, self._last_recv_ns or recv_ns)
        if kind == "connecting":
            mark = Mark.RECONNECT if self.started else Mark.START
            self.started = True
            self._write(lambda: self.recorder.write_mark(mark, recv_ns=recv_ns), "mark", str(mark),
                        recv_ns, None)
        elif kind == "disconnected":
            self._write(lambda: self.recorder.write_mark(Mark.DISCONNECT, recv_ns=recv_ns,
                                                         reason=event.get("reason")),
                        "mark", str(Mark.DISCONNECT), recv_ns, None)
        elif kind == "frame":
            raw = event.get("raw")
            self._write(lambda: self.recorder.write_raw(raw, recv_ns), "raw", None, recv_ns, raw)
        elif kind == "ended":
            self.counts["ended"] += 1
        else:
            self.counts["unknown_event"] += 1

    def _write(self, write, kind: str, mark: str | None, recv_ns: int | None, raw: Any) -> None:
        if self.failure is not None:
            self.counts["unrecorded_failed"] += 1
            return
        try:
            ok = write()
        except OSError as exc:
            self.failure = f"recording failed ({type(exc).__name__})"
            self.counts["unrecorded_failed"] += 1
            try:
                self.recorder.halt(self.failure)    # its stop line may fail on the same disk
            except OSError:
                self.counts["halt_failed"] += 1
            return
        if not ok:
            self.counts["unrecorded_halted"] += 1
            self._unrecorded_since_gap += 1
            return
        self.counts[f"recorded_{kind}"] += 1
        self.digest.fold(kind, mark, recv_ns, raw)

    def _gap(self, cause: str, reason: str, n: int) -> None:
        at = self._last_recv_ns
        if at is None:                      # nothing seen yet: no hole to place — counted, kept
            self.counts["gap_unplaced"] += 1
            return
        self._unrecorded_since_gap = 0
        self._write(lambda: self.recorder.write_mark(Mark.GAP, recv_ns=at, cause=cause, reason=reason,
                                                             records=n),
                    "mark", str(Mark.GAP), at, None)
        self.counts["gaps"] += 1

    def close(self, reason: str = "feed ended") -> None:
        """Close the recorder (the lock is always released); a failing disk is recorded, not raised."""
        with self._lock:
            self._close(reason)

    def _close(self, reason: str) -> None:
        try:
            self.recorder.close(reason)
        except OSError as exc:
            self.failure = self.failure or f"recording failed ({type(exc).__name__})"
            self.counts["close_failed"] += 1

    def status(self, timeout_s: float = STATUS_WAIT_S) -> dict[str, Any] | None:
        """Counts and fixed reasons only — never a frame's content or a path. None when a pump held
        the lock for `timeout_s` (a slow disk): a status read never waits on the disk for long."""
        if not self._lock.acquire(timeout=timeout_s):
            return None
        try:
            return {"started": self.started, "halted": self.recorder.halted, "failure": self.failure,
                    "counts": dict(sorted(self.counts.items())), "digest": self.digest.hex}
        finally:
            self._lock.release()


class _ReplaySubscription:
    """Hands `FeedState.pump` one event at a time; a recorded gap raises `dropped`."""

    def __init__(self) -> None:
        self.q: deque[dict[str, Any]] = deque()
        self.dropped = 0

    def drain(self, limit: int | None = None) -> list[dict[str, Any]]:
        out = list(self.q)
        self.q.clear()
        return out


def replay_feed(feed_dir: Path, roots: list[str], *, run_id: str | None = None,
                max_records: int = REPLAY_MAX_RECORDS) -> dict[str, Any]:
    """Rebuild a recorded shared feed through `FeedState`. Read-only; `{ok: False, reason}` when
    the recording cannot be replayed whole."""
    sub = _ReplaySubscription()
    state = FeedState(list(roots), sub)
    digest = _Digest()
    counts: Counter[str] = Counter()
    generation = 0
    last: tuple[str | None, str | None] = (None, None)    # (kind, mark) of the last record
    last_ns: int | None = None
    stop_reason = ""

    def feed(event: dict[str, Any]) -> None:
        sub.q.append(event)
        state.pump()

    def close_open(at: int | None, reason: str) -> None:
        """A connection the recording leaves open (a crash, a halt, an unrecorded disconnect) is a
        loss — never continuous into whatever the recording holds next."""
        if state.connected:
            feed({"event": "disconnected", "generation": generation, "recv_ns": at, "reason": reason})

    try:
        for rec in iter_records(Path(feed_dir), run_id=run_id):
            counts["records"] += 1
            if counts["records"] > max_records:
                return {"ok": False, "reason": f"replay cap ({max_records} records) reached — "
                                               "not replayed whole"}
            kind = rec.get("kind")
            if kind == "lineage":
                continue
            recv_ns = rec.get("recv_ns")
            prev_ns = last_ns                   # the activity before this record
            last_ns = recv_ns if isinstance(recv_ns, int) else last_ns
            if kind == "mark":
                mark = rec.get("mark")
                last = ("mark", mark)
                if mark in (str(Mark.START), str(Mark.RECONNECT)):
                    if state.connected:
                        counts["unrecorded_disconnects"] += 1
                        close_open(prev_ns, "previous run ended without a clean stop"
                                   if mark == str(Mark.START) else "a disconnect was not recorded")
                    generation += 1
                    feed({"event": "connecting", "generation": generation, "recv_ns": recv_ns})
                elif mark == str(Mark.DISCONNECT):
                    feed({"event": "disconnected", "generation": generation, "recv_ns": recv_ns,
                          "reason": (rec.get("detail") or {}).get("reason")})
                elif mark == str(Mark.GAP):
                    detail = rec.get("detail") or {}
                    n = detail.get("records")
                    n = n if isinstance(n, int) and not isinstance(n, bool) and n > 0 else 1
                    sub.dropped += n
                    state.pump()
                    why = detail.get("reason") or "recording gap"
                    for root in state.losses:   # the cause and count as recorded, not "queue"
                        if state.losses[root]:
                            state.losses[root][-1]["detail"] = f"recording gap: {why} ({n} record(s))"
                    counts[f"gap_{detail.get('cause') or 'unknown'}"] += 1
                elif mark == str(Mark.STOP):
                    counts["stops"] += 1
                    stop_reason = str((rec.get("detail") or {}).get("reason") or "")
                    continue                    # written by the recorder itself, not the feed
                else:
                    counts[f"mark_{mark}"] += 1
                digest.fold("mark", mark, recv_ns, None)
            elif kind == "raw":
                last = ("raw", None)
                raw = decode_payload(rec["payload"])
                parsed = tsf.parse_ws_frame(raw, now_s=recv_ns / _NS)
                feed({"event": "frame", "generation": generation, "recv_ns": recv_ns, "raw": raw,
                      "parsed": parsed})
                counts["raw"] += 1
                digest.fold("raw", None, recv_ns, raw)
            else:
                counts["unknown_record"] += 1
    except ChunkCorrupt:
        return {"ok": False, "reason": RECORDING_UNUSABLE}
    except (ValueError, KeyError, TypeError):
        return {"ok": False, "reason": "recording unreadable: a verified record could not be decoded"}
    except FileNotFoundError:
        return {"ok": False, "reason": "no recording for this feed"}
    if counts["raw"] == 0 and generation == 0:
        return {"ok": False, "reason": "no closed chunk holds a feed record"}
    if last != ("mark", str(Mark.STOP)):
        ended_by = "truncated"
    elif stop_reason.startswith("halted"):
        ended_by = "halted"             # disk guard, budget or a failed write: the tail is missing
    else:
        ended_by = "stop"
    if ended_by != "stop":
        close_open(last_ns, "recording ended without a stop (truncated)" if ended_by == "truncated"
                   else "recording halted before the feed ended")
    return {"ok": True, "data_state": str(DataState.REPLAY), "digest": digest.hex,
            "generations": generation, "truncated": ended_by != "stop", "ended_by": ended_by,
            "counts": dict(sorted(counts.items())), "state_counts": dict(sorted(state.counts.items())),
            "roots": {r: {"continuity": state.continuity(r),
                          "loss_counts": dict(sorted(state.loss_counts[r].items())),
                          "losses": [dict(w) for w in state.losses[r]],
                          "trade_max_ts_s": state.tapes[r].trade_max_ts_s,
                          "trades": dict(state.tapes[r].trades)} for r in state.tapes}}
