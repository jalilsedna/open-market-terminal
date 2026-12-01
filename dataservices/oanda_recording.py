"""A raw recording of the OANDA pricing stream (MAR-304 step 3b).

It uses the same crash-safe format as the TickStream recording (`marketdata/recorder.py`). Each
stream line is stored as received, with its receipt time. Heartbeats and blank lines are kept.

Rules:
  * `offer()` is O(1) and never raises. The stream thread never waits on the disk.
  * A full queue drops the newest line. The next `pump()` writes one `gap` mark with the count,
    stamped with the newest receipt time seen, so the recorder files it in order.
  * Marks (`start`, `reconnect`, `disconnect`) bypass the queue limit. They are rare and they
    keep the generations right.
  * A disk-guard or budget halt shows in `status()["halted"]`. It resumes with a `gap` mark.
  * A write that raised stops the recording for good (`failure`). The stream runs on.
  * Nothing here deletes a file.
"""
from __future__ import annotations

import threading
from collections import deque
from pathlib import Path
from typing import Any

from marketdata.lineage import Lineage, Mark
from marketdata.recorder import DiskGuard, GiB, Recorder
from marketdata.states import DataState

PROVIDER = "oanda"
QUEUE_MAX = 20_000
#: Provisional, owner sets after the MAR-304 step 1 day count.
RECORDING_BUDGET_BYTES = 1 * GiB
RECORDING_RESERVE_BYTES = 64 << 20
RECORDING_ROTATE_BYTES = 32 << 20
GUARD_EVERY = 200


def feed_key(symbols: list[str]) -> str:
    """The recorder's instrument key for a pricing stream of `symbols`."""
    return "oanda:pricing:" + "+".join(sorted(symbols))


def lineage(symbols: list[str], run_id: str) -> Lineage:
    return Lineage(source=PROVIDER, instrument_key=feed_key(symbols), data_state=DataState.LIVE,
                   run_id=run_id, code_version=None,
                   subscription={"symbols": sorted(symbols), "endpoint": "pricing/stream"})


class OandaRecorder:
    """One open `Recorder` fed by a bounded queue. The stream thread calls `offer` and `mark`.
    One recording thread calls `pump` and `close`. A lock serializes `pump` and `close`.
    `status()` takes only a short counter lock, so it never waits on the disk.

    A hole is counted exactly: `pending` is the number of lines that were not recorded since the last
    gap mark that was written. The next gap carries that whole number."""

    def __init__(self, recorder: Recorder, *, queue_max: int = QUEUE_MAX) -> None:
        self.recorder = recorder
        self.queue_max = queue_max
        self._q: deque[tuple[Any, ...]] = deque()
        self._qlock = threading.Lock()
        self._lock = threading.Lock()
        self._dropped = 0               # lines refused by a full queue (guarded by _qlock)
        self._discarded = 0             # items never written: after a failure, or over the hard cap
        self._dropped_seen = 0
        self._pending_queue = 0         # lines not yet covered by a written gap
        self._pending_halt = 0
        self._recorded = 0
        self._marks = 0
        self._last_recv_ns: int | None = None
        self._failure: str | None = None

    def offer(self, line: str, recv_ns: int) -> None:
        try:
            with self._qlock:
                if len(self._q) >= self.queue_max:
                    self._dropped += 1
                    return
                self._q.append(("raw", line, recv_ns))
        except Exception:  # noqa: BLE001 — a recording fault never reaches the stream
            pass

    def mark(self, kind: Mark, recv_ns: int, **detail: Any) -> None:
        """Marks pass the queue limit, but the queue never holds more than twice that."""
        try:
            with self._qlock:
                if len(self._q) >= 2 * self.queue_max:
                    self._discarded += 1
                    return
                self._q.append(("mark", kind, recv_ns, detail))
        except Exception:  # noqa: BLE001
            pass

    def pump(self) -> int:
        """Write everything queued, then a gap mark for lines that were not recorded. Returns the
        number of queued items drained."""
        with self._lock:
            return self._pump()

    def _pump(self) -> int:
        if (self.recorder.halted is not None and self._failure is None
                and self.recorder.try_resume()):
            self._flush_gap()
        with self._qlock:
            items = list(self._q)
            self._q.clear()
            dropped = self._dropped
        for item in items:
            recv_ns = item[2]
            if isinstance(recv_ns, int) and not isinstance(recv_ns, bool):
                self._last_recv_ns = max(recv_ns, self._last_recv_ns or recv_ns)
            if item[0] == "raw":
                self._write(lambda i=item: self.recorder.write_raw(i[1], i[2]), "raw")
            else:
                self._write(lambda i=item: self.recorder.write_mark(i[1], recv_ns=i[2], **i[3]),
                            "mark")
        self._pending_queue += dropped - self._dropped_seen
        self._dropped_seen = dropped
        self._flush_gap()
        return len(items)

    def _write(self, write, kind: str) -> None:
        if self._failure is not None:
            self._discarded += 1
            return
        try:
            ok = write()
        except Exception as exc:  # noqa: BLE001 — any write fault stops recording, never the stream
            self._failure = type(exc).__name__
            self._discarded += 1
            try:
                self.recorder.halt(f"recording failed ({self._failure})")
            except Exception:  # noqa: BLE001
                pass
            return
        if not ok:
            if kind == "raw":
                self._pending_halt += 1
            else:
                self._discarded += 1
            return
        if kind == "raw":
            self._recorded += 1
        else:
            self._marks += 1

    def _flush_gap(self) -> None:
        """Write one gap mark for every line not recorded so far, when the recorder can take it."""
        total = self._pending_queue + self._pending_halt
        at = self._last_recv_ns
        if (total == 0 or at is None or self._failure is not None
                or self.recorder.halted is not None):
            return
        cause = "recorder_halt" if self._pending_halt else "queue_full"
        marks_before = self._marks
        self._write(lambda: self.recorder.write_mark(Mark.GAP, recv_ns=at, cause=cause, count=total),
                    "mark")
        if self._marks > marks_before:
            self._pending_queue = self._pending_halt = 0

    def close(self, reason: str = "stream ended") -> None:
        """Write what is queued, then close the recorder. Never raises."""
        with self._lock:
            try:
                self._pump()
            except Exception as exc:  # noqa: BLE001
                self._failure = self._failure or type(exc).__name__
            try:
                self.recorder.close(reason)
            except Exception as exc:  # noqa: BLE001
                self._failure = self._failure or type(exc).__name__

    def status(self) -> dict[str, Any]:
        with self._qlock:
            dropped = self._dropped
        return {"recorded": self._recorded, "marks": self._marks, "dropped": dropped,
                "discarded": self._discarded, "halted": self.recorder.halted,
                "failure": self._failure}


def build(symbols: list[str]) -> OandaRecorder:
    """An open recorder for the stream. It raises when it cannot open (`RecorderBusy` when another
    recorder holds the feed lock). The caller retries and shows the error type."""
    from dataservices.tickstream_runtime import recording_root
    from marketdata.lineage import new_run_id
    rec = Recorder(Path(recording_root()), lineage(symbols, new_run_id()),
                   rotate_bytes=RECORDING_ROTATE_BYTES, guard_every=GUARD_EVERY,
                   guard=DiskGuard(budget_bytes=RECORDING_BUDGET_BYTES - RECORDING_RESERVE_BYTES))
    rec.open()
    return OandaRecorder(rec)
