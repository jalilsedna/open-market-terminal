"""Feed health — counts, time valid, gaps, and ages that are KNOWN versus unknown.

Two ages, never confused:

- **receipt age** = now − the local receipt time of the last message. Always known: both ends are
  this process's own clock. It is what "stale" is judged on.
- **event age** = local receipt − the venue's exchange timestamp. Known ONLY when the message
  carries an exchange timestamp AND the caller has declared the two clocks comparable (NTP-synced
  host, a venue that stamps in UTC). Otherwise it is reported as unknown with the reason — IBKR
  depth rows carry no exchange timestamp at all. A negative age is a clock disagreement, counted
  and excluded, never shown as a speed.

A third measure, also on this process's clock alone:

- **receipt interval** = the time between two consecutive messages' local receipt, within one
  connection (`break_sequence` at every connect and disconnect, so an outage never reads as a slow
  update). It is the update cadence a consumer actually sees; it says nothing about delay.

Percentiles are nearest-rank over a bounded window of recent samples. Offline numbers from a
fixture are not production latency.
"""

from __future__ import annotations

import math
from collections import Counter, deque
from collections.abc import Mapping
from typing import Any

from marketdata.states import BookState


def nearest_rank(sorted_values: list[int], pct: float) -> int:
    """The nearest-rank percentile of an ascending list (1 <= pct <= 100)."""
    if not sorted_values:
        raise ValueError("no samples")
    rank = max(1, math.ceil(pct / 100 * len(sorted_values)))
    return sorted_values[rank - 1]


def as_ms(stats: Mapping[str, Any]) -> dict[str, Any]:
    """A percentile block with every `*_ns` value as `*_ms` (0.1 ms), for an API or a panel."""
    return {(k[:-3] + "_ms" if k.endswith("_ns") else k): (round(v / 1e6, 1) if k.endswith("_ns") else v)
            for k, v in stats.items()}


class HealthMetrics:
    def __init__(self, *, clock_comparable: bool = False, window: int = 10_000) -> None:
        if window < 1:
            raise ValueError("window must be positive")
        self.clock_comparable = clock_comparable
        self.counts: Counter[str] = Counter()
        self.last_recv_ns: int | None = None
        self._ages: deque[int] = deque(maxlen=window)
        self._prev_recv_ns: int | None = None
        self._intervals: deque[int] = deque(maxlen=window)
        self._state: BookState | None = None
        self._since_ns: int | None = None
        self.state_ns: Counter[str] = Counter()
        self.transitions: Counter[str] = Counter()

    def observe(self, kind: str, *, local_recv_ts_ns: int | None,
                exchange_ts_ns: int | None = None) -> None:
        """One message received."""
        self.counts[kind] += 1
        if local_recv_ts_ns is not None:
            if self._prev_recv_ns is not None and local_recv_ts_ns >= self._prev_recv_ns:
                self._intervals.append(local_recv_ts_ns - self._prev_recv_ns)
            self._prev_recv_ns = local_recv_ts_ns
            self.last_recv_ns = local_recv_ts_ns
        if not self.clock_comparable or exchange_ts_ns is None or local_recv_ts_ns is None:
            self.counts["age_unknown"] += 1
            return
        age = local_recv_ts_ns - exchange_ts_ns
        if age < 0:
            self.counts["negative_event_age"] += 1
            return
        self._ages.append(age)

    def break_sequence(self) -> None:
        """A connection began or ended: the next message starts a new interval chain."""
        self._prev_recv_ns = None

    def on_state(self, state: BookState, now_ns: int) -> None:
        """Record the book state as of `now_ns`; time accrues to the PREVIOUS state."""
        if self._state is not None and self._since_ns is not None:
            self.state_ns[str(self._state)] += max(0, now_ns - self._since_ns)
        if state != self._state:
            self.transitions[f"{self._state}->{state}"] += 1
        self._state, self._since_ns = state, now_ns

    def receipt_age_ns(self, now_ns: int) -> int | None:
        return None if self.last_recv_ns is None else now_ns - self.last_recv_ns

    def event_age(self) -> dict[str, Any]:
        if not self.clock_comparable:
            return {"status": "unknown",
                    "reason": "exchange and local clocks are not declared comparable"}
        if not self._ages:
            return {"status": "unknown", "reason": "no message carried an exchange timestamp"}
        s = sorted(self._ages)
        return {"status": "known", "n": len(s), "p50_ns": nearest_rank(s, 50),
                "p95_ns": nearest_rank(s, 95), "p99_ns": nearest_rank(s, 99)}

    def receipt_interval(self) -> dict[str, Any]:
        if not self._intervals:
            return {"status": "unknown", "reason": "fewer than two messages on one connection"}
        s = sorted(self._intervals)
        return {"status": "known", "n": len(s), "p50_ns": nearest_rank(s, 50),
                "p95_ns": nearest_rank(s, 95), "p99_ns": nearest_rank(s, 99), "max_ns": s[-1]}

    def snapshot(self, now_ns: int, *, sequencer_stats: Mapping[str, int] | None = None
                 ) -> dict[str, Any]:
        """A JSON-ready summary for an API or a log line."""
        state_ns = Counter(self.state_ns)
        if self._state is not None and self._since_ns is not None:
            state_ns[str(self._state)] += max(0, now_ns - self._since_ns)
        total = sum(state_ns.values())
        return {
            "state": None if self._state is None else str(self._state),
            "counts": dict(sorted(self.counts.items())),
            "state_ns": dict(sorted(state_ns.items())),
            "valid_fraction": (state_ns[str(BookState.VALID)] / total) if total else None,
            "receipt_age_ns": self.receipt_age_ns(now_ns),
            "event_age": self.event_age(),
            "sequencer": dict(sorted((sequencer_stats or {}).items())),
        }
