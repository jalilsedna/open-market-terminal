"""UI throttling — a SEPARATE consumer that conflates book views for display.

A live book can change thousands of times a second; a panel needs a few frames. `Conflator` keeps
only the newest view and releases it at most once per interval. It holds views handed to it and
nothing else: it has no reference to the recorder, so downsampling for the screen can never thin
the raw record or the replay.
"""

from __future__ import annotations

from typing import Any


class Conflator:
    def __init__(self, interval_ns: int) -> None:
        if interval_ns <= 0:
            raise ValueError("interval_ns must be positive")
        self.interval_ns = interval_ns
        self._pending: Any = None
        self._has_pending = False
        self._last_emit_ns: int | None = None
        self.offered = 0
        self.emitted = 0

    def offer(self, view: Any, now_ns: int) -> Any | None:
        """Hand over the newest view; returns a view to show now, or None to wait."""
        self.offered += 1
        self._pending, self._has_pending = view, True
        return self.poll(now_ns)

    def poll(self, now_ns: int) -> Any | None:
        """Release the pending view if the interval has passed (call on a timer, too)."""
        if not self._has_pending:
            return None
        if self._last_emit_ns is not None and now_ns - self._last_emit_ns < self.interval_ns:
            return None
        view, self._pending, self._has_pending = self._pending, None, False
        self._last_emit_ns = now_ns
        self.emitted += 1
        return view
