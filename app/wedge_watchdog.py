"""Capture the stacks of a wedged process automatically — and, opt-in, exit so Docker restarts it.

The 2026-09-26 wedge left no evidence; the 2026-10-26 one was captured only because the operator sent
SIGUSR1 by hand before restarting (`app/stack_dump.py`). A wedge in which one thread holds the GIL
forever (docs/defects.md §7 top item) stops every Python thread — so no Python-level watchdog could
notice it. `faulthandler.dump_traceback_later` can: it runs its own C thread that needs no GIL.

A daemon heartbeat thread re-arms that C timer every `interval` seconds. While Python runs, the timer
never fires. When no Python thread can run for `timeout` seconds, the heartbeat cannot re-arm it, and
the C thread writes every thread's stack to the container log (`docker compose logs app`) — the same
evidence SIGUSR1 gives, without anyone at the box.

`wedge_watchdog_exit` (default OFF) additionally ends the process at that moment; with the app's
`restart: unless-stopped` policy Docker then starts a fresh one. That changes live behaviour (an
in-flight request is cut, a wedged process restarts on its own), so it is an operator decision, never
this module's default. A false positive is unlikely but possible: one long C call (a large numpy,
statsforecast or arch fit) that holds the GIL for longer than `timeout`. Dump-only, it costs log volume
and nothing else; that is why exit stays an operator decision.
"""

from __future__ import annotations

import faulthandler
import logging
import sys
import threading

_lock = threading.Lock()
_state: dict = {"thread": None, "stop": None, "timeout": None, "exit": False}


def start(timeout_s: float, *, exit_on_wedge: bool = False) -> bool:
    """Arm the watchdog (idempotent). False — and nothing armed — when disabled or when there is no
    stderr to write to (a dump must land on fd 2, Docker's log)."""
    if not timeout_s or timeout_s <= 0 or sys.__stderr__ is None:
        return False
    with _lock:
        if _state["thread"] is not None:
            return True
        stop = threading.Event()
        interval = max(1.0, float(timeout_s) / 4)

        def _heartbeat() -> None:
            while not stop.is_set():
                # Replaces the previous timer: while this keeps running, it never fires.
                faulthandler.dump_traceback_later(float(timeout_s), repeat=False,
                                                  file=sys.__stderr__, exit=bool(exit_on_wedge))
                stop.wait(interval)
            faulthandler.cancel_dump_traceback_later()

        thread = threading.Thread(target=_heartbeat, name="wedge-watchdog", daemon=True)
        _state.update(thread=thread, stop=stop, timeout=float(timeout_s), exit=bool(exit_on_wedge))
        thread.start()
    logging.getLogger("uvicorn.error").info(
        "wedge watchdog: armed — stacks dumped after %.0fs with no Python thread running; exit on wedge: %s",
        float(timeout_s), "on" if exit_on_wedge else "off")
    return True


def stop() -> None:
    """Disarm (shutdown and tests)."""
    with _lock:
        stop_event, thread = _state["stop"], _state["thread"]
        _state.update(thread=None, stop=None, timeout=None, exit=False)
    if stop_event is not None:
        stop_event.set()
    if thread is not None:
        thread.join(timeout=5)
    faulthandler.cancel_dump_traceback_later()


def status() -> dict:
    with _lock:
        return {"armed": _state["thread"] is not None, "timeout_s": _state["timeout"],
                "exit_on_wedge": _state["exit"]}

