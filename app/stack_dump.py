"""Dump every thread's Python stack on SIGUSR1 — the evidence a silent wedge never leaves behind.

🔴 **WHY THIS EXISTS (docs/handoff.md §7 item 0).** On 2026-09-26 the app container on the box
started, bound its port, kept its pre-cache thread logging normally, and never answered `/health`
once: every Docker probe timed out at 10 s, Caddy accepted the request and it hung, and 100 minutes
of logs held no error, warning or traceback. The only evidence that could have named the cause —
which thread held what, where the event loop or the worker threadpool was stuck — lived in the
process, and the recovery (a restart) destroyed it. The app had no way to say where it was.

With this installed, on the box:

    cd /opt/market-terminal/deploy && docker compose kill -s SIGUSR1 app

writes every thread's Python stack to the container's stderr, i.e. `docker compose logs app`,
**without stopping the process**. Take it BEFORE any restart of a wedged app; a restart first is
the same lost evidence again.

`faulthandler` writes from a C-level signal handler, so the dump works even when the GIL is held
by a stuck thread and the event loop never runs again — which is exactly when a Python-level
handler (or an HTTP debug endpoint) could not.
"""

from __future__ import annotations

import faulthandler
import signal
import sys


def install() -> bool:
    """Register the all-thread stack dump on SIGUSR1. Returns whether it is registered.

    False where there is nothing to register on: Windows has no SIGUSR1 (a dev box simply goes
    without), and a process with no real stderr (pythonw) has nowhere to write. `sys.__stderr__`
    rather than `sys.stderr` on purpose — the dump must land on the process's own fd 2, which is
    Docker's log, not on whatever a test runner or a logging shim swapped `sys.stderr` for.
    """
    signum = getattr(signal, "SIGUSR1", None)
    stream = sys.__stderr__
    if signum is None or stream is None:
        return False
    try:
        faulthandler.register(signum, file=stream, all_threads=True, chain=False)
    except (OSError, ValueError, RuntimeError):
        # A stream with no usable fd (io.UnsupportedOperation is both an OSError and a
        # ValueError). A diagnostic hook must never be the reason the app does not boot.
        return False
    return True
