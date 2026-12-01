"""Import the native-extension libraries ONCE, on the main thread, before any worker thread starts.

🔴 WHY (docs/defects.md §7 top item; the first captured stack, 2026-10-26). The second production
wedge froze the whole process: a `/pairs` request thread was inside `import statsmodels.api` →
`scipy.fftpack` → `importlib` `create_module` (a C-extension `dlopen`), while the scout thread was
inside `import statsforecast` → `threadpoolctl.ThreadpoolController()` → `dl_iterate_phdr` → a Python
callback (`realpath`). CPython 3.12 calls `dlopen()` with the GIL held (`Python/dynload_shlib.c`: no
`Py_BEGIN_ALLOW_THREADS`); threadpoolctl 3.6.0 (the pinned version) passes a ctypes `CFUNCTYPE`
callback to `libc.dl_iterate_phdr`, which runs it under glibc's loader lock and must re-take the GIL.
Two first-time imports in two threads can therefore wait on each other — the GIL on one side, the
loader lock on the other — and with the GIL held no thread, the event loop included, runs again.

That mechanism is a HYPOTHESIS strongly supported by one stack dump and the source above; it was not
reproduced. This module is a PREVENTIVE MITIGATION, not a demonstrated fix: importing these libraries
here, before precache / streams / requests exist, removes the two first-time imports seen in
the dump (and the other lazy ones below) from the threads that raced. It cannot remove every case —
these libraries load further extension submodules on first use, and scikit-learn's
`threadpool_limits` re-scans loaded libraries on each call — which is why `app/wedge_watchdog.py`
captures the evidence of any wedge that still happens.

`PRELOAD` must name every heavy native module the app imports lazily inside a function; the test
`tests/test_native_preload.py` discovers those imports and fails when one is missing here. An absent
optional dependency is recorded, never fatal: a diagnostic preload must never stop the app booting.
"""

from __future__ import annotations

import importlib
import logging
import time

_log = logging.getLogger("uvicorn.error")

#: Native-extension modules imported lazily by request and background paths (module names exactly
#: as imported). Order: the two from the 2026-10-26 dump first.
PRELOAD: tuple[str, ...] = (
    "statsforecast",
    "statsforecast.models",
    "statsmodels.api",
    "statsmodels.tsa.stattools",
    "scipy",
    "scipy.optimize",
    "scipy.stats",
    "pandas",
    "numpy",
    "arch",
    "sklearn",
    "sklearn.covariance",
    "sklearn.linear_model",
    "skfolio",
    "skfolio.moments",
    "skfolio.optimization",
    "skfolio.prior",
    "cvxpy",
)


def preload(modules: tuple[str, ...] = PRELOAD) -> dict:
    """Import each module in the CALLING thread. Never raises. Returns what happened, for the log."""
    out: dict = {"loaded": [], "missing": [], "failed": [], "seconds": 0.0}
    started = time.monotonic()
    for name in modules:
        try:
            importlib.import_module(name)
            out["loaded"].append(name)
        except ModuleNotFoundError:
            out["missing"].append(name)           # an optional dependency not installed
        except Exception as exc:  # noqa: BLE001 — a preload must never stop the app booting
            out["failed"].append(f"{name}: {type(exc).__name__}")
    out["seconds"] = round(time.monotonic() - started, 2)
    _log.info("native preload: %d loaded, %d missing, %d failed in %.2fs%s", len(out["loaded"]),
              len(out["missing"]), len(out["failed"]), out["seconds"],
              f" — failed: {', '.join(out['failed'])}" if out["failed"] else "")
    return out
