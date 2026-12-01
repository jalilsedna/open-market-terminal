"""Scheduled cache warmer.

Public version. A daemon thread calls the top-level function of each public data view, so
the in-process cache is warm when a page asks for it. The app lifespan starts the thread.

Each warmer imports its service only when it runs. A service that is missing from the
export, or a provider that fails, is logged, and the cycle continues.
"""

from __future__ import annotations

import importlib
import logging
import threading
import time
from collections.abc import Callable

logger = logging.getLogger("precache")
if not logger.handlers:
    _handler = logging.StreamHandler()
    _handler.setFormatter(logging.Formatter("%(levelname)s:     %(message)s"))
    logger.addHandler(_handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False


def _owner() -> str:
    """Return the operator tenant. The cache is per owner, so no tenant sees another's data."""
    from app import db

    return db.primary_owner()


def _call(module: str, func: str, **kwargs: object) -> Callable[[], object]:
    """Return a warmer that imports `services.<module>` and calls `func` on each run."""
    def warm() -> object:
        mod = importlib.import_module(f"services.{module}")
        return getattr(mod, func)(**kwargs)

    return warm


def _owned(module: str, func: str, **kwargs: object) -> Callable[[], object]:
    """Return a warmer like `_call` that also passes the operator tenant as `owner`."""
    def warm() -> object:
        return _call(module, func, owner=_owner(), **kwargs)()

    return warm


#: (label, warmer). The order is the order of each cycle.
WARMERS: list[tuple[str, Callable[[], object]]] = [
    ("macro", _call("macro", "build_dashboard")),
    ("cot", _owned("cot", "dashboard")),
    ("news", _call("news", "feed", limit=40, owner=None)),
    ("calendar_store", _call("macro", "store_calendar_week")),
    ("crude_stocks_store", _call("macro", "store_crude_stocks")),
]


def _warm_one(item: tuple[str, Callable[[], object]]) -> bool:
    """Run one warmer. Log its time. Return False when it failed."""
    label, fn = item
    started = time.monotonic()
    try:
        fn()
        return True
    except Exception as exc:  # noqa: BLE001 - one view never stops the cycle
        logger.warning("precache: %s failed: %s", label, exc)
        return False
    finally:
        logger.info("precache: %s %.1fs", label, time.monotonic() - started)


def warm_all() -> None:
    """Run one cycle over every warmer, one at a time, so the provider calls stay bounded."""
    started = time.monotonic()
    ok = sum(1 for item in WARMERS if _warm_one(item))
    logger.info("precache: warmed %d/%d views in %.1fs", ok, len(WARMERS),
                time.monotonic() - started)


def start(interval_min: int) -> Callable[[], None]:
    """Start the warming loop and return a stop callback. `interval_min <= 0` disables it."""
    if interval_min <= 0:
        logger.info("precache: disabled (interval_min=%d)", interval_min)
        return lambda: None

    stop_event = threading.Event()
    interval_s = interval_min * 60

    def _loop() -> None:
        warm_all()
        while not stop_event.wait(interval_s):
            warm_all()

    threading.Thread(target=_loop, name="precache", daemon=True).start()
    logger.info("precache: started, every %d min", interval_min)
    return stop_event.set
