"""Wall-clock timeout guard for provider route fetches.

Written for OpenBB's route calls, which inherited whatever the underlying provider library did
and were **not** guaranteed to be bounded; OpenBB left on 2026-10-28 (brief 76 R7). The owned
routes that still run under it (the market and price-history chains, the VIX curve) keep the
same guarantee: a wedged socket read on one provider cannot block indefinitely.

Why it matters: on the bounded parallel scanner sweep, a worker blocked in a hung
fetch never returns, so `executor.shutdown(wait=True)` in the scanner cleanup never
returns either, and the single-flight `_RUN_LOCK` is held until the process
restarts (the residual LOW risk logged when #631 shipped).

`with_timeout` runs a synchronous fetch on a daemon watchdog thread and joins it with
a wall-clock deadline, raising `FetchTimeout` on expiry so the caller degrades instead
of blocking forever. Python cannot terminate the underlying thread, so a genuinely
wedged socket leaks **one** daemon thread (it dies at process exit) — but the caller
is freed the moment the deadline passes, which is exactly what lets the scanner
guard release. A fresh thread is spawned per call (never a bounded pool) so a leaked
thread can never starve a subsequent fetch.

Dependency-free (stdlib `threading` only).
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from typing import Any, TypeVar

from config import get_settings

T = TypeVar("T")


class FetchTimeout(Exception):
    """A provider route fetch exceeded its wall-clock deadline."""


def with_timeout(
    fn: Callable[..., T],
    *args: Any,
    timeout: float | None = None,
    label: str = "",
    **kwargs: Any,
) -> T:
    """Call ``fn(*args, **kwargs)`` under a wall-clock deadline.

    ``timeout`` defaults to ``settings.obb_fetch_timeout``; a value ``<= 0``
    disables the guard and runs the fetch inline (no watchdog thread). On expiry
    raises :class:`FetchTimeout`; any exception the fetch raises is re-raised
    unchanged so provider errors (and the callers that catch them to fall through
    a chain) behave exactly as before.
    """
    if timeout is None:
        timeout = get_settings().obb_fetch_timeout
    if not timeout or timeout <= 0:
        return fn(*args, **kwargs)

    box: dict[str, Any] = {}

    def _run() -> None:
        try:
            box["value"] = fn(*args, **kwargs)
        except BaseException as exc:  # noqa: BLE001 — captured and re-raised to the caller
            box["error"] = exc

    worker = threading.Thread(
        target=_run,
        name=f"obb-fetch{('-' + label) if label else ''}",
        daemon=True,
    )
    worker.start()
    worker.join(timeout)
    if worker.is_alive():
        suffix = f" ({label})" if label else ""
        raise FetchTimeout(f"provider fetch timed out after {timeout:g}s{suffix}")
    if "error" in box:
        raise box["error"]
    return box.get("value")  # type: ignore[return-value]
