"""Wall-clock guard for provider route fetches (`dataservices.fetch`).

Durable fix for the scanner single-flight residual risk logged with #631: a hung
provider call must not block its caller (and thus hold the scanner guard) forever.
Pure logic, no network.
"""

from __future__ import annotations

import threading
import time

import pytest

from dataservices.fetch import FetchTimeout, with_timeout


def test_returns_value_when_fast():
    assert with_timeout(lambda: 42, timeout=5) == 42


def test_passes_through_args_and_kwargs():
    assert with_timeout(lambda a, b=0: a + b, 2, b=3, timeout=5) == 5


def test_reraises_fetch_error_unchanged():
    def boom():
        raise ValueError("provider said no")

    with pytest.raises(ValueError, match="provider said no"):
        with_timeout(boom, timeout=5)


def test_disabled_runs_inline_without_watchdog():
    # timeout <= 0 disables the guard: the call runs on the CALLER's thread.
    caller = threading.current_thread().ident
    ran_on: dict[str, int | None] = {}

    def fn():
        ran_on["ident"] = threading.current_thread().ident
        return "ok"

    assert with_timeout(fn, timeout=0) == "ok"
    assert ran_on["ident"] == caller


def test_hang_raises_promptly_without_blocking_caller():
    started = time.monotonic()

    def hang():
        time.sleep(5)  # far longer than the deadline; leaks one daemon thread

    with pytest.raises(FetchTimeout):
        with_timeout(hang, timeout=0.05, label="stuck-provider")

    # The caller must return at the deadline, not after the fetch finally unwinds —
    # this is exactly what frees the scanner worker so its guard can release.
    assert time.monotonic() - started < 2.0


def test_default_timeout_comes_from_settings(monkeypatch):
    import config

    monkeypatch.setenv("OBB_FETCH_TIMEOUT", "0.05")
    config.get_settings.cache_clear()
    try:
        with pytest.raises(FetchTimeout):
            with_timeout(lambda: time.sleep(5))
    finally:
        config.get_settings.cache_clear()

