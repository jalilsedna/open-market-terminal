"""Shared pytest fixtures.

These tests exercise only the lightweight layers, so the run stays fast and network-free.
They make no provider call.
"""

from __future__ import annotations

import os
import tempfile
import threading
import time
import warnings
from pathlib import Path

import pytest

# Protect developer data even during test collection, before fixtures begin.
_SESSION_STATE = tempfile.TemporaryDirectory(prefix="market-terminal-tests-")
os.environ["PYTEST_DEBUG_TEMPROOT"] = _SESSION_STATE.name
os.environ["DB_PATH"] = str(Path(_SESSION_STATE.name) / "terminal.db")
# The instrument master: one session store of the 18 scope roots. It lives outside the per-test
# `DB_PATH`, so `INSTRUMENTS_DB_PATH` keeps every test on it. A test that needs another store sets the variable.
from tests.instruments_store import build_instrument_store  # noqa: E402

os.environ["INSTRUMENTS_DB_PATH"] = str(build_instrument_store(Path(_SESSION_STATE.name) / "instruments.db"))
# The in-process app (`TestClient(app)` runs the real lifespan): no wedge watchdog — it is ONE process-wide
# faulthandler timer and would replace pytest's own `faulthandler_timeout` — and no native preload (~3 s per
# lifespan).
os.environ.setdefault("WEDGE_WATCHDOG_S", "0")
os.environ.setdefault("MEMORY_WATCH_JUMP_MIB", "0")
os.environ.setdefault("NATIVE_PRELOAD", "false")

# Auth fails CLOSED for an unconfigured deploy (security audit 2026-07): with no credentials
# the app refuses to serve data unless keyless mode is explicitly opted in. The suite's
# endpoint tests assume "no creds = open", so default the opt-in for the whole test session.
# The auth fixtures below override this precisely (delenv / setenv + cache_clear) where they
# need to prove the fail-closed and credentialed paths.
os.environ.setdefault("ALLOW_KEYLESS", "true")


@pytest.fixture(autouse=True)
def _no_coinbase_network(monkeypatch):
    """Coinbase Exchange is keyless, so no missing key stops a request (it serves every
    crypto daily read). A test reaches it only through its own fake of `coinbase._get` or
    `urllib.request.urlopen`."""
    from providers.coinbase import client as coinbase

    def blocked(path, params):
        raise ConnectionRefusedError("tests are network-free: Coinbase Exchange is not reached")

    monkeypatch.setattr(coinbase, "_get", blocked)


@pytest.fixture(autouse=True)
def _no_fed_fomc_network(monkeypatch):
    """The Fed's FOMC calendar page is keyless, so no missing key stops a request. Every
    calendar read reaches it. A test reaches it only through its own fake of `fed_fomc._download`."""
    from providers.fed_fomc import client as fed_fomc

    def blocked():
        raise ConnectionRefusedError("tests are network-free: the Fed FOMC calendar page is not reached")

    monkeypatch.setattr(fed_fomc, "_download", blocked)


@pytest.fixture(autouse=True)
def _no_forex_factory_network(monkeypatch):
    """The Forex Factory week file is keyless, and every calendar read reaches it. A test
    reaches it only through its own fake of `forex_factory._download`. Each test starts with no
    remembered request, so the 30-minute poll rule of one test does not answer the next one."""
    from providers.forex_factory import client as forex_factory

    def blocked():
        raise ConnectionRefusedError("tests are network-free: the Forex Factory file is not reached")

    monkeypatch.setattr(forex_factory, "_download", blocked)
    monkeypatch.setattr(forex_factory, "_POLL", {"at": None, "answer": None, "error": None})


#: How long a test's leaked job workers get to finish before we give up waiting on them.
#: Generous — the point is to WAIT for real async work, not to time it.
_JOB_DRAIN_TIMEOUT = 10.0


def _live_job_threads() -> list[threading.Thread]:
    """Job workers still running. `services/jobs.py:start()` names them `job-<kind>-<id>`."""
    return [t for t in threading.enumerate()
            if t.is_alive() and t.name.startswith("job-")]


def _drain_job_workers() -> list[str]:
    """Join every live job worker, bounded. Returns the names of any that outlasted the deadline.

    🔴 Why this exists. `services/jobs.py:start()` spawns a daemon thread and nothing joins it, so
    a test that queues a job and asserts on the 202 leaves a worker running into the NEXT test.
    Measured: a test that fires a real, unmocked POST to a job route leaves a worker whose degraded
    reads show up in the *following* test's captured setup log. Combined with the settings-cache-clear race it fixed in
    `config.py`, it produced "cannot sign sessions without configured credentials" in a test whose
    auth environment was correct.

    This is a bounded JOIN, not a sleep and not a retry: it waits for work the test genuinely
    started, and the asynchrony under test is untouched — the routes still return 202 immediately
    and the job-progress assertions still poll a real worker thread.
    """
    deadline = time.monotonic() + _JOB_DRAIN_TIMEOUT
    for thread in _live_job_threads():
        thread.join(max(0.0, deadline - time.monotonic()))
    return [t.name for t in _live_job_threads()]


@pytest.fixture(autouse=True)
def isolated_process_state(tmp_path, monkeypatch):
    """Give every test a private DB and reset process-global configuration/cache/circuit breakers."""
    monkeypatch.setenv("DB_PATH", str(tmp_path / "terminal.db"))

    import circuit
    import config
    from cache import store

    clear_settings_cache = config.get_settings.cache_clear
    clear_settings_cache()
    store.clear()
    # Breakers are process-global too: one left OPEN by an earlier test on the same worker failed
    # an unrelated read with CircuitOpen (tests/test_breaker_isolation.py).
    circuit.reset()
    yield
    # Drain BEFORE the environment and caches are torn down, so a worker cannot read a
    # half-dismantled process. Stragglers are NAMED rather than silently tolerated — a worker
    # that outlives a 10s join is a finding, not noise.
    stragglers = _drain_job_workers()
    clear_settings_cache()
    store.clear()
    circuit.reset()
    if stragglers:
        warnings.warn(
            f"job workers outlived their test and may leak into the next one: {stragglers}",
            stacklevel=1,
        )


@pytest.fixture
def no_instrument_store(monkeypatch, tmp_path):
    """Point the instrument master at a store that does not exist: every reader must refuse."""
    import config
    from dataservices import instruments

    monkeypatch.setenv("INSTRUMENTS_DB_PATH", str(tmp_path / "no-instruments.db"))
    config.get_settings.cache_clear()
    instruments.clear_cache()
    yield
    config.get_settings.cache_clear()
    instruments.clear_cache()


@pytest.fixture
def auth_env(monkeypatch):
    """Configure auth credentials and rebuild the cached Settings.

    `config.get_settings` is `lru_cache`d, so any test that changes the auth
    environment must clear it before and after to avoid leaking state.
    """
    monkeypatch.setenv("AUTH_TOKEN", "tok-123")
    monkeypatch.setenv("ADMIN_USERNAME", "admin")
    monkeypatch.setenv("ADMIN_PASSWORD", "pw-456")
    monkeypatch.setenv("SESSION_SECRET", "sekret")

    import config

    config.get_settings.cache_clear()
    yield
    config.get_settings.cache_clear()


@pytest.fixture
def no_auth_env(monkeypatch):
    """No credentials AND no keyless opt-in → auth disabled + FAIL CLOSED (refuse data)."""
    for var in ("AUTH_TOKEN", "ADMIN_PASSWORD", "SESSION_SECRET", "ALLOW_KEYLESS"):
        monkeypatch.delenv(var, raising=False)

    import config

    config.get_settings.cache_clear()
    yield
    config.get_settings.cache_clear()


@pytest.fixture
def keyless_env(monkeypatch):
    """No credentials but ALLOW_KEYLESS=true → open keyless dev mode (explicit opt-in)."""
    for var in ("AUTH_TOKEN", "ADMIN_PASSWORD", "SESSION_SECRET"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("ALLOW_KEYLESS", "true")

    import config

    config.get_settings.cache_clear()
    yield
    config.get_settings.cache_clear()


@pytest.fixture
def no_stored_futures_series(monkeypatch):
    """No root has a stored Databento daily series. The stored series is the only daily
    path of NQ, ES, GC, 6E, 6B, YM and HG (`market.futures_history`). A test of the paths after it (the ETF stand-in of
    an index future, the TickStream daily series, a retired root) uses this fixture. The code of those paths
    does not depend on the root, so the test keeps its symbols."""
    from dataservices import databento_futures

    monkeypatch.setattr(databento_futures, "ROOTS", ())


@pytest.fixture
def fx_daily_on_twelvedata(monkeypatch):
    """No pair is an OANDA daily pair. The nine streamed pairs read their daily
    history from OANDA (`market._oanda_fx_daily`). A test of the Twelve
    Data daily read, which still serves every other pair, uses this fixture and keeps its symbols."""
    from dataservices import market

    monkeypatch.setattr(market, "OANDA_DAILY_PAIRS", frozenset())
