"""`config.get_settings.cache_clear()` must not be undone by a call already in flight.

## The defect this pins

`functools.lru_cache.cache_clear()` clears what is in the cache; it cannot cancel a call that is
already inside the wrapped function. That call inserts its result *after* the clear returns, so
the clear is silently reverted and every later reader sees the pre-clear value.

Measured on CPython 3.12.10 (`test_lru_cache_clear_is_defeated_by_an_in_flight_call` below, which
pins the language behaviour rather than trusting a description of it).

## Why it is a production defect, not a test artefact

`services/settings_service.set()` writes a Settings-UI override to the DB and then calls
`config.reload_settings()` -> `get_settings.cache_clear()`. The app serves requests on a thread
pool and also runs job workers (`services/jobs.py`) and the pre-cache scheduler, so another
thread being inside `get_settings()` at that moment is ordinary rather than exotic. When it
happens, the operator's saved key or toggle is written to the DB, reported as saved, and then has
no effect until something unrelated clears the cache again.

It is ALSO what made `tests/test_tenant_isolation.py` flaky: a leaked job worker rebuilt Settings
between tests, when the auth environment variables had been undone, and its credential-less
build landed after the next test's `cache_clear()` — so `app/auth.py:_secret()` raised
"cannot sign sessions without configured credentials" while the environment was correct.

Network-free: no provider call.
"""
from __future__ import annotations

import threading
from functools import lru_cache

import config


def test_lru_cache_clear_is_defeated_by_an_in_flight_call():
    """The language behaviour the fix exists for. If this ever stops failing, say so — do not
    quietly drop the guard in `config.get_settings`."""
    env = {"secret": None}
    release = threading.Event()

    @lru_cache
    def cached():
        snapshot = dict(env)   # read configuration FIRST, as `Settings()` does
        release.wait(5.0)      # ...then be slow
        return snapshot

    worker = threading.Thread(target=cached, name="in-flight")
    worker.start()
    # Wait until the worker is actually inside the function, having snapshotted the empty env.
    assert _spin_until(lambda: cached.cache_info().currsize == 0 and worker.is_alive(), 2.0)
    env["secret"] = "configured"
    cached.cache_clear()
    release.set()
    worker.join(5.0)
    assert not worker.is_alive()

    assert cached()["secret"] is None, (
        "lru_cache.cache_clear() now cancels in-flight calls — re-evaluate config.get_settings"
    )


def _spin_until(predicate, timeout: float = 2.0) -> bool:
    """Bounded wait on a predicate. Not a sleep-to-hide-a-race: every use below is followed by an
    assertion that the awaited condition actually holds."""
    import time

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return False


def test_a_clear_during_a_build_is_not_reverted(monkeypatch):
    """THE REGRESSION. A build in flight across a `cache_clear()` must not become the cached value.

    Before the fix this fails: the stale Settings is published and `get_settings()` returns the
    pre-clear configuration forever.
    """
    config.get_settings.cache_clear()

    inside = threading.Event()
    release = threading.Event()
    real_settings = config.Settings

    class _SlowSettings(real_settings):  # type: ignore[misc,valid-type]
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)   # reads the environment NOW
            inside.set()
            release.wait(5.0)                   # ...and is slow to return

    monkeypatch.setenv("SESSION_SECRET", "")
    monkeypatch.setattr(config, "Settings", _SlowSettings)

    built: list[object] = []
    worker = threading.Thread(target=lambda: built.append(config.get_settings()),
                              name="settings-builder")
    worker.start()
    assert inside.wait(5.0), "the builder never entered Settings()"

    # The operator saves a new secret and the cache is cleared, exactly as settings_service does.
    monkeypatch.setenv("SESSION_SECRET", "configured-after-the-clear")
    config.get_settings.cache_clear()

    release.set()
    worker.join(5.0)
    assert not worker.is_alive(), "the builder thread did not finish"
    assert built, "the builder produced no Settings"

    monkeypatch.setattr(config, "Settings", real_settings)
    assert config.get_settings().session_secret == "configured-after-the-clear", (
        "the in-flight build was published after cache_clear(); the clear was silently reverted"
    )
    config.get_settings.cache_clear()


def test_the_cache_still_caches():
    """The guard must not turn every read into a rebuild."""
    config.get_settings.cache_clear()
    first = config.get_settings()
    assert config.get_settings() is first
    config.get_settings.cache_clear()
    assert config.get_settings() is not first


def test_concurrent_readers_share_one_instance():
    config.get_settings.cache_clear()
    seen: list[object] = []
    lock = threading.Lock()

    def read():
        value = config.get_settings()
        with lock:
            seen.append(value)

    threads = [threading.Thread(target=read, name=f"reader-{i}") for i in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(5.0)
    assert len(seen) == 8
    assert len({id(v) for v in seen}) == 1, "readers disagreed on the cached Settings"
