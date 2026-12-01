"""Per-call circuit breaker — including empty-return detection (detect_error)."""

from __future__ import annotations

import pytest

import circuit


@pytest.fixture(autouse=True)
def _reset_breakers():
    circuit.reset()
    yield
    circuit.reset()


def test_default_only_exceptions_count():
    """Without detect_error, an empty return is a success (original behaviour)."""
    calls = {"n": 0}

    @circuit.guarded(fail_threshold=2)
    def fetch():
        calls["n"] += 1
        return []  # empty, but no exception

    # Many empty returns never open the breaker when detect_error is absent.
    for _ in range(5):
        assert fetch() == []
    assert calls["n"] == 5  # every call reached the function


def test_empty_returns_open_the_breaker():
    """With detect_error, consecutive empties trip the breaker into CircuitOpen."""
    calls = {"n": 0}

    @circuit.guarded(fail_threshold=3, detect_error=lambda r: not r)
    def fetch():
        calls["n"] += 1
        return []

    # First 3 calls still RETURN the empty (fallback chains keep working)...
    assert fetch() == []
    assert fetch() == []
    assert fetch() == []
    reached = calls["n"]
    # ...but the breaker is now open: the next call fails fast without hitting fn.
    with pytest.raises(circuit.CircuitOpen):
        fetch()
    assert calls["n"] == reached  # provider was NOT called while open


def test_non_empty_return_keeps_breaker_closed_and_resets():
    """A good (non-empty) return records success and clears prior empties."""
    state = {"empty": True}

    @circuit.guarded(fail_threshold=2, detect_error=lambda r: not r)
    def fetch():
        return [] if state["empty"] else [{"ok": 1}]

    assert fetch() == []          # 1 empty (failures=1, below threshold)
    state["empty"] = False
    assert fetch() == [{"ok": 1}]  # success resets the failure count
    state["empty"] = True
    assert fetch() == []          # failures back to 1, breaker still closed
    assert fetch() == []          # failures=2 → opens now
    with pytest.raises(circuit.CircuitOpen):
        fetch()


# --- idle eviction (2026-08-01) ------------------------------------------------------- #
# The registry is keyed per (function, args) ON PURPOSE, but callers pass a daily-varying
# `start_date`, so the same logical fetch minted a new breaker every day and nothing removed it
# (`reset()` is only ever called from tests). On the box the dict grew for the process lifetime.

def _clock(monkeypatch, t: float):
    monkeypatch.setattr(circuit.time, "monotonic", lambda: t)


def test_idle_closed_breakers_are_evicted(monkeypatch):
    @circuit.guarded()
    def fetch(sym, start_date=None):
        return [sym]

    _clock(monkeypatch, 1000.0)
    for day in range(5):                       # 5 days of the "same" logical fetch
        fetch("GC=F", start_date=f"2026-01-0{day + 1}")
    assert circuit.snapshot()["total"] == 5    # one key per argument tuple, by design

    # Well past the idle TTL and the sweep interval → the quiet, healthy ones are forgotten.
    _clock(monkeypatch, 1000.0 + circuit._IDLE_TTL_S + circuit._SWEEP_EVERY_S + 1)
    fetch("GC=F", start_date="2026-01-06")
    assert circuit.snapshot()["total"] == 1     # only the fresh call survives


def test_an_open_breaker_is_never_evicted(monkeypatch):
    @circuit.guarded(fail_threshold=1, cooldown_s=100_000)  # outlasts the clock jump below
    def boom():
        raise RuntimeError("provider down")

    _clock(monkeypatch, 500.0)
    with pytest.raises(RuntimeError):
        boom()
    assert circuit.snapshot()["open"] == 1

    # Long past the idle TTL: an OPEN breaker is actively protecting a provider. It must stay,
    # or the sweep would silently un-protect a failing path.
    _clock(monkeypatch, 500.0 + circuit._IDLE_TTL_S + circuit._SWEEP_EVERY_S + 1)

    @circuit.guarded()
    def other():
        return 1
    other()                                     # triggers the sweep
    assert circuit.snapshot()["open"] == 1


def test_a_mid_streak_breaker_is_never_evicted(monkeypatch):
    """Below the threshold but failing: evicting would silently reset progress toward opening,
    so a flapping provider would never trip."""
    @circuit.guarded(fail_threshold=3)
    def flaky():
        raise RuntimeError("nope")

    _clock(monkeypatch, 100.0)
    for _ in range(2):                          # 2 of 3 failures — streak in progress
        with pytest.raises(RuntimeError):
            flaky()

    _clock(monkeypatch, 100.0 + circuit._IDLE_TTL_S + circuit._SWEEP_EVERY_S + 1)

    @circuit.guarded()
    def other():
        return 1
    other()                                     # triggers the sweep
    names = [b["name"] for b in circuit.snapshot()["breakers"]]
    assert any("flaky" in n for n in names), "a mid-failure-streak breaker was evicted"

    # ...and the streak really is intact: ONE more failure still opens it.
    with pytest.raises(RuntimeError):
        flaky()
    assert circuit.snapshot()["open"] == 1


def test_eviction_is_semantically_a_no_op(monkeypatch):
    """Dropping a closed, failure-free breaker must be invisible: the recreated one behaves
    identically, so degradation behaviour is unchanged by the sweep."""
    @circuit.guarded(fail_threshold=2)
    def fetch():
        raise RuntimeError("down")

    _clock(monkeypatch, 10.0)

    @circuit.guarded()
    def ok():
        return 1
    ok()                                        # a healthy path, then let it go idle
    _clock(monkeypatch, 10.0 + circuit._IDLE_TTL_S + circuit._SWEEP_EVERY_S + 1)
    ok()                                        # sweep ran; `ok` was evicted and recreated

    # It still needs the full threshold to open — no state carried, none lost.
    with pytest.raises(RuntimeError):
        fetch()
    assert circuit.snapshot()["open"] == 0       # 1 of 2 failures
    with pytest.raises(RuntimeError):
        fetch()
    assert circuit.snapshot()["open"] == 1       # 2 of 2 → open
