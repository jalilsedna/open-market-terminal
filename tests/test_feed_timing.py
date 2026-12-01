"""Feed timing: measured update cadence and transport delay for the Twelve Data stream
(`marketdata/health.py`). Measurement only — these numbers set no label, state or threshold.

What must hold: an interval is measured only between two receipts on ONE connection (an outage is
never a slow update), and Twelve Data's minute stamp never yields a delay."""

from __future__ import annotations

import json
from types import SimpleNamespace

from marketdata.health import HealthMetrics, as_ms
from services import stream

T0 = 1_760_700_000
MS = 1_000_000


def test_receipt_interval_is_nearest_rank_and_unknown_below_two_messages():
    h = HealthMetrics()
    assert h.receipt_interval() == {"status": "unknown",
                                    "reason": "fewer than two messages on one connection"}
    for t in (0, 10, 30, 60):
        h.observe("m", local_recv_ts_ns=t)
    assert h.receipt_interval() == {"status": "known", "n": 3, "p50_ns": 20, "p95_ns": 30,
                                    "p99_ns": 30, "max_ns": 30}


def test_a_broken_sequence_never_measures_the_outage():
    h = HealthMetrics()
    h.observe("m", local_recv_ts_ns=0)
    h.observe("m", local_recv_ts_ns=10)
    h.break_sequence()
    h.observe("m", local_recv_ts_ns=10_000)            # first message after a reconnect
    h.observe("m", local_recv_ts_ns=10_005)
    assert h.receipt_interval()["max_ns"] == 10 and h.receipt_interval()["n"] == 2


def test_as_ms_renames_and_rounds_only_nanosecond_fields():
    assert as_ms({"status": "known", "n": 2, "p50_ns": 1_234_567}) == {
        "status": "known", "n": 2, "p50_ms": 1.2}
    assert as_ms({"status": "unknown", "reason": "x"}) == {"status": "unknown", "reason": "x"}


def test_twelve_data_ticks_carry_cadence_and_never_a_delay(monkeypatch, tmp_path):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "t.db"))
    import config

    config.get_settings.cache_clear()
    stream.stop()
    try:
        # The module's clock only (time.time is its one use): no other thread's call can shift it.
        now = [100.0]
        monkeypatch.setattr(stream, "time", SimpleNamespace(time=lambda: now[0]))

        def at(t, call, *args, **kw):
            now[0] = t
            call(*args, **kw)

        g = stream._generation["n"]
        at(100.0, stream._set_state, True, "streaming")
        at(100.25, stream._update, "EUR/USD", 1.1, ts=60, generation=g)
        at(100.75, stream._update, "EUR/USD", 1.2, ts=60, generation=g)  # 500 ms
        at(200.0, stream._set_state, False, "disconnected (X); retrying")  # breaks the chain
        at(200.5, stream._update, "EUR/USD", 1.3, ts=180, generation=g)  # no 99.75 s interval
        now[0] = 201.0
        tm = stream.latest()["ticks"]["EUR/USD"]["timing"]
        assert tm["messages"] == 3
        assert tm["receipt_interval"] == {"status": "known", "n": 1, "p50_ms": 500.0,
                                          "p95_ms": 500.0, "p99_ms": 500.0, "max_ms": 500.0}
        assert tm["event_age"]["status"] == "unknown" and "minute" in tm["event_age"]["reason"]
        stream.stop()
        assert stream.latest()["ticks"] == {}
        json.dumps(tm)                                           # JSON-ready for the envelope
    finally:
        stream.stop()
        config.get_settings.cache_clear()
