"""Memory step watch: jump detection, report block, watch thread."""
from __future__ import annotations

import logging
import threading
import time

import pytest

from app import memory_watch

MIB = 1024 * 1024


# --- detect_jump ----------------------------------------------------------------------------------
def test_fast_rise_triggers():
    samples = [(0.0, 1000 * MIB), (60.0, 1600 * MIB)]
    assert memory_watch.detect_jump(samples, 500, 120.0) == (1000 * MIB, 1600 * MIB)


def test_slow_rise_does_not_trigger():
    samples = [(0.0, 1000 * MIB), (300.0, 1250 * MIB), (600.0, 1600 * MIB)]
    assert memory_watch.detect_jump(samples, 500, 120.0) is None


def test_fall_does_not_trigger():
    samples = [(0.0, 3000 * MIB), (60.0, 1000 * MIB)]
    assert memory_watch.detect_jump(samples, 500, 120.0) is None


def test_old_low_sample_outside_window_is_ignored():
    samples = [(0.0, 100 * MIB), (200.0, 1000 * MIB), (260.0, 1100 * MIB)]
    assert memory_watch.detect_jump(samples, 500, 120.0) is None


def test_one_sample_or_empty_returns_none():
    assert memory_watch.detect_jump([], 500, 120.0) is None
    assert memory_watch.detect_jump([(0.0, 5000 * MIB)], 500, 120.0) is None


def test_clock_going_back_does_not_trigger():
    samples = [(100.0, 1000 * MIB), (50.0, 1600 * MIB)]
    assert memory_watch.detect_jump(samples, 500, 120.0) is None


# --- build_report ---------------------------------------------------------------------------------
def test_report_has_header_and_thread_names():
    stop = threading.Event()
    t = threading.Thread(target=stop.wait, name="mw-test-thread", daemon=True)
    t.start()
    try:
        text = memory_watch.build_report(1000 * MIB, 1600 * MIB)
    finally:
        stop.set()
    assert text.startswith("memory-watch: RSS 1000 -> 1600 MiB")
    assert "mw-test-thread" in text


def test_report_survives_missing_proc_files(monkeypatch):
    def boom(path, max_lines=None):
        raise OSError("no proc")

    monkeypatch.setattr(memory_watch, "_read_proc", boom)
    text = memory_watch.build_report(1000 * MIB, 1600 * MIB)
    assert "memory-watch: RSS 1000 -> 1600 MiB" in text
    assert "Thread" in text or "thread" in text


def test_report_lists_a_large_dataframe():
    # A DataFrame is tracked by gc and reports its own size. A bare float64 array held only by an
    # untracked container is not found: the gap shows in RssAnon against "live bytes seen".
    np = pytest.importorskip("numpy")
    pd = pytest.importorskip("pandas")
    frame = pd.DataFrame({"x": np.zeros(10_000_000)})  # 76 MiB
    text = memory_watch.build_report(1000 * MIB, 1600 * MIB)
    assert "pandas.DataFrame 76 MiB" in text
    assert len(frame) == 10_000_000


def test_every_report_line_carries_the_grep_prefix():
    text = memory_watch.build_report(1000 * MIB, 1600 * MIB)
    assert all(line.startswith("memory-watch:") for line in text.splitlines() if line.strip())


def test_report_has_a_malloc_line():
    # glibc mallinfo2 where it exists; "unavailable" elsewhere. Either way the line is there.
    text = memory_watch.build_report(1000 * MIB, 1600 * MIB)
    assert any(line.startswith("memory-watch: malloc") for line in text.splitlines())


def test_census_stops_at_its_time_budget():
    text = memory_watch.build_report(1000 * MIB, 1600 * MIB, budget_s=0.0)
    assert "census truncated" in text


# --- the watch thread -----------------------------------------------------------------------------
class _Rss:
    """A fake RSS reader: returns the next value, then repeats the last one."""

    def __init__(self, *mib):
        self.values = [m * MIB for m in mib]

    def __call__(self):
        return self.values.pop(0) if len(self.values) > 1 else self.values[0]


def _wait_for(cond, seconds=3.0):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(0.01)
    return False


@pytest.fixture(autouse=True)
def _disarm():
    yield
    memory_watch.stop()


@pytest.mark.parametrize("value", [0, -1, None])
def test_start_disabled_values(value):
    assert memory_watch.start(value) is False
    assert memory_watch.status()["armed"] is False


def test_start_without_proc_returns_false():
    assert memory_watch.start(500, read_rss=lambda: None) is False
    assert memory_watch.status()["armed"] is False


def _blocks(caplog):
    return [r for r in caplog.records if r.getMessage().startswith("memory-watch: RSS")]


def test_jump_logs_one_block(caplog, monkeypatch):
    monkeypatch.setattr(memory_watch, "build_report", lambda *a, **k: "memory-watch: RSS stub")
    caplog.set_level(logging.WARNING, logger="uvicorn.error")
    assert memory_watch.start(500, 1.0, interval_s=0.01, read_rss=_Rss(100, 100, 100, 700)) is True
    assert _wait_for(lambda: len(_blocks(caplog)) >= 1)
    time.sleep(0.1)
    assert len(_blocks(caplog)) == 1


def test_second_jump_inside_cooldown_is_silent(caplog, monkeypatch):
    monkeypatch.setattr(memory_watch, "build_report", lambda *a, **k: "memory-watch: RSS stub")
    caplog.set_level(logging.WARNING, logger="uvicorn.error")
    memory_watch.start(500, 1.0, interval_s=0.01, cooldown_s=600.0,
                       read_rss=_Rss(100, 100, 700, 700, 1500, 1500))
    assert _wait_for(lambda: len(_blocks(caplog)) >= 1)
    time.sleep(0.2)
    assert len(_blocks(caplog)) == 1


def test_report_failure_does_not_kill_the_loop(monkeypatch, caplog):
    caplog.set_level(logging.WARNING, logger="uvicorn.error")
    calls = {"n": 0}

    def reader():
        calls["n"] += 1
        return (100 if calls["n"] < 3 else 700) * MIB

    def boom(*a, **k):
        raise RuntimeError("report failed")

    monkeypatch.setattr(memory_watch, "build_report", boom)
    memory_watch.start(500, 1.0, interval_s=0.01, read_rss=reader)
    assert _wait_for(lambda: any("step failed" in r.getMessage() for r in caplog.records))
    n = calls["n"]
    assert _wait_for(lambda: calls["n"] > n + 2)  # the loop still reads RSS


def test_start_is_idempotent_and_stop_disarms():
    assert memory_watch.start(500, read_rss=_Rss(100)) is True
    assert memory_watch.start(900, read_rss=_Rss(100)) is True
    assert memory_watch.status() == {"armed": True, "jump_mib": 500}
    memory_watch.stop()
    assert memory_watch.status() == {"armed": False, "jump_mib": None}


# --- slow trigger ------------------------------------------------------------
def test_detect_slow_fires_on_50_mib_in_30_min():
    samples = [(0.0, 1000 * MIB), (900.0, 1020 * MIB), (1700.0, 1050 * MIB)]
    assert memory_watch.detect_slow(samples, 50, 1800.0, started_at=0.0, low_since=0.0) == (1000 * MIB, 1050 * MIB)


def test_detect_slow_needs_the_full_rise_inside_the_window():
    samples = [(0.0, 1000 * MIB), (1900.0, 1040 * MIB), (2000.0, 1060 * MIB)]
    assert memory_watch.detect_slow(samples, 50, 1800.0, started_at=0.0, low_since=0.0) is None


def test_detect_slow_ignores_the_warm_up():
    samples = [(0.0, 400 * MIB), (120.0, 900 * MIB)]
    assert memory_watch.detect_slow(samples, 50, 1800.0, started_at=300.0, low_since=0.0) is None


def test_detect_slow_restarts_after_a_fire():
    samples = [(0.0, 1000 * MIB), (600.0, 1060 * MIB), (1200.0, 1090 * MIB)]
    # A block fired at t=600. Only samples from t=600 count, so +30 MiB does not fire again.
    assert memory_watch.detect_slow(samples, 50, 1800.0, started_at=0.0, low_since=600.0) is None


def test_slow_cap_allows_six_then_one_cap_line_then_silence():
    cap = memory_watch.SlowCap(6)
    answers = [cap.allow("2026-11-28") for _ in range(9)]
    assert answers == [True] * 6 + [None, False, False]


def test_slow_cap_resets_on_a_new_utc_day():
    cap = memory_watch.SlowCap(1)
    assert [cap.allow("2026-11-28"), cap.allow("2026-11-28"), cap.allow("2026-11-29")] == [True, None, True]


# --- timeline line and busy threads ----------------------------------------------------------------
def test_timeline_line_format():
    line = memory_watch.timeline_line("2026-11-28T03:31Z", 1190 * MIB, 1097 * MIB, {"precache@app/precache.py:_loop"})
    assert line.startswith("memory-watch: t=2026-11-28T03:31Z rss=1190 d=+93 anon=")
    assert "malloc_used=" in line and "malloc_free=" in line
    assert line.endswith("busy=precache@app/precache.py:_loop")
    assert "\n" not in line


def test_timeline_line_first_line_and_no_busy():
    line = memory_watch.timeline_line("2026-11-28T03:31Z", 500 * MIB, None, set())
    assert " d=n/a " in line and line.endswith("busy=none")


def test_timeline_line_cuts_at_12_with_more():
    busy = {f"t{i:02d}@app/x.py:f" for i in range(15)}
    line = memory_watch.timeline_line("2026-11-28T03:31Z", 500 * MIB, 500 * MIB, busy)
    tail = line.split("busy=")[1]
    assert tail.count("@") == 12 and tail.endswith(",+3 more")


class _Cpu:
    """A fake per-thread CPU reader: native id -> ticks, changed by the test."""

    def __init__(self):
        self.ticks: dict = {}

    def __call__(self, native_id):
        return self.ticks.get(native_id)


def _parked_thread(name):
    gate = threading.Event()
    t = threading.Thread(target=gate.wait, name=name, daemon=True)
    t.start()
    return t, gate


def test_busy_tracker_names_a_thread_that_used_cpu():
    cpu = _Cpu()
    t, gate = _parked_thread("worker-a")
    try:
        tracker = memory_watch.BusyTracker(read_cpu=cpu)
        cpu.ticks[t.native_id] = 10
        tracker.sample()
        cpu.ticks[t.native_id] = 15
        busy = tracker.sample()
        assert any(b.startswith("worker-a@") for b in busy)
    finally:
        gate.set()


def test_busy_tracker_skips_a_sleeping_thread():
    cpu = _Cpu()
    t, gate = _parked_thread("worker-b")
    try:
        tracker = memory_watch.BusyTracker(read_cpu=cpu)
        cpu.ticks[t.native_id] = 10
        tracker.sample()
        busy = tracker.sample()
        assert not any(b.startswith("worker-b@") for b in busy)
    finally:
        gate.set()


def test_busy_tracker_is_empty_without_proc():
    tracker = memory_watch.BusyTracker(read_cpu=lambda native_id: None)
    tracker.sample()
    assert tracker.sample() == set()


# --- the loop with the new parts --------------------------------------------------------------------
def test_start_arms_nothing_when_every_part_is_zero():
    assert memory_watch.start(0, slow_mib=0, timeline_s=0, read_rss=_Rss(100)) is False
    assert memory_watch.status()["armed"] is False


def test_loop_writes_a_timeline_line(caplog):
    caplog.set_level(logging.INFO, logger="uvicorn.error")
    assert memory_watch.start(0, timeline_s=0.03, interval_s=0.01, read_rss=_Rss(100)) is True
    assert _wait_for(lambda: any(r.getMessage().startswith("memory-watch: t=") for r in caplog.records))


def test_loop_writes_a_slow_block_once(caplog, monkeypatch):
    monkeypatch.setattr(memory_watch, "build_report", lambda *a, **k: "memory-watch: RSS stub")
    caplog.set_level(logging.WARNING, logger="uvicorn.error")
    memory_watch.start(0, slow_mib=50, slow_window_s=5.0, warmup_s=0, interval_s=0.01,
                       read_rss=_Rss(100, 100, 130, 160, 170, 180))
    assert _wait_for(lambda: len(_blocks(caplog)) >= 1)
    time.sleep(0.2)
    assert len(_blocks(caplog)) == 1
