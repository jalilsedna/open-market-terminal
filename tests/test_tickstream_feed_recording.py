"""The shared TickStream feed records every event it fans out.

Network-free: a synthetic transport sends frames through the real feed owner, the runtime's own
`recording` subscription and `tickstream_recording.FeedRecorder`. The disk is stubbed roomy, so the
guard never reads the real disk. It proves that the feed records, that the recording replays with
the same digest, and that a recording fault never stops the feed.
"""
from __future__ import annotations

import json
import threading
from collections import namedtuple
from types import SimpleNamespace

import pytest

from dataservices import futures_quote as fq
from dataservices import research_sources as rs
from dataservices import tickstream_feed as tf
from dataservices import tickstream_recording as tr
from dataservices import tickstream_runtime as rt
from marketdata.recorder import DiskGuard, GiB, Recorder
from providers.tickstream import transport as tst

S = 1_000_000_000
T0 = 1_760_700_000
SINCE = "2025-09-12T13:30:00Z"
Usage = namedtuple("Usage", "total used free")


def ns(sec: float) -> int:
    return int(round(sec * S))


def book(ts) -> str:
    return json.dumps({"type": "book", "symbol": "NQ", "bids": [[21000.25, 5]], "asks": [[21000.5, 3]],
                       "imbalance": 0.25, "ts": ts})


def tick(ts) -> str:
    return json.dumps({"type": "tick", "symbol": "NQ", "price": 21000.5, "size": 1, "side": "buy",
                       "exch": "CME", "ts": ts})


class Transport:
    """One connection: 30 books and 30 trades of NQ, then it waits for the stop."""
    NOT_CONFIGURED = tst.NOT_CONFIGURED

    def __init__(self):
        self.sent = 0

    def fetch_symbols(self):
        return json.dumps({"futures": [{"symbol": "NQ", "name": "NQ", "exchange": "CME", "contract": "NQZ6",
                                        "contractSince": SINCE, "subscribed": True, "streaming": True}]})

    def client_installed(self):
        return True

    def configured(self):
        return True

    def run_session(self, symbols, channels, *, on_message, on_tick, stop):
        for i in range(30):
            on_message(book(T0 + 1 + i), ns(T0 + 1 + i + 0.2))
            on_message(tick(T0 + 1 + i), ns(T0 + 1 + i + 0.3))
            self.sent += 2
        stop.wait(30)
        return tst.STOPPED


def roomy(_path):
    return Usage(100 * GiB, 10 * GiB, 90 * GiB)


def recorder(tmp_path, roots=("NQ",)) -> Recorder:
    lineage = tr.lineage(list(roots), "run-1", levels=["SPY"])
    return Recorder(tmp_path, lineage, rotate_bytes=1 << 20, guard_every=10,
                    guard=DiskGuard(budget_bytes=rt.RECORDING_BUDGET_BYTES - rt.RECORDING_RESERVE_BYTES),
                    disk_usage=roomy)


@pytest.fixture(autouse=True)
def facade():
    fq.reset()
    yield
    fq.reset()


def run_feed(rec, transport=None):
    transport = transport or Transport()
    r = rt.Runtime(["NQ"], transport=transport, budget=tf.ConnectionBudget(), clock_ns=lambda: ns(T0 + 40),
                   declared=lambda: "realtime", recorder=rec)
    r.owner.backoff = SimpleNamespace(next_delay=lambda: 0.0, reset=lambda: None)
    r.start()
    done = threading.Event()
    for _ in range(500):
        if transport.sent >= 60 and r.recording is not None \
                and r.recording.counts.get("recorded_raw", 0) >= 60:
            done.set()
            break
        done.wait(0.02)
    r.stop()
    return r, done.is_set()


def test_the_runtime_keeps_other_books_out_of_the_recording_queue(tmp_path):
    r = rt.Runtime(["NQ", "GC"], transport=Transport(), budget=tf.ConnectionBudget(),
                   clock_ns=lambda: ns(T0 + 40), declared=lambda: "realtime", recorder=recorder(tmp_path))
    assert r._rec_sub.keep is tr.keeps
    assert r.sub.keep is None                              # the runtime itself reads every book


def test_a_running_feed_records_every_frame_and_the_recording_replays_with_the_same_digest(tmp_path):
    rec = recorder(tmp_path)
    r, done = run_feed(rec)
    assert done
    st = r.recording_status()
    assert st["ok"] is True and st["active"] is False and st["failure"] is None
    assert st["counts"]["recorded_raw"] == 60
    out = tr.replay_feed(rec.feed_dir, ["NQ"])
    assert out["ok"] is True and out["ended_by"] == "stop" and out["truncated"] is False
    assert out["counts"]["raw"] == 60 and out["generations"] == 1
    assert out["digest"] == st["digest"]


def test_the_status_route_shows_the_bytes_per_utc_date_and_no_path(tmp_path):
    rec = recorder(tmp_path)
    r, _ = run_feed(rec)
    st = r.status()["recording"]
    days = st["storage"]["closed_by_utc_date"]
    assert st["storage"]["ok"] is True and days
    assert sum(d["records"] for d in days.values()) >= 60
    assert st["budget_bytes"] == 4 * GiB and "nothing" in st["retention"]
    assert str(tmp_path) not in json.dumps(st)


def test_a_busy_recording_never_stops_the_feed(tmp_path):
    holder = recorder(tmp_path).open()                 # another writer holds the feed's lock
    try:
        rec = recorder(tmp_path)
        r, _ = run_feed(rec)
        assert r.state.counts.get("frame_book", 0) == 30    # the feed ran
        st = r.recording_status()
        assert st == {"ok": False, "reason": "another writer holds this feed's recording"}
        assert all(s.name != "recording" for s in r.owner._subs)
    finally:
        holder.close()


def test_a_runtime_without_a_recorder_says_the_feed_is_not_recorded():
    r = rt.Runtime(["NQ"], transport=Transport(), budget=tf.ConnectionBudget(), declared=lambda: "realtime")
    assert r.recording_status() == {"ok": False, "reason": "the feed is not recorded"}
    assert all(s.name != "recording" for s in r.owner._subs)


def test_start_from_settings_records_where_the_studio_lists_recordings(monkeypatch, tmp_path):
    settings = SimpleNamespace(tickstream_feed_roots="NQ,ES", db_path=str(tmp_path / "terminal.db"))
    monkeypatch.setattr(rt, "get_settings", lambda: settings)
    monkeypatch.setattr("config.get_settings", lambda: settings)
    seen = {}

    class Fake:
        def __init__(self, roots, **kw):
            seen.update(kw, roots=roots)

        def start(self):
            pass

        def alive(self):
            return True

        def status(self):
            return {}
    monkeypatch.setattr(rt, "Runtime", Fake)
    monkeypatch.setattr(rt, "_level_days", lambda: None)
    monkeypatch.setattr(rt.tb, "default_path", lambda: tmp_path / "bars.sqlite")
    monkeypatch.setattr(rt, "_runtime", None)
    rt.start_from_settings()
    monkeypatch.setattr(rt, "_runtime", None)
    rec = seen["recorder"]
    assert rec.feed_dir.parent == rs._recording_root()
    assert rec.lineage.instrument_key == "tickstream:CME:feed:ES+NQ"
    assert rec.lineage.subscription["levels"] == sorted(tf.LEVEL_SYMBOLS)
    assert rec.guard.budget_bytes == rt.RECORDING_BUDGET_BYTES - rt.RECORDING_RESERVE_BYTES


def test_a_recorder_that_cannot_be_built_leaves_the_feed_unrecorded(monkeypatch):
    monkeypatch.setattr(rt, "get_settings", lambda: SimpleNamespace(tickstream_feed_roots="NQ", db_path=None))
    assert rt._recorder(["NQ"], []) is None


# --- review fixes: every path that changes a lock or a state ------------------------------------- #

def lock_is_free(tmp_path) -> bool:
    try:
        recorder(tmp_path).open().close()
    except Exception:  # noqa: BLE001
        return False
    return True


def test_a_refused_feed_start_releases_the_recording_and_keeps_its_own_error(tmp_path):
    budget = tf.ConnectionBudget()
    budget.acquire("feed")                              # the one feed slot is already held
    r = rt.Runtime(["NQ"], transport=Transport(), budget=budget, declared=lambda: "realtime",
                   recorder=recorder(tmp_path))
    with pytest.raises(tf.BudgetRefused):
        r.start()
    assert lock_is_free(tmp_path)
    assert all(s.name != "recording" for s in r.owner._subs)


def test_a_recording_thread_that_cannot_start_is_shown_and_releases_the_lock(monkeypatch, tmp_path):
    real = rt.threading.Thread

    def thread(*a, **kw):
        if kw.get("name") == "tickstream-recording":
            raise RuntimeError("can't start new thread")
        return real(*a, **kw)
    monkeypatch.setattr(rt.threading, "Thread", thread)
    r, _ = run_feed(recorder(tmp_path))
    st = r.recording_status()
    assert st["ok"] is False and st["reason"] == "the recording thread could not start"
    assert st["active"] is False
    assert lock_is_free(tmp_path)


def test_a_recording_thread_that_does_not_stop_keeps_the_recording_open_and_says_so(tmp_path):
    rec = recorder(tmp_path)
    r = rt.Runtime(["NQ"], transport=Transport(), budget=tf.ConnectionBudget(), declared=lambda: "realtime",
                   recorder=rec)
    r._open_recording()
    r.record_thread = SimpleNamespace(is_alive=lambda: True, join=lambda timeout=None: None)
    r.stop(timeout_s=0.1)
    st = r.recording_status()
    assert st["ok"] is False
    assert st["reason"] == "the recording thread did not stop in time; its lock is still held"
    assert not lock_is_free(tmp_path)
    r.record_thread = None
    r._close_recording("test cleanup")
    assert lock_is_free(tmp_path)


def test_a_pump_that_raises_counts_the_lost_events(tmp_path):
    rec = recorder(tmp_path).open()
    sub = tf.Subscription("recording")
    fr = tr.FeedRecorder(rec, sub)
    for i in range(3):
        sub._offer({"event": "frame", "generation": 1, "recv_ns": ns(T0 + i), "raw": tick(T0 + i)})
    calls = []

    def boom(event):
        calls.append(event)
        if len(calls) == 2:
            raise ValueError("synthetic")
    fr._event = boom
    with pytest.raises(ValueError):
        fr.pump()
    assert fr.status()["counts"]["unrecorded_error"] == 2
    fr.close()


def test_an_open_fault_that_is_not_busy_names_its_type_and_the_feed_runs(tmp_path):
    rec = recorder(tmp_path)

    def fail():
        raise PermissionError("denied: /secret/path")
    rec.open = fail
    r, _ = run_feed(rec)
    assert r.state.counts.get("frame_book", 0) == 30
    assert r.recording_status() == {"ok": False, "reason": "the recording could not open (PermissionError)"}


def test_a_storage_read_that_fails_is_shown_not_raised(monkeypatch, tmp_path):
    r, _ = run_feed(recorder(tmp_path))
    r._storage_cache = None

    def fail(_path):
        raise OSError("disk gone: /data")
    monkeypatch.setattr(rt, "storage_report", fail)
    assert r.recording_status()["storage"] == {"ok": False, "reason": "storage unreadable (OSError)"}


def test_a_disk_guard_halt_shows_on_the_status_route(tmp_path):
    full = {"on": False}

    def disk(_path):
        return Usage(100 * GiB, 99 * GiB, 1 * GiB) if full["on"] else Usage(100 * GiB, 10 * GiB, 90 * GiB)
    lineage = tr.lineage(["NQ"], "run-1")
    rec = Recorder(tmp_path, lineage, rotate_bytes=1 << 20, guard_every=1, guard=DiskGuard(),
                   disk_usage=disk, resume_every_ns=None)
    r = rt.Runtime(["NQ"], transport=Transport(), budget=tf.ConnectionBudget(), declared=lambda: "realtime",
                   recorder=rec)
    r._open_recording()
    r.record_thread = SimpleNamespace(is_alive=lambda: True, join=lambda timeout=None: None)
    r.owner._fan_out({"event": "connecting", "generation": 1, "recv_ns": ns(T0)})
    full["on"] = True
    r.owner._fan_out({"event": "frame", "generation": 1, "recv_ns": ns(T0 + 1), "raw": tick(T0 + 1)})
    r.recording.pump()
    st = r.recording_status()
    assert st["ok"] is False and st["reason"] == st["halted"]
    assert st["halted"].startswith("disk used 99% >= 85%")
    assert st["counts"]["unrecorded_halted"] >= 1
    r.record_thread = None
    r._close_recording("test cleanup")
