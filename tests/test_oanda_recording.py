"""The OANDA stream recorder."""
from __future__ import annotations

import collections

from dataservices import oanda_recording as orc
from marketdata.lineage import Mark, new_run_id
from marketdata.recorder import DiskGuard, Recorder, decode_payload
from marketdata.replay import iter_records

SYMBOLS = ["EUR_USD", "XAU_USD"]
T0 = 1_780_000_000_000_000_000
ROOMY = collections.namedtuple("usage", "total used free")(1000 << 30, 100 << 30, 900 << 30)


def _recorder(tmp_path, **kw) -> Recorder:
    # A roomy fake disk unless the test sets one: the CI runner /tmp has under 10 GiB free.
    kw.setdefault("disk_usage", lambda path: ROOMY)
    rec = Recorder(tmp_path, orc.lineage(SYMBOLS, new_run_id()), **kw)
    rec.open()
    return rec


def _records(rec: Recorder) -> list[dict]:
    return [r for r in iter_records(rec.feed_dir) if r.get("kind") != "lineage"]


def _kind(r: dict) -> str:
    return r["mark"] if r["kind"] == "mark" else r["kind"]


def test_lines_and_marks_are_recorded_in_order(tmp_path):
    rec = _recorder(tmp_path)
    out = orc.OandaRecorder(rec)
    out.mark(Mark.START, T0)
    out.offer('{"type":"PRICE","n":1}', T0 + 1)
    out.offer("", T0 + 2)
    out.mark(Mark.DISCONNECT, T0 + 3, reason="stream ended")
    assert out.pump() == 4
    out.close()
    got = _records(rec)
    assert [_kind(r) for r in got] == ["start", "raw", "raw", "disconnect", "stop"]
    assert [decode_payload(r["payload"]) for r in got if r["kind"] == "raw"] == [
        '{"type":"PRICE","n":1}', ""]
    assert out.status()["recorded"] == 2


def test_a_full_queue_drops_the_newest_and_writes_one_gap(tmp_path):
    rec = _recorder(tmp_path)
    out = orc.OandaRecorder(rec, queue_max=3)
    for i in range(5):
        out.offer(f"line{i}", T0 + i)
    out.pump()
    out.close()
    got = _records(rec)
    assert [_kind(r) for r in got] == ["raw", "raw", "raw", "gap", "stop"]
    assert [decode_payload(r["payload"]) for r in got[:3]] == ["line0", "line1", "line2"]
    assert got[3]["detail"]["count"] == 2
    assert got[3]["detail"]["cause"] == "queue_full"
    assert got[3]["recv_ns"] == T0 + 2
    assert out.status()["dropped"] == 2


def test_a_budget_halt_keeps_offer_safe_and_shows_halted(tmp_path):
    guard = DiskGuard(max_used_pct=101, min_free_bytes=0, budget_bytes=1)
    rec = _recorder(tmp_path, guard=guard, guard_every=1)
    out = orc.OandaRecorder(rec)
    for i in range(10):
        out.offer(f"line{i}", T0 + i)
    out.pump()
    for i in range(10):
        out.offer(f"more{i}", T0 + 100 + i)    # must not raise
    out.pump()
    assert out.status()["halted"] is not None
    out.close()


class _Failing:
    halted = None
    feed_dir = None

    def write_raw(self, payload, recv_ns):
        raise OSError("disk gone")

    def write_mark(self, mark, **kw):
        raise OSError("disk gone")

    def try_resume(self):
        return False

    def halt(self, reason):
        self.halted = reason

    def close(self, reason="close"):
        pass


def test_a_write_error_sets_failure_and_never_raises_from_offer(tmp_path):
    out = orc.OandaRecorder(_Failing())
    out.offer("a", T0)
    out.pump()
    assert out.status()["failure"] == "OSError"
    out.offer("b", T0 + 1)
    out.mark(Mark.DISCONNECT, T0 + 2, reason="x")
    assert out.pump() >= 0
    out.close()
    assert out.status()["failure"] == "OSError"


class _BadMark(_Failing):
    def write_raw(self, payload, recv_ns):
        return True

    def write_mark(self, mark, **kw):
        raise ValueError("bad detail")


def test_a_non_oserror_from_a_mark_sets_failure_and_counts_the_rest():
    out = orc.OandaRecorder(_BadMark())
    out.mark(Mark.DISCONNECT, T0, reason="x")
    out.offer("a", T0 + 1)
    out.offer("b", T0 + 2)
    assert out.pump() == 3
    st = out.status()
    assert st["failure"] == "ValueError"
    assert st["discarded"] == 3
    out.close()


class _OkMark(_Failing):
    def write_raw(self, payload, recv_ns):
        return True

    def write_mark(self, mark, **kw):
        return True


def test_marks_are_capped():
    out = orc.OandaRecorder(_OkMark(), queue_max=3)
    for i in range(100):
        out.mark(Mark.RECONNECT, T0 + i)
    assert out.pump() == 6
    assert out.status()["discarded"] == 94


def test_a_gap_during_a_halt_keeps_the_exact_count(tmp_path):
    guard = DiskGuard(max_used_pct=101, min_free_bytes=0, budget_bytes=1)
    rec = _recorder(tmp_path, guard=guard, guard_every=1, resume_every_ns=1)
    out = orc.OandaRecorder(rec, queue_max=4)
    for i in range(10):
        out.offer(f"line{i}", T0 + i)       # 4 queued, 6 dropped by the full queue
    out.pump()
    assert out.status()["halted"] is not None
    rec.guard = DiskGuard(max_used_pct=101, min_free_bytes=0)
    out.pump()                               # resumes and writes the gap
    out.close()
    got = _records(rec)
    gaps = [r for r in got if _kind(r) == "gap"]
    raws = [r for r in got if r["kind"] == "raw"]
    assert len(gaps) == 1
    assert len(raws) + gaps[0]["detail"]["count"] == 10
    assert out.status()["recorded"] == len(raws)
