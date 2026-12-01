"""Shared-feed recording, deterministic replay and bounded recovery
(dataservices/tickstream_recording.py). Network-free; disk use and clocks are stubbed."""
from __future__ import annotations

import ast
import json
import os
from collections import namedtuple
from pathlib import Path

import pytest

from dataservices import tickstream_recording as tr
from dataservices import tickstream_state as tss
from dataservices.tickstream_feed import Subscription
from marketdata.recorder import PART, DiskGuard, GiB, Recorder
from providers.tickstream import frames as tsf

REPO = Path(__file__).resolve().parents[1]
S = 1_000_000_000
T = 1_793_200_000                      # 2026-10-28, whole vendor seconds
Usage = namedtuple("Usage", "total used free")


class Disk:
    """A stubbed disk: roomy until `full` is set."""

    def __init__(self):
        self.full = False

    def __call__(self, path):
        return Usage(100 * GiB, 99 * GiB, 1 * GiB) if self.full else Usage(100 * GiB, 10 * GiB, 90 * GiB)


class Clock:
    def __init__(self):
        self.t = 0

    def __call__(self):
        return self.t


def tick(ts, price=21000.5, size=2, side="buy", symbol="NQ"):
    return json.dumps({"type": "tick", "symbol": symbol, "price": price, "size": size,
                       "side": side, "exch": "CME", "ts": ts})


def connecting(gen, at):
    return {"event": "connecting", "generation": gen, "recv_ns": at * S}


def disconnected(gen, at, reason="connection closed by the vendor"):
    return {"event": "disconnected", "generation": gen, "recv_ns": at * S, "reason": reason}


def frame(raw, gen, at):
    return {"event": "frame", "generation": gen, "recv_ns": at * S, "raw": raw,
            "parsed": tsf.parse_ws_frame(raw, now_s=at)}


def recorder(root, run_id="r1", disk=None, duration=None, **kw):
    lin = tr.lineage(["NQ"], run_id)
    return Recorder(root, lin, disk_usage=disk or Disk(), duration_ns=duration or Clock(),
                    guard_every=1, **kw).open()


def offer(sub, *events):
    for e in events:
        sub._offer(e)


def session_events():
    return [connecting(1, T), frame(tick(T), 1, T), frame(tick(T + 1), 1, T + 1),
            disconnected(1, T + 2), connecting(2, T + 10), frame(tick(T + 10), 2, T + 10),
            frame(tick(T + 11), 2, T + 11)]


def live_state(events):
    class Q:
        dropped = 0

        def drain(self, limit=None):
            out, self.events = self.events, []
            return out
    q = Q()
    q.events = list(events)
    st = tss.FeedState(["NQ"], q)
    st.pump()
    return st


def test_only_the_primary_books_are_recorded(tmp_path):
    """Every root has a book now. Its trades are recorded. Its book and `bbo` frames are not:
    only the NQ book is recorded, so the recording budget lasts as long as before."""
    rec = recorder(tmp_path)
    sub = Subscription("recorder", keep=tr.keeps)
    fr = tr.FeedRecorder(rec, sub)
    # A book with usable levels and a book that the parser rejects, and a `bbo`, for each root.
    quiet = [{"type": kind, "symbol": symbol, "ts": T, "bids": bids, "asks": [[2, 1]]}
             for kind, bids in (("book", [[1, 1]]), ("book", "bad"), ("bbo", [])) for symbol in ("NQ", "GC")]
    offer(sub, connecting(1, T), frame(tick(T, symbol="GC"), 1, T),
          *[frame(json.dumps(q), 1, T) for q in quiet])
    assert sub.snapshot()["skipped"] == 3                  # before the queue: no memory for them
    fr.pump()
    fr.close()
    assert fr.status()["counts"]["recorded_raw"] == 4      # the GC trade and the three NQ frames


# --- record → replay --------------------------------------------------------------------------- #

def test_a_replay_reaches_the_digest_and_the_state_the_recording_was_made_from(tmp_path):
    rec = recorder(tmp_path)
    sub = Subscription("recorder")
    fr = tr.FeedRecorder(rec, sub)
    offer(sub, *session_events())
    assert fr.pump() == 7
    fr.close()
    out = tr.replay_feed(rec.feed_dir, ["NQ"], run_id="r1")
    assert out["ok"] is True and out["digest"] == fr.status()["digest"]
    assert (out["generations"], out["truncated"], out["data_state"]) == (2, False, "replay")
    live = live_state(session_events())
    nq = out["roots"]["NQ"]
    assert nq["losses"] == [dict(w) for w in live.losses["NQ"]]
    assert nq["continuity"] == live.continuity("NQ") == "lossy"
    assert nq["trades"] == dict(live.tapes["NQ"].trades) and nq["trade_max_ts_s"] == T + 11
    assert fr.status()["counts"] == {"recorded_mark": 3, "recorded_raw": 4}


def test_the_feed_key_is_never_the_nq_collectors():
    # The removed NQ collector recorded under this key. Its recordings stay on the box.
    assert tr.feed_key(["NQ"]) == "tickstream:CME:feed:NQ"
    assert tr.feed_key(["NQ", "ES", "NQ"]) == "tickstream:CME:feed:ES+NQ"
    assert tr.feed_key(["NQ"]) != "tickstream:CME:future-root:NQ"


# --- backpressure --------------------------------------------------------------------------------- #

def test_frames_the_queue_dropped_are_a_gap_the_replay_opens_as_a_loss(tmp_path):
    rec = recorder(tmp_path)
    sub = Subscription("recorder", maxlen=3)
    fr = tr.FeedRecorder(rec, sub)
    offer(sub, connecting(1, T), frame(tick(T), 1, T), frame(tick(T + 1), 1, T + 1),
          frame(tick(T + 2), 1, T + 2), frame(tick(T + 3), 1, T + 3))     # the last two drop
    fr.pump()
    offer(sub, frame(tick(T + 9), 1, T + 9))
    fr.pump()
    fr.close()
    assert fr.status()["counts"]["gaps"] == 1
    out = tr.replay_feed(rec.feed_dir, ["NQ"], run_id="r1")
    [loss] = out["roots"]["NQ"]["losses"]
    assert (loss["kind"], loss["from_ts_s"], loss["to_ts_s"]) == ("consumer_dropped", T + 1, T + 9)
    assert loss["reconcilable"] is True


# --- disk pressure -------------------------------------------------------------------------------- #

def test_disk_pressure_halts_recording_visibly_and_the_resume_is_a_gap(tmp_path):
    disk, clock = Disk(), Clock()
    rec = recorder(tmp_path, disk=disk, duration=clock, resume_every_ns=S)
    sub = Subscription("recorder")
    fr = tr.FeedRecorder(rec, sub)
    offer(sub, connecting(1, T), frame(tick(T), 1, T))
    fr.pump()
    disk.full = True
    offer(sub, frame(tick(T + 1), 1, T + 1), frame(tick(T + 2), 1, T + 2))
    fr.pump()
    assert rec.halted and fr.status()["counts"]["unrecorded_halted"] == 2
    disk.full = False
    clock.t = 2 * S
    offer(sub, frame(tick(T + 5), 1, T + 5))
    fr.pump()
    fr.close()
    assert fr.status()["counts"]["gaps"] == 1 and fr.status()["halted"] is None
    out = tr.replay_feed(rec.feed_dir, ["NQ"], run_id="r1")
    assert out["ok"] and out["digest"] == fr.status()["digest"]
    [loss] = out["roots"]["NQ"]["losses"]
    assert (loss["kind"], loss["from_ts_s"], loss["to_ts_s"]) == ("consumer_dropped", T, T + 5)


def test_a_write_that_raises_stops_recording_for_good(tmp_path):
    rec = recorder(tmp_path)
    sub = Subscription("recorder")
    fr = tr.FeedRecorder(rec, sub)

    def boom(*a, **k):
        raise OSError("disk gone")
    rec.write_raw = boom
    offer(sub, connecting(1, T), frame(tick(T), 1, T), frame(tick(T + 1), 1, T + 1))
    fr.pump()
    st = fr.status()
    assert st["failure"] == "recording failed (OSError)" and st["halted"] == st["failure"]
    assert st["counts"] == {"recorded_mark": 1, "unrecorded_failed": 2}
    fr.close()


# --- truncation, corruption, bounds --------------------------------------------------------------- #

def test_a_crashed_recording_replays_to_its_last_complete_line_and_says_truncated(tmp_path):
    rec = recorder(tmp_path)
    sub = Subscription("recorder")
    fr = tr.FeedRecorder(rec, sub)
    offer(sub, connecting(1, T), frame(tick(T), 1, T), frame(tick(T + 1), 1, T + 1))
    fr.pump()
    part = next(rec.feed_dir.rglob("*" + PART))
    rec._fh.flush()
    rec._fh.close()                    # the process dies: no stop, the lock goes with it
    rec._lock.release()
    with open(part, "ab") as fh:
        fh.write(b'{"kind": "raw", "recv_')       # a torn last line
    recorder(tmp_path, run_id="r2").close()       # the next writer recovers the part
    out = tr.replay_feed(rec.feed_dir, ["NQ"], run_id="r1")
    assert out["ok"] and out["truncated"] is True and out["digest"] == fr.status()["digest"]
    [loss] = out["roots"]["NQ"]["losses"]
    assert loss["kind"] == "disconnect" and loss["to_ts_s"] is None
    assert any(p.suffix == ".torn" for p in rec.feed_dir.rglob("*"))   # kept as evidence


def test_a_chunk_that_fails_verification_refuses_the_whole_replay(tmp_path):
    rec = recorder(tmp_path)
    sub = Subscription("recorder")
    fr = tr.FeedRecorder(rec, sub)
    offer(sub, *session_events())
    fr.pump()
    fr.close()
    chunk = next(rec.feed_dir.rglob("*.jsonl.gz"))
    chunk.write_bytes(chunk.read_bytes()[:-4] + b"xxxx")
    assert tr.replay_feed(rec.feed_dir, ["NQ"], run_id="r1") == {"ok": False,
                                                                 "reason": tr.RECORDING_UNUSABLE}


def test_a_replay_is_bounded(tmp_path):
    rec = recorder(tmp_path)
    sub = Subscription("recorder")
    fr = tr.FeedRecorder(rec, sub)
    offer(sub, *session_events())
    fr.pump()
    fr.close()
    out = tr.replay_feed(rec.feed_dir, ["NQ"], run_id="r1", max_records=3)
    assert out["ok"] is False and "not replayed whole" in out["reason"]


def test_no_recording_is_a_reason_not_an_error(tmp_path):
    assert tr.replay_feed(tmp_path / "absent", ["NQ"])["ok"] is False


def test_the_status_carries_no_frame_content(tmp_path):
    rec = recorder(tmp_path)
    sub = Subscription("recorder")
    fr = tr.FeedRecorder(rec, sub)
    offer(sub, *session_events())
    fr.pump()
    assert "21000" not in json.dumps(fr.status()) and str(tmp_path) not in json.dumps(fr.status())
    fr.close()


@pytest.mark.parametrize("roots", [["NQ"], ["ES", "NQ"]])
def test_lineage_names_the_feed_and_its_roots(roots):
    lin = tr.lineage(roots, "r1")
    assert lin.instrument_key == tr.feed_key(roots) and lin.source == "tickstream"


def test_the_default_guard_is_the_recorders(tmp_path):
    """No budget is chosen here: the caller passes one."""
    rec = Recorder(tmp_path, tr.lineage(["NQ"], "r1"))
    assert rec.guard == DiskGuard()


# --- one app user: the shared-feed runtime ------------------ #

def test_only_the_shared_feed_runtime_records_the_shared_feed():
    skip = {".venv", ".git", "node_modules", ".claude", "web", "tests", "__pycache__"}
    users = []
    for root, dirs, files in os.walk(REPO):
        dirs[:] = [d for d in dirs if d not in skip]
        for name in files:
            path = Path(root) / name
            rel = path.relative_to(REPO).as_posix()
            if not name.endswith(".py") or rel == "dataservices/tickstream_recording.py":
                continue
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"), filename=rel)):
                names = []
                if isinstance(node, ast.Import):
                    names = [a.name for a in node.names]
                elif isinstance(node, ast.ImportFrom):
                    base = ("." * node.level) + (node.module or "")
                    names = [base] + [f"{base}.{a.name}" for a in node.names]
                elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                    names = [node.value]
                if any(n == "dataservices.tickstream_recording"
                       or n.startswith("dataservices.tickstream_recording.")
                       or (n.startswith(".") and n.rstrip(".").endswith("tickstream_recording"))
                       for n in names):
                    users.append(rel)
    assert sorted(set(users)) == ["dataservices/tickstream_runtime.py"]


# --- review r1 regressions ----------------------------------------------------------------------- #

def test_review_b1_a_halt_that_never_resumes_is_not_a_complete_recording(tmp_path):
    disk = Disk()
    rec = recorder(tmp_path, disk=disk, resume_every_ns=None)
    sub = Subscription("recorder")
    fr = tr.FeedRecorder(rec, sub)
    offer(sub, connecting(1, T), frame(tick(T), 1, T))
    fr.pump()
    disk.full = True
    offer(sub, frame(tick(T + 1), 1, T + 1), frame(tick(T + 2), 1, T + 2))
    fr.pump()
    fr.close()
    out = tr.replay_feed(rec.feed_dir, ["NQ"], run_id="r1")
    assert out["ok"] is True and out["ended_by"] == "halted" and out["truncated"] is True
    [loss] = out["roots"]["NQ"]["losses"]
    assert loss["kind"] == "disconnect" and loss["detail"] == "recording halted before the feed ended"


def test_review_b1_a_write_failure_replays_as_halted(tmp_path):
    rec = recorder(tmp_path)
    sub = Subscription("recorder")
    fr = tr.FeedRecorder(rec, sub)
    offer(sub, connecting(1, T), frame(tick(T), 1, T))
    fr.pump()
    real = rec.write_raw

    def boom(*a, **k):
        raise OSError("disk gone")
    rec.write_raw = boom
    offer(sub, frame(tick(T + 1), 1, T + 1))
    fr.pump()
    rec.write_raw = real
    fr.close()
    out = tr.replay_feed(rec.feed_dir, ["NQ"], run_id="r1")
    assert out["ended_by"] == "halted" and out["roots"]["NQ"]["continuity"] == "lossy"


def test_review_b1_control_a_clean_close_is_complete(tmp_path):
    rec = recorder(tmp_path)
    sub = Subscription("recorder")
    fr = tr.FeedRecorder(rec, sub)
    offer(sub, *session_events())
    fr.pump()
    fr.close()
    out = tr.replay_feed(rec.feed_dir, ["NQ"], run_id="r1")
    assert (out["ended_by"], out["truncated"]) == ("stop", False)


def test_review_b2_a_crashed_run_is_never_stitched_to_the_next(tmp_path):
    first = recorder(tmp_path, run_id="r1")
    sub = Subscription("recorder")
    fr = tr.FeedRecorder(first, sub)
    offer(sub, connecting(1, T), frame(tick(T), 1, T))
    fr.pump()
    first._fh.flush()
    first._fh.close()                  # crash: no disconnect, no stop
    first._lock.release()
    second = recorder(tmp_path, run_id="r2")
    sub2 = Subscription("recorder")
    fr2 = tr.FeedRecorder(second, sub2)
    offer(sub2, connecting(1, T + 100), frame(tick(T + 100), 1, T + 100))
    fr2.pump()
    fr2.close()
    out = tr.replay_feed(second.feed_dir, ["NQ"])          # every run
    assert out["ended_by"] == "stop" and out["counts"]["unrecorded_disconnects"] == 1
    [loss] = out["roots"]["NQ"]["losses"]
    assert (loss["kind"], loss["detail"], loss["from_ts_s"], loss["to_ts_s"]) == (
        "disconnect", "previous run ended without a clean stop", T, T + 100)
    assert loss["at_ns"] == T * S                          # the crashed run's last activity


def test_review_m1_a_gap_carries_its_recorded_cause_and_count(tmp_path):
    rec = recorder(tmp_path)
    sub = Subscription("recorder", maxlen=2)
    fr = tr.FeedRecorder(rec, sub)
    offer(sub, connecting(1, T), frame(tick(T), 1, T), frame(tick(T + 1), 1, T + 1),
          frame(tick(T + 2), 1, T + 2))
    fr.pump()
    offer(sub, frame(tick(T + 5), 1, T + 5))
    fr.pump()
    fr.close()
    out = tr.replay_feed(rec.feed_dir, ["NQ"], run_id="r1")
    assert out["counts"]["gap_backpressure"] == 1
    [loss] = out["roots"]["NQ"]["losses"]
    assert loss["detail"] == "recording gap: subscriber queue overflow (2 record(s))"


def test_review_m1_a_disk_halt_gap_is_told_apart(tmp_path):
    disk, clock = Disk(), Clock()
    rec = recorder(tmp_path, disk=disk, duration=clock, resume_every_ns=S)
    sub = Subscription("recorder")
    fr = tr.FeedRecorder(rec, sub)
    offer(sub, connecting(1, T), frame(tick(T), 1, T))
    fr.pump()
    disk.full = True
    offer(sub, frame(tick(T + 1), 1, T + 1))
    fr.pump()
    disk.full, clock.t = False, 2 * S
    offer(sub, frame(tick(T + 3), 1, T + 3))
    fr.pump()
    fr.close()
    out = tr.replay_feed(rec.feed_dir, ["NQ"], run_id="r1")
    assert out["counts"]["gap_recorder_halt"] == 1 and out["ended_by"] == "stop"
    assert "disk-guard or budget halt" in out["roots"]["NQ"]["losses"][0]["detail"]


def test_review_m2_a_halt_whose_stop_line_fails_does_not_raise(tmp_path):
    rec = recorder(tmp_path)
    sub = Subscription("recorder")
    fr = tr.FeedRecorder(rec, sub)

    def boom(*a, **k):
        raise OSError("disk gone")
    rec.write_raw = boom
    rec._finish = boom
    offer(sub, connecting(1, T), frame(tick(T), 1, T))
    fr.pump()
    fr.close()
    assert fr.status()["failure"] == "recording failed (OSError)"
    assert fr.status()["counts"]["halt_failed"] == 1


def test_a_verified_but_undecodable_record_is_a_reason(tmp_path, monkeypatch):
    rec = recorder(tmp_path)
    sub = Subscription("recorder")
    fr = tr.FeedRecorder(rec, sub)
    offer(sub, *session_events())
    fr.pump()
    fr.close()
    monkeypatch.setattr(tr, "iter_records", lambda *a, **k: iter([{"kind": "raw"}]))
    assert tr.replay_feed(rec.feed_dir, ["NQ"])["ok"] is False
