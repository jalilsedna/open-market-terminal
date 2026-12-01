"""Network-free tests for the raw recorder, recovery, retention, disk guard and replay.

Everything is written under pytest's `tmp_path`, with an injected clock and an injected disk
reading — no real disk-fullness, no network, no wall clock. Fixtures are SYNTHETIC and labelled.
"""
from __future__ import annotations

import gzip
import json
from collections import namedtuple
from datetime import date

import pytest

from marketdata.book import PriceLevelBook
from marketdata.lineage import Lineage, Mark
from marketdata.recorder import (
    CHUNK,
    MANIFEST,
    PART,
    TORN,
    DiskGuard,
    Recorder,
    RecorderBusy,
    apply_retention,
    decode_payload,
    dir_name,
    encode_payload,
    key_from_dir,
    plan_retention,
    read_manifest,
    recover,
    storage_report,
    tree_bytes,
)
from marketdata.replay import ChunkCorrupt, apply_raw, iter_records, replay
from marketdata.sequencer import Outcome, Sequencer
from marketdata.states import BookState, DataState
from marketdata.synthetic import SYNTHETIC_FUTURE, SyntheticRules, generate, normalize

Usage = namedtuple("Usage", "total used free")
ROOMY = Usage(total=1000 << 30, used=100 << 30, free=900 << 30)
DAY_NS = 86_400 * 10**9
T0 = 1_760_000_000 * 10**9          # 2025-10-09T08:53:20Z
SECRET = "s3cr3t-VALUE-9f"


class Clock:
    def __init__(self, start=T0):
        self.t = start

    def __call__(self):
        self.t += 1
        return self.t


def lineage(**kw):
    base = dict(source="synthetic", instrument_key=SYNTHETIC_FUTURE.key,
                data_state=DataState.SYNTHETIC, run_id="run1",
                subscription={"rows": 10, "api_token": SECRET})
    base.update(kw)
    return Lineage(**base)


def recorder(root, **kw):
    base = dict(disk_usage=lambda p: ROOMY, clock_ns=Clock())
    base.update(kw)
    return Recorder(root, lineage(), **base)


def feed_dir(root):
    return root / "synthetic" / dir_name(SYNTHETIC_FUTURE.key)


def live_trace(msgs, recv_ns, rec=None, **seq_kw):
    book = PriceLevelBook(SYNTHETIC_FUTURE)
    seq = Sequencer(book, SyntheticRules(), **seq_kw)
    out = []
    for m, t in zip(msgs, recv_ns, strict=True):
        if rec is not None:
            assert rec.write_raw(m, t)
        outcome = apply_raw(seq, normalize, m, recv_ns=t, data_state=DataState.SYNTHETIC)
        out.append((t, outcome, seq.state, book.digest()))
    return out


def replay_trace(root, **seq_kw):
    steps = replay(feed_dir(root), book=PriceLevelBook(SYNTHETIC_FUTURE), rules=SyntheticRules(),
                   normalize=normalize, sequencer_kwargs=seq_kw)
    return [(s.recv_ns, s.outcome, s.state, s.digest) for s in steps]


# --- paths and payloads --------------------------------------------------------------------

def test_directory_name_is_reversible_and_has_no_colon():
    key = "vendor:INDEX:index:^GSPC"
    assert ":" not in dir_name(key) and key_from_dir(dir_name(key)) == key
    assert dir_name(SYNTHETIC_FUTURE.key) == "synthetic%3ASYNTH%3Afuture%3ASYNZ6%3A2026-12"


def test_binary_payload_round_trips():
    assert decode_payload(json.loads(json.dumps(encode_payload(b"\x00\xff")))) == b"\x00\xff"
    assert encode_payload({"a": 1}) == {"a": 1}


# --- persistence / replay parity -----------------------------------------------------------

def test_replay_rebuilds_identical_book_states_across_rotations(tmp_path):
    msgs, _ = generate(600, seed=3)
    recv = [T0 + i * 1_000_000 for i in range(len(msgs))]
    with recorder(tmp_path, rotate_bytes=20_000) as rec:
        live = live_trace(msgs, recv, rec)
    chunks = [e for e in read_manifest(feed_dir(tmp_path) / "2025-10-09") if e["kind"] == "chunk"]
    assert len(chunks) > 3                               # rotation happened
    assert sum(e["kinds"].get("raw", 0) for e in chunks) == len(msgs)
    assert replay_trace(tmp_path) == live


def test_replay_labels_events_replay_and_header_keeps_the_recorded_state(tmp_path):
    msgs, _ = generate(5, seed=1)
    with recorder(tmp_path) as rec:
        for i, m in enumerate(msgs):
            rec.write_raw(m, T0 + i)
    seen = []

    def spy(raw, **kw):
        seen.append(kw["data_state"])
        return normalize(raw, **kw)

    list(replay(feed_dir(tmp_path), book=PriceLevelBook(SYNTHETIC_FUTURE),
                rules=SyntheticRules(), normalize=spy))
    assert seen == [DataState.REPLAY] * len(msgs)
    header = next(iter_records(feed_dir(tmp_path)))
    assert header["kind"] == "lineage" and header["data_state"] == "synthetic"


def test_a_disconnect_mark_resets_the_book_on_replay_as_it_did_live(tmp_path):
    """The live collector resets the book when a connection is lost and records a
    `disconnect` mark; replay must reset at that mark, or the two diverge until the next
    snapshot (replay would keep reading the pre-disconnect book)."""
    msgs, _ = generate(6, seed=4)
    with recorder(tmp_path) as rec:
        for i, m in enumerate(msgs[:4]):
            rec.write_raw(m, T0 + i)
        rec.write_mark(Mark.DISCONNECT, recv_ns=T0 + 4, reason="socket error")
        rec.write_raw(msgs[0], T0 + 5)                   # the next session's snapshot
    steps = replay_trace(tmp_path)
    assert [s[1] for s in steps] == [Outcome.SNAPSHOT_APPLIED, Outcome.APPLIED, Outcome.APPLIED,
                                     Outcome.APPLIED, Outcome.RESET, Outcome.SNAPSHOT_APPLIED]
    empty = PriceLevelBook(SYNTHETIC_FUTURE).digest()
    assert steps[4][0] == T0 + 4 and steps[4][2] is BookState.RESYNCING and steps[4][3] == empty


def test_a_start_mark_resets_the_book_so_a_crashed_run_replays_cleanly(tmp_path):
    """A run that died without a `disconnect` mark: the next run's `start` mark resets."""
    msgs, _ = generate(3, seed=6)
    with recorder(tmp_path) as rec:
        rec.write_mark(Mark.START, recv_ns=T0)
        for i, m in enumerate(msgs[:3]):
            rec.write_raw(m, T0 + 1 + i)
        rec.write_mark(Mark.START, recv_ns=T0 + 10)          # run 2, no disconnect before it
    steps = replay_trace(tmp_path)
    assert [s[1] for s in steps] == [Outcome.RESET, Outcome.SNAPSHOT_APPLIED, Outcome.APPLIED,
                                     Outcome.APPLIED, Outcome.RESET]
    assert steps[-1][2] is BookState.RESYNCING
    assert steps[-1][3] == PriceLevelBook(SYNTHETIC_FUTURE).digest()


def test_a_normalizer_may_skip_a_non_book_message(tmp_path):
    """A trade or BBO recorded in the same ordered stream is SKIPPED: book untouched, counted."""
    msgs, _ = generate(2, seed=5)
    with recorder(tmp_path) as rec:
        rec.write_raw(msgs[0], T0)
        rec.write_raw({"type": "trade", "p": "1"}, T0 + 1)
        rec.write_raw(msgs[1], T0 + 2)

    def norm(raw, **kw):
        return None if raw.get("type") == "trade" else normalize(raw, **kw)

    steps = list(replay(feed_dir(tmp_path), book=PriceLevelBook(SYNTHETIC_FUTURE),
                        rules=SyntheticRules(), normalize=norm))
    assert [s.outcome for s in steps] == [Outcome.SNAPSHOT_APPLIED, Outcome.SKIPPED,
                                          Outcome.APPLIED]
    assert steps[1].digest == steps[0].digest


def test_tampered_chunk_is_refused_never_used(tmp_path):
    with recorder(tmp_path) as rec:
        rec.write_raw({"type": "reset"}, T0)
    gz = next(feed_dir(tmp_path).rglob("*" + CHUNK))
    blob = bytearray(gz.read_bytes())
    blob[-1] ^= 0xFF
    gz.write_bytes(bytes(blob))
    with pytest.raises(ChunkCorrupt, match="sha256"):
        list(iter_records(feed_dir(tmp_path)))


def test_missing_chunk_is_refused(tmp_path):
    with recorder(tmp_path) as rec:
        rec.write_raw({"type": "reset"}, T0)
    next(feed_dir(tmp_path).rglob("*" + CHUNK)).unlink()
    with pytest.raises(ChunkCorrupt, match="missing"):
        list(iter_records(feed_dir(tmp_path)))


def test_utc_date_boundary_starts_a_new_directory(tmp_path):
    with recorder(tmp_path) as rec:
        rec.write_raw({"n": 1}, T0)
        rec.write_raw({"n": 2}, T0 + DAY_NS)
    assert sorted(p.name for p in feed_dir(tmp_path).iterdir() if p.is_dir()) == [
        "2025-10-09", "2025-10-10"]


def test_marks_are_recorded_in_order_and_sanitized(tmp_path):
    with recorder(tmp_path) as rec:
        rec.write_raw({"n": 1}, T0)
        rec.write_mark(Mark.GAP, recv_ns=T0 + 1, expected=101, got=103, api_key=SECRET)
        rec.write_raw({"n": 2}, T0 + 2)
    kinds = [(r["kind"], r.get("mark")) for r in iter_records(feed_dir(tmp_path))]
    assert kinds == [("lineage", None), ("raw", None), ("mark", "gap"), ("raw", None),
                     ("mark", "stop")]
    gap = [r for r in iter_records(feed_dir(tmp_path)) if r.get("mark") == "gap"][0]
    assert gap["detail"] == {"expected": 101, "got": 103, "api_key": "[redacted]"}


def test_no_secret_reaches_any_recorded_byte(tmp_path):
    with recorder(tmp_path) as rec:
        rec.write_mark(Mark.START, token=SECRET, note=f"Bearer {SECRET}")
        rec.write_raw({"n": 1}, T0)
    for p in tmp_path.rglob("*"):
        if p.is_file():
            data = p.read_bytes()
            text = gzip.decompress(data) if p.name.endswith(CHUNK) else data
            assert SECRET.encode() not in text, p.name


# --- crash recovery ------------------------------------------------------------------------

def crash(rec):
    """Simulate a process death: the bytes written so far stay, nothing is finalized."""
    rec._fh.flush()
    rec._fh.close()
    rec._fh = None
    rec._lock.release()             # the OS releases a dead process's lock


def part_of(root):
    return next(feed_dir(root).rglob("*" + PART))


def test_crash_with_torn_tail_keeps_every_byte(tmp_path):
    rec = recorder(tmp_path).open()
    for i in range(10):
        rec.write_raw({"n": i}, T0 + i)
    crash(rec)
    torn = b'{"kind":"raw","recv_ns":17600000'
    with open(part_of(tmp_path), "ab") as fh:
        fh.write(torn)
    rec2 = recorder(tmp_path).open()
    (chunk,) = [e for e in rec2.recovered if e.get("recovered")]
    (kept,) = [e for e in rec2.recovered if e["kind"] == "torn"]
    assert chunk["records"] == 11                       # lineage header + 10 raw
    assert kept["bytes"] == len(torn)
    assert (feed_dir(tmp_path) / "2025-10-09" / kept["file"]).read_bytes() == torn
    assert not list(feed_dir(tmp_path).rglob("*" + PART))
    raws = [r["payload"]["n"] for r in iter_records(feed_dir(tmp_path)) if r["kind"] == "raw"]
    assert raws == list(range(10))
    rec2.close()


def test_crash_after_rename_before_manifest_indexes_the_identical_gz(tmp_path):
    rec = recorder(tmp_path).open()
    rec.write_raw({"n": 1}, T0)
    crash(rec)
    part = part_of(tmp_path)
    gz = part.with_name(part.name[: -len(PART)] + CHUNK)
    gz.write_bytes(gzip.compress(part.read_bytes(), mtime=0))
    written = recover(feed_dir(tmp_path))
    assert [(e["file"], e.get("reindexed"), e.get("conflict")) for e in written] == [
        (gz.name, True, None)]
    assert not part.exists()


def test_crash_with_a_different_gz_never_overwrites_it(tmp_path):
    rec = recorder(tmp_path).open()
    rec.write_raw({"n": 1}, T0)
    crash(rec)
    part = part_of(tmp_path)
    gz = part.with_name(part.name[: -len(PART)] + CHUNK)
    other = gzip.compress(b'{"kind":"raw","recv_ns":1,"payload":"other"}\n', mtime=0)
    gz.write_bytes(other)
    written = recover(feed_dir(tmp_path))
    assert gz.read_bytes() == other                      # untouched
    files = {e["file"]: e for e in written}
    assert files[gz.name]["conflict"] is True
    r1 = part.name[: -len(PART)] + ".r1" + CHUNK
    assert files[r1]["conflict_with"] == gz.name and files[r1]["recovered"] is True


def test_leftover_tmp_is_discarded_and_part_recovered(tmp_path):
    rec = recorder(tmp_path).open()
    rec.write_raw({"n": 1}, T0)
    crash(rec)
    part = part_of(tmp_path)
    tmp = part.with_name(part.name[: -len(PART)] + CHUNK + ".tmp")
    tmp.write_bytes(b"partial gzip")
    recover(feed_dir(tmp_path))
    assert not tmp.exists() and not part.exists()
    assert [r["payload"] for r in iter_records(feed_dir(tmp_path)) if r["kind"] == "raw"] == [
        {"n": 1}]


def test_unindexed_gz_alone_is_reindexed(tmp_path):
    with recorder(tmp_path) as rec:
        rec.write_raw({"n": 1}, T0)
    day = feed_dir(tmp_path) / "2025-10-09"
    (day / MANIFEST).unlink()
    (entry,) = recover(feed_dir(tmp_path))
    assert entry["reindexed"] is True and entry["kinds"]["raw"] == 1


def test_restart_continues_in_new_chunk_names(tmp_path):
    with recorder(tmp_path) as rec:
        rec.write_raw({"n": 1}, T0)
    with recorder(tmp_path) as rec:
        rec.write_raw({"n": 2}, T0 + 1)
    names = sorted(e["file"] for e in read_manifest(feed_dir(tmp_path) / "2025-10-09"))
    assert names == ["run1-000001" + CHUNK, "run1-000002" + CHUNK]
    assert [r["payload"]["n"] for r in iter_records(feed_dir(tmp_path)) if r["kind"] == "raw"] \
        == [1, 2]


# --- retention ------------------------------------------------------------------------------

def test_retention_plans_old_chunks_deletes_only_in_delete_mode_with_tombstones(tmp_path):
    with recorder(tmp_path) as rec:
        rec.write_raw({"n": "old"}, T0)                          # 2025-10-09
        rec.write_raw({"n": "new"}, T0 + 40 * DAY_NS)            # 2025-11-18
    rec2 = recorder(tmp_path).open()
    rec2.write_raw({"n": "open"}, T0)                            # an open .part in the old day
    plan = plan_retention(tmp_path, today=date(2025, 11, 18), keep_days=30)
    assert [p.name for p in plan] == ["run1-000001" + CHUNK]
    old_day = feed_dir(tmp_path) / "2025-10-09"
    before = (old_day / MANIFEST).read_bytes()
    dry = apply_retention(plan, mode="dry-run")
    assert dry["deleted"] == 0 and plan[0].exists()
    done = apply_retention(plan, mode="delete", reason="retention 30d", clock_ns=lambda: 42)
    assert done["deleted"] == 1 and not plan[0].exists()
    after = (old_day / MANIFEST).read_bytes()
    assert after.startswith(before)                              # append-only
    tomb = json.loads(after[len(before):])
    assert (tomb["kind"], tomb["file"], tomb["deleted_ns"], tomb["reason"]) == (
        "deleted", "run1-000001" + CHUNK, 42, "retention 30d")
    assert list(old_day.glob("*" + PART))                        # the open chunk is untouched
    rec2.close()
    raws = [r["payload"]["n"] for r in iter_records(feed_dir(tmp_path)) if r["kind"] == "raw"]
    assert raws == ["open", "new"]


def test_retention_lists_torn_sidecars_too(tmp_path):
    rec = recorder(tmp_path).open()
    rec.write_raw({"n": 1}, T0)
    crash(rec)
    with open(part_of(tmp_path), "ab") as fh:
        fh.write(b"{torn")
    recover(feed_dir(tmp_path))
    plan = plan_retention(tmp_path, today=date(2026, 1, 1))
    assert sorted(p.suffix for p in plan) == [".gz", TORN]


def test_retention_refuses_a_bad_mode_and_keep_days():
    with pytest.raises(ValueError):
        apply_retention([], mode="purge")
    with pytest.raises(ValueError):
        plan_retention(".", today=date(2026, 1, 1), keep_days=0)


# --- disk guard -----------------------------------------------------------------------------

@pytest.mark.parametrize("usage,reason", [
    (Usage(total=100, used=841, free=159), "85%"),      # 84.1% rounds UP to 85, as df prints
    (Usage(total=2000 << 30, used=10 << 30, free=9 << 30), "GiB"),
])
def test_guard_stops_at_hostcares_critical_line(tmp_path, usage, reason):
    rec = recorder(tmp_path, disk_usage=lambda p: usage).open()
    assert rec.write_raw({"n": 1}, T0) is False
    assert reason in rec.halted
    assert rec.stats["dropped_halted"] == 1
    assert not list(tmp_path.rglob("*" + PART)) and not list(tmp_path.rglob("*" + CHUNK))


def test_guard_does_not_stop_at_hostcares_warning_line():
    warn = Usage(total=100, used=77, free=23 << 30)                 # the box today: 77 %
    assert DiskGuard().check(".", recorder_bytes=0, disk_usage=lambda p: warn) is None


def test_guard_trips_mid_stream_closes_cleanly_and_deletes_nothing(tmp_path):
    readings = iter([ROOMY, Usage(total=100, used=90, free=10)])
    rec = recorder(tmp_path, guard_every=3, disk_usage=lambda p: next(readings)).open()
    results = [rec.write_raw({"n": i}, T0 + i) for i in range(6)]
    assert results == [True, True, False, False, False, False]
    assert rec.halted == "disk used 90% >= 85%"
    records = list(iter_records(feed_dir(tmp_path)))
    assert [r["payload"]["n"] for r in records if r["kind"] == "raw"] == [0, 1]
    assert records[-1]["mark"] == "stop" and "halted: disk used 90%" in records[-1]["detail"][
        "reason"]


def test_guard_byte_budget(tmp_path):
    rec = recorder(tmp_path, guard_every=1, guard=DiskGuard(budget_bytes=1)).open()
    assert rec.write_raw({"n": 1}, T0) is True            # nothing recorded yet: under budget
    assert rec.write_raw({"n": 2}, T0 + 1) is False
    assert "budget" in rec.halted


def test_unreadable_disk_fails_closed(tmp_path):
    def boom(p):
        raise OSError("no")
    assert recorder(tmp_path, disk_usage=boom).open().write_raw({"n": 1}, T0) is False


# --- measured on the synthetic fixture (a FORMAT property, not market volume) ---------------

def test_bytes_per_record_on_the_synthetic_fixture(tmp_path):
    msgs, _ = generate(2000, seed=5)
    with recorder(tmp_path) as rec:
        for i, m in enumerate(msgs):
            rec.write_raw(m, T0 + i * 1000)
    (entry,) = [e for e in read_manifest(feed_dir(tmp_path) / "2025-10-09")
                if e["kind"] == "chunk"]
    per_record = entry["raw_bytes"] / entry["records"]
    assert 100 < per_record < 400, per_record
    assert entry["bytes"] < entry["raw_bytes"]


# --- PR B review follow-ups: single writer, manifest, faulty-stream parity, double crash -------

def test_a_second_writer_on_the_same_feed_is_refused_and_the_first_is_untouched(tmp_path):
    first = recorder(tmp_path).open()
    first.write_raw({"n": 1}, T0)
    with pytest.raises(RecorderBusy):
        recorder(tmp_path).open()
    first.write_raw({"n": 2}, T0 + 1)
    first.close()
    assert [r["payload"]["n"] for r in iter_records(feed_dir(tmp_path)) if r["kind"] == "raw"] \
        == [1, 2]
    with recorder(tmp_path) as again:                # released on close
        again.write_raw({"n": 3}, T0 + 2)


def test_a_torn_manifest_line_does_not_swallow_the_reindex(tmp_path):
    with recorder(tmp_path) as rec:
        rec.write_raw({"n": 1}, T0)
    manifest = feed_dir(tmp_path) / "2025-10-09" / MANIFEST
    manifest.write_bytes(manifest.read_bytes()[:25])          # crash mid-append: no newline
    (entry,) = recover(feed_dir(tmp_path))
    assert entry["reindexed"] is True
    assert [e["file"] for e in read_manifest(manifest.parent)] == [entry["file"]]
    assert [r["payload"] for r in iter_records(feed_dir(tmp_path)) if r["kind"] == "raw"] == [
        {"n": 1}]


def test_a_repeated_manifest_entry_replays_once(tmp_path):
    with recorder(tmp_path) as rec:
        rec.write_raw({"n": 1}, T0)
    manifest = feed_dir(tmp_path) / "2025-10-09" / MANIFEST
    manifest.write_bytes(manifest.read_bytes() * 2)
    assert [r["payload"] for r in iter_records(feed_dir(tmp_path)) if r["kind"] == "raw"] == [
        {"n": 1}]


def _faulty_stream():
    """Every sequencer path the synthetic venue can reach, in order (reorder window 1).

    Not reachable here: INTEGRITY_FAILED (a price-level book has no impossible row; an off-tick
    price is refused by the adapter, so it shows as MALFORMED)."""
    msgs, _ = generate(30, seed=2)
    snap0, d = msgs[0], msgs[1:]
    return [
        d[0],                                   # BUFFERED: before any snapshot
        snap0,                                  # SNAPSHOT_APPLIED; the buffered d[0] bridges it
        *d[1:5],                                # APPLIED
        d[4],                                   # DUPLICATE
        d[7],                                   # HELD (5 and 6 missing; window 1)
        d[8],                                   # GAP: window full
        d[9],                                   # BUFFERED: gapped, waiting for a snapshot
        {"type": "delta", "U": 1},              # MALFORMED
        {"type": "reset", "reason": "venue reset"},   # RESET
        snap0, d[0], d[1],                      # resync, APPLIED
        d[3],                                   # HELD
        d[2],                                   # APPLIED, and the held d[3] drains after it
        {**d[4], "cs": 1},                      # CHECKSUM_FAILED, while in sync
        {"type": "reset", "reason": "after checksum"},
        snap0, d[0],
    ]


def test_replay_parity_on_a_faulty_stream(tmp_path):
    stream = _faulty_stream()
    recv = [T0 + i for i in range(len(stream))]
    with recorder(tmp_path) as rec:
        live = live_trace(stream, recv, rec, reorder_window=1)
    outcomes = [o for _t, o, _s, _d in live]
    assert outcomes == [
        Outcome.BUFFERED, Outcome.SNAPSHOT_APPLIED, *[Outcome.APPLIED] * 4, Outcome.DUPLICATE,
        Outcome.HELD, Outcome.GAP, Outcome.BUFFERED, Outcome.MALFORMED, Outcome.RESET,
        Outcome.SNAPSHOT_APPLIED, Outcome.APPLIED, Outcome.APPLIED, Outcome.HELD, Outcome.APPLIED,
        Outcome.CHECKSUM_FAILED, Outcome.RESET, Outcome.SNAPSHOT_APPLIED, Outcome.APPLIED]
    assert replay_trace(tmp_path, reorder_window=1) == live


def test_parity_fails_when_a_recorded_message_is_missing(tmp_path):
    """Negative control: the comparison can fail. Record the stream minus one delta."""
    msgs, _ = generate(20, seed=4)
    recv = [T0 + i for i in range(len(msgs))]
    live = live_trace(msgs, recv)
    with recorder(tmp_path) as rec:
        for i, (m, t) in enumerate(zip(msgs, recv, strict=True)):
            if i != 7:
                rec.write_raw(m, t)
    assert replay_trace(tmp_path) != live[:7] + live[8:]


def test_a_conflict_is_never_replayed_silently(tmp_path):
    rec = recorder(tmp_path).open()
    rec.write_raw({"n": 1}, T0)
    crash(rec)
    part = part_of(tmp_path)
    gz = part.with_name(part.name[: -len(PART)] + CHUNK)
    gz.write_bytes(gzip.compress(b'{"kind":"raw","recv_ns":1,"payload":"other"}\n', mtime=0))
    recover(feed_dir(tmp_path))
    with pytest.raises(ChunkCorrupt, match="two versions"):
        list(iter_records(feed_dir(tmp_path)))
    payloads = [r["payload"] for r in iter_records(feed_dir(tmp_path), allow_conflicts=True)
                if r["kind"] == "raw"]
    assert sorted(map(str, payloads)) == ["other", "{'n': 1}"]


def test_a_corrupt_gz_beside_a_part_is_kept_and_the_part_closed_under_a_new_name(tmp_path):
    rec = recorder(tmp_path).open()
    rec.write_raw({"n": 1}, T0)
    crash(rec)
    part = part_of(tmp_path)
    stem = part.name[: -len(PART)]
    gz = part.with_name(stem + CHUNK)
    gz.write_bytes(b"not gzip")
    written = {e["file"]: e for e in recover(feed_dir(tmp_path))}
    assert gz.read_bytes() == b"not gzip"
    assert written[gz.name]["unreadable"] is True
    assert written[stem + ".r1" + CHUNK]["conflict_with"] == gz.name


def test_recovery_is_idempotent_across_a_second_crash(tmp_path):
    """A recovery that dies after closing `.r1` but before removing the `.part` must not make a
    `.r2` copy next time, and a torn tail is not kept twice."""
    rec = recorder(tmp_path).open()
    rec.write_raw({"n": 1}, T0)
    crash(rec)
    part = part_of(tmp_path)
    with open(part, "ab") as fh:
        fh.write(b'{"torn')
    gz = part.with_name(part.name[: -len(PART)] + CHUNK)
    gz.write_bytes(gzip.compress(b'{"kind":"raw","recv_ns":1,"payload":"other"}\n', mtime=0))
    saved = part.read_bytes()
    recover(feed_dir(tmp_path))
    part.write_bytes(saved)                           # as if the unlink never happened
    assert recover(feed_dir(tmp_path)) == []
    day = feed_dir(tmp_path) / "2025-10-09"
    assert sorted(p.name for p in day.iterdir()) == sorted(
        [MANIFEST, gz.name, part.name[: -len(PART)] + ".r1" + CHUNK,
         part.name[: -len(PART)] + TORN])


def test_an_empty_part_leaves_nothing_behind(tmp_path):
    day = feed_dir(tmp_path) / "2025-10-09"
    day.mkdir(parents=True)
    (day / ("x-000001" + PART)).write_bytes(b"")
    assert recover(feed_dir(tmp_path)) == []
    assert list(day.iterdir()) == []


def test_a_halted_recorder_keeps_the_lock_until_close(tmp_path):
    full = Usage(total=100, used=90, free=10)
    rec = recorder(tmp_path, disk_usage=lambda p: full).open()
    assert rec.write_raw({"n": 1}, T0) is False and rec.halted
    with pytest.raises(RecorderBusy):
        recorder(tmp_path).open()                    # no second writer on a full disk
    rec.close()
    recorder(tmp_path).open().close()


def test_a_failed_recovery_releases_the_lock(tmp_path, monkeypatch):
    import marketdata.recorder as recmod

    def boom(_feed_dir):
        raise OSError("disk error")

    monkeypatch.setattr(recmod, "recover", boom)
    with pytest.raises(OSError):
        recorder(tmp_path).open()
    monkeypatch.undo()
    recorder(tmp_path).open().close()


# --- storage report and close timing (what an observation measures) ------------------

def test_storage_report_counts_closed_chunks_per_utc_date_and_folds_tombstones(tmp_path):
    with recorder(tmp_path, rotate_bytes=1) as rec:              # one record per chunk
        rec.write_raw({"n": 1}, T0)
        rec.write_raw({"n": 2}, T0 + 5)
        rec.write_raw({"n": 3}, T0 + DAY_NS)
    day1 = feed_dir(tmp_path) / "2025-10-09"
    first = read_manifest(day1)[0]
    apply_retention([day1 / first["file"]], mode="delete", clock_ns=lambda: 1)
    rep = storage_report(feed_dir(tmp_path))
    by_day = rep["closed_by_utc_date"]
    assert sorted(by_day) == ["2025-10-09", "2025-10-10"]
    live1 = [e for e in read_manifest(day1) if e["kind"] == "chunk" and e["file"] != first["file"]]
    assert by_day["2025-10-09"]["chunks"] == len(live1) >= 1     # the deleted chunk is gone
    assert by_day["2025-10-09"]["bytes"] == sum(e["bytes"] for e in live1)
    assert by_day["2025-10-09"]["raw_bytes"] == sum(e["raw_bytes"] for e in live1)
    assert by_day["2025-10-09"]["records"] == sum(e["records"] for e in live1)
    assert by_day["2025-10-10"]["first_recv_ns"] <= T0 + DAY_NS <= by_day["2025-10-10"][
        "last_recv_ns"]
    on_disk = sum(f.stat().st_size for f in feed_dir(tmp_path).rglob("*") if f.is_file())
    assert rep["tree_bytes"] == on_disk
    assert str(tmp_path.name) not in json.dumps(rep)              # sizes and dates, never a path


def test_storage_report_of_a_feed_never_recorded_is_empty(tmp_path):
    assert storage_report(tmp_path / "absent") == {"tree_bytes": 0, "closed_by_utc_date": {}}


def test_a_chunk_close_reports_how_long_the_writer_was_blocked(tmp_path):
    class Steps:                         # the duration clock: each read advances 1 ns
        def __init__(self):
            self.t = T0

        def __call__(self):
            self.t += 1
            return self.t
    with recorder(tmp_path, duration_ns=Steps(), rotate_bytes=1) as rec:
        assert rec.open_chunk_bytes == 0
        rec.write_raw({"n": 1}, T0)
        assert rec.open_chunk_bytes > 0
        rec.write_raw({"n": 2}, T0)                              # rotates: one close timed
        assert rec.stats["chunks_closed"] == 1
        assert rec.stats["close_ns_max"] >= 1 and rec.stats["close_ns_total"] >= 1
    assert rec.open_chunk_bytes == 0


def test_a_file_vanishing_mid_walk_is_skipped_not_raised(tmp_path, monkeypatch):
    """The writer unlinks a `.part` while a status read walks the tree: skip it, never fail."""
    (tmp_path / "kept.jsonl.gz").write_bytes(b"x" * 7)

    class Gone:                       # listed, seen as a file, then unlinked before its stat
        def is_file(self):
            return True

        def stat(self):
            raise FileNotFoundError("gone.jsonl.part")
    gone = Gone()
    real = type(tmp_path).rglob
    monkeypatch.setattr(type(tmp_path), "rglob",
                        lambda self, pat: iter([gone, *real(self, pat)]))
    assert tree_bytes(tmp_path) == 7


# --- the chunk close does not stall the writer (box 2026-10-08) ---------------
# The box measured 12.7 s mean / 14.0 s max per 64 MiB close: the part was re-read, every line
# parsed twice and gzipped in one go on the live collector's socket thread. The chunk is now
# compressed and counted as it is written; a close only flushes and publishes.

def _mixed_records(rec, n=60):
    for i in range(n):
        if i % 3 == 0:
            rec.write_raw({"n": i, "side": "b"}, T0 + i)
        elif i % 3 == 1:
            rec.write_raw(b"\x00bin" + bytes([i]), T0 + i)
        else:
            rec.write_raw(f'{{"u":{i}}}', T0 + i)
        if i % 17 == 0:
            rec.write_mark(Mark.GAP, recv_ns=T0 + i, expected=i, got=i + 2)


def test_a_chunk_close_neither_rereads_reparses_nor_recompresses_the_part(tmp_path, monkeypatch):
    import marketdata.recorder as recmod

    def boom(*a, **k):
        raise AssertionError("the close re-did work the writes already did")
    with recorder(tmp_path, rotate_bytes=2_000) as rec:
        monkeypatch.setattr(recmod, "_split_complete", boom)
        monkeypatch.setattr(recmod, "_scan", boom)
        monkeypatch.setattr(recmod.gzip, "compress", boom)
        _mixed_records(rec)
        assert rec.stats["chunks_closed"] >= 3
        rec.close()
        monkeypatch.undo()
    assert rec.stats["close_readback"] == 0
    assert rec.stats["compress_ns_total"] >= 0


def test_a_streamed_chunk_matches_what_a_read_back_close_would_write(tmp_path):
    from marketdata.recorder import _scan
    with recorder(tmp_path, rotate_bytes=2_000) as rec:
        _mixed_records(rec)
    entries = [e for d in feed_dir(tmp_path).iterdir() if d.is_dir()
               for e in read_manifest(d) if e["kind"] == "chunk"]
    assert len(entries) == rec.stats["chunks_closed"] >= 3
    for e in entries:
        gz = next(feed_dir(tmp_path).rglob(e["file"])).read_bytes()
        raw = gzip.decompress(gz)
        lines = raw.split(b"\n")[:-1]
        assert e["bytes"] == len(gz) and e["raw_bytes"] == len(raw)
        scan = _scan(lines)
        assert {k: e.get(k) for k in scan} == scan
        assert json.loads(lines[0])["kind"] == "lineage"
    # Every record written is in a closed chunk, in order: the replay reads them all back.
    recs = [r for r in iter_records(feed_dir(tmp_path)) if r["kind"] == "raw"]
    assert [decode_payload(r["payload"]) for r in recs][:3] == [
        {"n": 0, "side": "b"}, b"\x00bin\x01", '{"u":2}']
    assert len(recs) == 60


def test_a_part_another_writer_touched_is_read_back_and_keeps_every_byte(tmp_path):
    rec = recorder(tmp_path).open()
    for i in range(5):
        rec.write_raw({"n": i}, T0 + i)
    rec._fh.flush()
    stray = b'{"kind":"raw","recv_ns":17600000'           # a torn line some other writer left
    with open(part_of(tmp_path), "ab") as fh:
        fh.write(stray)
    rec._close_chunk()                  # closed right after the stray bytes, as a rotation would
    rec.close()
    assert rec.stats["close_readback"] == 1
    day = feed_dir(tmp_path) / "2025-10-09"
    (chunk,) = [e for e in read_manifest(day) if e["kind"] == "chunk"]
    assert chunk["records"] == 1 + 5                      # the lineage header and five raw
    assert (day / chunk["torn_file"]).read_bytes() == stray


def test_the_streamed_counts_equal_scan_for_every_kind_of_receipt_stamp():
    from marketdata.recorder import _line, _scan, _StreamedChunk
    recs = [{"kind": "lineage", "opened_ns": 5},                  # no recv_ns at all
            {"kind": "raw", "recv_ns": True, "payload": 1},       # bool: never a stamp
            {"kind": "raw", "recv_ns": 1, "payload": 2},          # int: the control
            {"kind": "raw", "recv_ns": 1.5, "payload": 3},        # float: never a stamp
            {"kind": "raw", "recv_ns": "x", "payload": 4},        # str: never a stamp
            {"kind": "mark", "mark": "stop", "detail": {}},       # a mark without recv_ns
            {"kind": "raw", "recv_ns": 9, "payload": 5},
            {"kind": "mark", "mark": "start", "local_ns": 10, "detail": {"resumed_after": "r"}},
            {"kind": "mark", "mark": "stop", "local_ns": 11, "detail": {"reason": "halted: r"}}]
    s = _StreamedChunk()
    for r in recs:
        s.add(_line(r), r)
    assert s.scan() == _scan([_line(r)[:-1] for r in recs])
    assert (s.scan()["first_recv_ns"], s.scan()["last_recv_ns"]) == (1, 9)
    assert s.scan()["stops"] == [{"at_ns": None, "reason": None},             # the bare stop mark
                                 {"at_ns": 11, "reason": "halted: r"}]
    assert s.scan()["resumes"] == [{"at_ns": 10, "after": "r"}]
    only_bad = _StreamedChunk()
    only_bad.add(_line(recs[1]), recs[1])
    assert only_bad.scan()["first_recv_ns"] is None is only_bad.scan()["last_recv_ns"]


class _FailingWrites:
    """Wraps the open chunk's file: the next write lands `keep` bytes, then raises."""

    def __init__(self, fh, keep):
        self.fh, self.keep, self.armed = fh, keep, True

    def write(self, data):
        if self.armed:
            self.armed = False
            self.fh.write(data[: self.keep])
            raise OSError("disk full")
        return self.fh.write(data)

    def __getattr__(self, name):
        return getattr(self.fh, name)


@pytest.mark.parametrize("keep, readback", [(9, 1), (0, 0)])
def test_a_write_that_fails_part_way_is_closed_by_read_back(tmp_path, keep, readback):
    rec = recorder(tmp_path).open()
    for i in range(3):
        rec.write_raw({"n": i}, T0 + i)
    rec._fh = _FailingWrites(rec._fh, keep)
    with pytest.raises(OSError):
        rec.write_raw({"n": 99}, T0 + 3)
    rec._close_chunk()
    rec.close()
    assert rec.stats["close_readback"] == readback
    day = feed_dir(tmp_path) / "2025-10-09"
    (chunk,) = [e for e in read_manifest(day) if e["kind"] == "chunk"]
    assert chunk["records"] == 1 + 3                      # the header and the three whole lines
    torn = [e for e in read_manifest(day) if e.get("torn_file")]
    assert len(torn) == readback                          # the partial bytes are kept, never lost


# --- a guard halt resumes once the disk recovers (box 2026-10-08/09) ----------
# Two deploy builds dipped the disk under hostcare's 10 GiB line for minutes; each guard halt then
# lasted the whole run, and every restart halted again, so 9.6 h went unrecorded.

FULL = Usage(total=1000 << 30, used=950 << 30, free=50 << 30)


class Mono:
    """The recorder's monotonic clock, moved by hand."""

    def __init__(self):
        self.t = 0

    def __call__(self):
        return self.t


def _write_until_halted(rec, start=0):
    for i in range(start, start + 50):
        if not rec.write_raw({"n": i}, T0 + i):
            return i
    raise AssertionError("the guard never halted")


def test_a_guard_halt_resumes_once_the_disk_recovers_and_the_manifest_keeps_both(tmp_path):
    disk, mono = {"u": ROOMY}, Mono()
    with recorder(tmp_path, disk_usage=lambda p: disk["u"], guard_every=3, duration_ns=mono,
                  resume_every_ns=10) as rec:
        rec.write_raw({"n": -1}, T0)
        disk["u"] = FULL
        n = _write_until_halted(rec)
        assert rec.halted.startswith("disk used 95%")
        assert not rec.try_resume()                 # not yet due: the guard is not re-read
        mono.t += 10
        assert not rec.try_resume()                 # due, but the disk is still critical
        disk["u"] = ROOMY
        assert not rec.try_resume()                 # the next re-read is 10 ns away
        mono.t += 10
        assert rec.try_resume() and rec.halted is None
        assert rec.stats["halts"] == 1 and rec.stats["resumes"] == 1
        assert rec.write_mark(Mark.START, recv_ns=T0 + n, resumed_after="disk used 95% >= 85%")
        assert rec.write_raw({"n": n}, T0 + n)
    day = storage_report(feed_dir(tmp_path))["closed_by_utc_date"]["2025-10-09"]
    assert [x["reason"] for x in day["stops"]] == ["halted: disk used 95% >= 85%", "close"]
    assert [x["after"] for x in day["resumes"]] == ["disk used 95% >= 85%"]
    assert all(isinstance(x["at_ns"], int) for x in day["stops"] + day["resumes"])


def test_a_guard_halt_at_a_chunk_rotation_resumes_too(tmp_path):
    disk, mono = {"u": ROOMY}, Mono()
    with recorder(tmp_path, disk_usage=lambda p: disk["u"], rotate_bytes=1, duration_ns=mono,
                  resume_every_ns=5) as rec:
        rec.write_raw({"n": 0}, T0)
        disk["u"] = FULL
        assert not rec.write_raw({"n": 1}, T0 + 1)  # the next chunk is refused at its open
        assert rec.halted and rec.stats["halts"] == 1
        disk["u"], mono.t = ROOMY, 5
        assert rec.try_resume() and rec.write_raw({"n": 2}, T0 + 2)


def test_a_halt_by_a_caller_or_with_resume_off_never_resumes(tmp_path):
    mono = Mono()
    with recorder(tmp_path, duration_ns=mono, resume_every_ns=1) as rec:
        rec.write_raw({"n": 0}, T0)
        rec.halt("operator")
        mono.t += 100
        assert not rec.try_resume() and rec.halted == "operator"
    with recorder(tmp_path / "off", disk_usage=lambda p: FULL, duration_ns=mono,
                  resume_every_ns=None) as rec:
        assert not rec.write_raw({"n": 0}, T0)
        mono.t += 10**12
        assert not rec.try_resume() and rec.halted
    with pytest.raises(ValueError):
        recorder(tmp_path / "bad", resume_every_ns=0)
