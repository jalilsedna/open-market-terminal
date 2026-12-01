"""The raw TickStream tape history store. Network-free: a fake SDK call serves pages."""
from __future__ import annotations

import gzip
import json
from datetime import date

import pytest

from dataservices import tickstream_tape_history as th
from providers.tickstream.sdk_archive import ArchiveError

US = 1_000_000
WED = date(2026, 11, 18)          # a CME trading day with an exchange-reported aggressor
OLD = date(2025, 11, 18)          # a day in the inferred-side era


def _page(root, start_s, end_s, ticks, *, truncated=False, clamped=False, snapshot_until=None):
    return {"symbol": root, "start": start_s, "end": end_s, "count": len(ticks), "truncated": truncated,
            "history_clamped": clamped, "snapshot_until": snapshot_until, "ticks": ticks}


def _tick(ts_us, price=100.25, size=1, side="buy"):
    return {"ts": ts_us, "price": price, "size": size, "side": side}


class _Fake:
    """Serves a queue of answers per (root, day open). An answer is a page builder or an exception."""

    def __init__(self, answers):
        self.answers = {k: list(v) for k, v in answers.items()}
        self.calls: list[tuple] = []

    def __call__(self, client, root, start_s, end_s, *, limit):
        self.calls.append((root, start_s, end_s, limit))
        key = (root, th.session_window(_day_of(start_s))[0])
        answer = self.answers[key].pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer(root, start_s, end_s)


def _day_of(start_s):
    for d in (WED, OLD, date(2026, 11, 17), date(2026, 11, 16), date(2026, 11, 13)):
        lo, hi = th.session_window(d)
        if lo <= start_s < hi:
            return d
    raise AssertionError(f"no test day holds {start_s}")


def _run(tmp_path, fake, first, last, **kw):
    kw.setdefault("disk_usage", lambda p: (100 * 2**30, 10 * 2**30, 90 * 2**30))
    return th.run("NQ", first, last, apply=True, base_dir=tmp_path, sdk_client=object(), call=fake,
                  sleep=lambda s: None, **kw)


def _rows(tmp_path, day):
    return list(th.read_day(tmp_path, "NQ", day))


def test_two_pages_merge_the_repeated_second_and_keep_unknown_sides(tmp_path):
    lo, hi = th.session_window(WED)
    t0 = (lo + 60) * US
    p1 = [_tick(t0), _tick(t0 + 5, side="sell"), _tick(t0 + US + 1)]
    p2 = [_tick(t0 + US + 1), _tick(t0 + 2 * US, side="unknown")]   # repeats the held second
    fake = _Fake({("NQ", lo): [lambda r, s, e: _page(r, s, e, p1, truncated=True),
                               lambda r, s, e: _page(r, s, e, p2)]})
    summary = _run(tmp_path, fake, WED, WED)
    assert summary["ok"] is True and summary["stored_days"] == 1
    assert [c[1] for c in fake.calls] == [lo, lo + 61]          # the next page starts at the held second
    rows = _rows(tmp_path, WED)
    assert [r["ts_us"] for r in rows] == [t0, t0 + 5, t0 + US + 1, t0 + 2 * US]
    assert [r["side"] for r in rows] == ["B", "S", "B", ""]
    manifest = th.manifest(tmp_path, "NQ", WED)
    assert manifest["rows"] == 4 and manifest["pages"] == 2
    assert manifest["side_counts"] == {"buy": 2, "sell": 1, "unknown": 1}
    assert manifest["side_source"] == "exchange_aggressor"


def test_the_inferred_era_is_labelled(tmp_path):
    lo, _ = th.session_window(OLD)
    fake = _Fake({("NQ", lo): [lambda r, s, e: _page(r, s, e, [_tick((lo + 1) * US)])]})
    _run(tmp_path, fake, OLD, OLD)
    assert th.manifest(tmp_path, "NQ", OLD)["side_source"] == "inferred_quote_rule"


def test_rows_in_the_end_second_are_dropped_and_counted(tmp_path):
    lo, hi = th.session_window(WED)
    ticks = [_tick((hi - 1) * US), _tick(hi * US), _tick(hi * US + 900_000)]
    fake = _Fake({("NQ", lo): [lambda r, s, e: _page(r, s, e, ticks)]})
    _run(tmp_path, fake, WED, WED)
    assert [r["ts_us"] for r in _rows(tmp_path, WED)] == [(hi - 1) * US]
    assert th.manifest(tmp_path, "NQ", WED)["end_second_rows_dropped"] == 2


def test_a_row_back_across_a_second_is_kept_and_flagged(tmp_path):
    lo, _ = th.session_window(WED)
    t0 = (lo + 100) * US
    ticks = [_tick(t0), _tick(t0 + 3 * US), _tick(t0 + 1)]           # 3 s late, other second
    fake = _Fake({("NQ", lo): [lambda r, s, e: _page(r, s, e, ticks)]})
    _run(tmp_path, fake, WED, WED)
    assert [r["late"] for r in _rows(tmp_path, WED)] == [False, False, True]
    assert th.manifest(tmp_path, "NQ", WED)["late_cross_second_rows"] == 1


def test_the_walk_goes_back_and_stops_at_the_package_window(tmp_path):
    days = [WED, date(2026, 11, 17), date(2026, 11, 16)]
    answers = {}
    for d in days[:2]:
        lo, _ = th.session_window(d)
        answers[("NQ", lo)] = [lambda r, s, e: _page(r, s, e, [_tick((s + 10) * US)])]
    lo, _ = th.session_window(days[2])
    answers[("NQ", lo)] = [lambda r, s, e: _page(r, s, e, [], clamped=True)]
    fake = _Fake(answers)
    summary = _run(tmp_path, fake, date(2026, 11, 13), WED)
    assert summary["ok"] is True
    assert summary["window_edge"] == "2026-11-16" and summary["stop"] == "window_edge"
    assert summary["stored_days"] == 2
    assert len(fake.calls) == 3                                       # 2026-11-13 is never asked
    assert th.manifest(tmp_path, "NQ", date(2026, 11, 16)) is None


def test_a_stored_day_is_not_read_again(tmp_path):
    lo, _ = th.session_window(WED)
    fake = _Fake({("NQ", lo): [lambda r, s, e: _page(r, s, e, [_tick((lo + 1) * US)])]})
    _run(tmp_path, fake, WED, WED)
    again = _Fake({})
    summary = _run(tmp_path, again, WED, WED)
    assert again.calls == [] and summary["already_stored_days"] == 1


def test_no_data_is_no_prints_and_writes_nothing(tmp_path):
    lo, _ = th.session_window(WED)
    fake = _Fake({("NQ", lo): [ArchiveError("x", code="no_data", status=404)]})
    summary = _run(tmp_path, fake, WED, WED)
    assert summary["no_print_days"] == ["2026-11-18"] and summary["stored_days"] == 0
    assert th.manifest(tmp_path, "NQ", WED) is None


def test_a_network_failure_is_retried_then_stops_the_run(tmp_path):
    lo, _ = th.session_window(WED)
    net = ArchiveError("x", code="network_error")
    fake = _Fake({("NQ", lo): [net, lambda r, s, e: _page(r, s, e, [_tick((lo + 1) * US)])]})
    assert _run(tmp_path, fake, WED, WED)["stored_days"] == 1
    fake = _Fake({("NQ", lo): [net] * (th.RETRIES + 1)})
    summary = _run(tmp_path / "b", fake, WED, WED)
    assert summary["ok"] is False and summary["stop"] == "network_error"
    assert th.manifest(tmp_path / "b", "NQ", WED) is None


def test_an_auth_refusal_stops_the_run(tmp_path):
    lo, _ = th.session_window(WED)
    fake = _Fake({("NQ", lo): [ArchiveError("x", code="unauthorized", status=401)]})
    summary = _run(tmp_path, fake, WED, WED)
    assert summary["ok"] is False and summary["stop"] == "unauthorized"


def test_a_snapshot_limited_page_is_refused(tmp_path):
    lo, _ = th.session_window(WED)
    fake = _Fake({("NQ", lo): [lambda r, s, e: _page(r, s, e, [_tick((lo + 1) * US)], snapshot_until=lo)]})
    summary = _run(tmp_path, fake, WED, WED)
    assert summary["ok"] is False and summary["refused_days"] == {"2026-11-18": "archive_snapshot_until"}
    assert th.manifest(tmp_path, "NQ", WED) is None


def test_the_disk_reserve_stops_before_a_read(tmp_path):
    fake = _Fake({})
    summary = _run(tmp_path, fake, WED, WED, disk_usage=lambda p: (100 * 2**30, 95 * 2**30, 5 * 2**30))
    assert fake.calls == [] and summary["ok"] is False and summary["stop"] == "disk_reserve"


def test_plan_mode_sends_nothing(tmp_path):
    summary = th.run("NQ", OLD, WED, apply=False, base_dir=tmp_path, call=_Fake({}),
                     disk_usage=lambda p: (100, 10, 90))
    assert summary["apply"] is False and summary["planned_days"] == 262
    assert not any(tmp_path.iterdir())


def test_read_day_refuses_a_changed_file(tmp_path):
    lo, _ = th.session_window(WED)
    fake = _Fake({("NQ", lo): [lambda r, s, e: _page(r, s, e, [_tick((lo + 1) * US)])]})
    _run(tmp_path, fake, WED, WED)
    path = th.day_path(tmp_path, "NQ", WED)
    with gzip.open(path, "at", encoding="ascii") as fh:
        fh.write("1,1,1,B,\n")
    with pytest.raises(th.TapeRefused):
        _rows(tmp_path, WED)


def test_a_late_last_row_does_not_move_the_next_page_back(tmp_path):
    """Review P2-1: the next start is the newest second, so no row is read twice."""
    lo, _ = th.session_window(WED)
    t0 = (lo + 100) * US
    p1 = [_tick(t0), _tick(t0 + 20 * US), _tick(t0 + 1)]             # the last row is 20 s late
    p2 = [_tick(t0 + 20 * US), _tick(t0 + 21 * US)]
    fake = _Fake({("NQ", lo): [lambda r, s, e: _page(r, s, e, p1, truncated=True),
                               lambda r, s, e: _page(r, s, e, p2)]})
    _run(tmp_path, fake, WED, WED)
    assert fake.calls[1][1] == lo + 120
    assert [r["ts_us"] for r in _rows(tmp_path, WED)] == [t0, t0 + 20 * US, t0 + 1, t0 + 21 * US]


def test_a_truncated_page_that_reaches_the_end_second_completes_the_day(tmp_path):
    """Review P2-2: no request with start == end, no crash."""
    lo, hi = th.session_window(WED)
    ticks = [_tick((hi - 1) * US), _tick(hi * US)]
    fake = _Fake({("NQ", lo): [lambda r, s, e: _page(r, s, e, ticks, truncated=True)]})
    summary = _run(tmp_path, fake, WED, WED)
    assert summary["stored_days"] == 1 and len(fake.calls) == 1
    assert th.manifest(tmp_path, "NQ", WED)["end_second_rows_dropped"] == 1


def test_an_unreadable_row_refuses_the_day(tmp_path):
    """Review P2-4: a partial page is never stored as a whole day."""
    lo, _ = th.session_window(WED)
    bad = [_tick((lo + 1) * US), {"ts": "x", "price": 1, "size": 1, "side": "buy"}]
    fake = _Fake({("NQ", lo): [lambda r, s, e: _page(r, s, e, bad)]})
    summary = _run(tmp_path, fake, WED, WED)
    assert summary["ok"] is False and summary["refused_days"] == {"2026-11-18": "rows_rejected"}
    assert th.manifest(tmp_path, "NQ", WED) is None


def test_a_row_before_the_open_refuses_the_day(tmp_path):
    lo, _ = th.session_window(WED)
    fake = _Fake({("NQ", lo): [lambda r, s, e: _page(r, s, e, [_tick((lo - 5) * US)])]})
    assert _run(tmp_path, fake, WED, WED)["refused_days"] == {"2026-11-18": "row_outside_window"}


def test_no_data_after_rows_is_not_no_prints(tmp_path):
    lo, _ = th.session_window(WED)
    fake = _Fake({("NQ", lo): [lambda r, s, e: _page(r, s, e, [_tick((lo + 1) * US)], truncated=True),
                               ArchiveError("x", code="no_data", status=404)]})
    summary = _run(tmp_path, fake, WED, WED)
    assert summary["no_print_days"] == [] and summary["refused_days"] == {"2026-11-18": "no_data_mid_day"}


def test_a_stalled_page_refuses_the_day(tmp_path):
    lo, _ = th.session_window(WED)
    one = [_tick((lo + 1) * US)]
    fake = _Fake({("NQ", lo): [lambda r, s, e: _page(r, s, e, one, truncated=True),
                               lambda r, s, e: _page(r, s, e, one, truncated=True)]})
    assert _run(tmp_path, fake, WED, WED)["refused_days"] == {"2026-11-18": "page_stall"}


def test_a_403_stops_the_run(tmp_path):
    lo, _ = th.session_window(WED)
    fake = _Fake({("NQ", lo): [ArchiveError("x", code="plan_required", status=403)]})
    summary = _run(tmp_path, fake, WED, WED)
    assert summary["ok"] is False and summary["stop"] == "plan_required"


def test_partial_files_are_removed(tmp_path):
    """Review P2-3: a write failure stops the run and leaves no partial file. A stale one is swept."""
    stale = th.day_path(tmp_path, "NQ", date(2026, 11, 17)).with_name(".2026-11-17.csv.gz.old.tmp")
    stale.parent.mkdir(parents=True)
    stale.write_bytes(b"x")
    lo, _ = th.session_window(WED)

    def full_disk(*a, **k):
        raise OSError("disk full")

    fake = _Fake({("NQ", lo): [full_disk]})
    summary = _run(tmp_path, fake, WED, WED)
    assert summary["ok"] is False and summary["stop"] == "write_failed"
    assert list((tmp_path / "NQ").rglob("*.tmp")) == []


def test_a_damaged_manifest_means_not_stored(tmp_path):
    lo, _ = th.session_window(WED)
    fake = _Fake({("NQ", lo): [lambda r, s, e: _page(r, s, e, [_tick((lo + 1) * US)])]})
    _run(tmp_path, fake, WED, WED)
    th.day_path(tmp_path, "NQ", WED).with_suffix("").with_suffix(".json").write_text("{not json")
    assert th.manifest(tmp_path, "NQ", WED) is None
    assert th.run("NQ", WED, WED, apply=False, base_dir=tmp_path,
                  disk_usage=lambda p: (1, 1, 1))["already_stored_days"] == 0


def test_arguments_outside_the_store_are_refused(tmp_path):
    with pytest.raises(ValueError):
        th.run("NQ", date(2019, 1, 2), WED, apply=False, base_dir=tmp_path)
    with pytest.raises(ValueError):
        th.run("ZZ", WED, WED, apply=False, base_dir=tmp_path)
    with pytest.raises(ValueError):
        th.run("NQ", WED, OLD, apply=False, base_dir=tmp_path)


def test_the_run_summary_is_written(tmp_path):
    lo, _ = th.session_window(WED)
    fake = _Fake({("NQ", lo): [lambda r, s, e: _page(r, s, e, [_tick((lo + 1) * US)])]})
    summary = _run(tmp_path, fake, WED, WED)
    written = json.loads((tmp_path / "NQ" / "runs" / summary["summary_file"]).read_text())
    assert written["stored_days"] == 1 and "key" not in json.dumps(written).lower()
