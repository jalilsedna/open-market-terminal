"""The REST-only backfill of TickStream bars. Network-free: a real `BarStore`
in a temp dir; `/ticks` and `/symbols` are fake vendors answering the documented contract."""
from __future__ import annotations

import json
from decimal import Decimal

import pytest

from dataservices import tickstream_bars as tb

US = 1_000_000
#: 2026-10-28 20:00 UTC (15:00 CT) — inside the CME trading day, a 4h and a 5-minute boundary.
T = 1_793_217_600
assert T % 14_400 == 0
D = Decimal
SINCE = T - 30 * 86_400


def row(ts_s, price="21000.25", size=1, side="buy", us=500):
    return {"ts": ts_s * US + us, "price": float(price), "size": size, "side": side}


class Ticks:
    """`/ticks`: rows at or after `start` (in the given order), the first `limit`; `truncated` true while
    more rows remain."""

    def __init__(self, rows):
        self.rows = list(rows)
        self.starts = []

    def __call__(self, root, start_s, *, limit):
        assert root == "NQ"
        self.starts.append(start_s)
        first = next((i for i, r in enumerate(self.rows) if r["ts"] // US >= start_s), len(self.rows))
        page = self.rows[first:first + limit]
        return json.dumps({"ticks": page, "truncated": first + limit < len(self.rows)})


def symbols(since=SINCE, contract="NQZ6"):
    return lambda: json.dumps({"futures": [{"symbol": "NQ", "contract": contract, "contractSince": since}]})


@pytest.fixture
def store(tmp_path):
    return tb.BarStore(tmp_path / "bars.sqlite")


def verified(store, s):
    store.record("NQ", {"start_s": s, "end_s": s + 300, "status": "verified", "reason": "v", "decided_at_s": s},
                 [{"start_s": s, "contract": "NQZ6", "open": D(1), "high": D(1), "low": D(1), "close": D(1),
                   "volume": D(1), "trades": 1, "buy_volume": D(1), "sell_volume": D(0)}])


def run(store, ticks, *, now_s=T + 3600, **kw):
    return tb.backfill(store, "NQ", fetch=ticks, fetch_symbols=kw.pop("fetch_symbols", symbols()),
                       now_s=now_s, days=kw.pop("days", 1), **kw)


def spans(store, lo=T - 86_400, hi=T + 86_400):
    return {sp["start_s"]: sp for sp in store.spans("NQ", lo, hi)}


def test_missing_spans_before_the_verifier_are_filled_rest_only_and_decided_ones_are_never_touched(store):
    verified(store, T)                                        # the verifier's span: the store ends at T + 300
    rows = [row(T - 600 + 10, "21000"), row(T - 600 + 70, "21001", side="sell"), row(T - 300 + 5, "21002"),
            row(T + 10, "99999"), row(T + 400)]
    ticks = Ticks(rows)
    res = run(store, ticks, now_s=T + 1200, days=1)
    assert res["ok"] and res["contract"] == "NQZ6" and res["to_s"] == T + 300
    got = spans(store)
    assert got[T]["status"] == "verified"                     # first wins: never overwritten
    assert got[T - 600]["status"] == got[T - 300]["status"] == "rest_only"
    assert "NOT cross-verified" in got[T - 600]["reason"]
    bars = store.bars("NQ", T - 600, T)
    assert [(b["start_s"], b["open"], b["sell_volume"]) for b in bars] == [
        (T - 600, D("21000"), D(0)), (T - 540, D("21001"), D(1)), (T - 300, D("21002"), D(0))]
    assert store.bars("NQ", T, T + 300)[0]["open"] == D(1)   # the verified bar, not the REST row 99999


def test_a_window_with_a_rest_only_span_is_closed_rest_only_never_usable(store):
    for s in range(T, T + 14_400, 300):
        verified(store, s)
    for s in range(T - 14_400, T, 300):
        if s != T - 7_200:
            verified(store, s)
    rows = [row(T - 7_200 + 1), row(T - 6_900 + 1)]
    assert run(store, Ticks(rows), now_s=T + 14_500)["recorded"] == 1
    bars = tb.read_bars(store, "NQ", "4h", T - 14_400, T + 14_400, now_s=T + 14_500)
    assert [(b["status"], b["usable"], b["source"]) for b in bars] == [
        ("closed_rest_only", False, "tickstream-rest-only"), ("closed", True, "tickstream-verified")]
    assert "1 by REST only" in bars[0]["reason"]


def test_spans_before_the_declared_contract_took_effect_are_not_filled(store):
    verified(store, T)
    res = run(store, Ticks([row(T - 900 + 1), row(T - 600 + 1), row(T - 300 + 1), row(T + 1)]),
              fetch_symbols=symbols(since=T - 600))
    assert res["ok"] and res["from_s"] == T - 600
    assert sorted(s for s, sp in spans(store).items() if sp["status"] == "rest_only") == [T - 600, T - 300]


def test_a_swap_across_seconds_stops_and_keeps_what_was_covered_before_it(store):
    verified(store, T)
    rows = [row(T - 900 + 1), row(T - 600 + 2), row(T - 600 + 1), row(T + 1)]
    res = run(store, Ticks(rows))
    assert res["ok"] is False and res["reason"] == "a /ticks page went back across a second"
    assert [s for s, sp in spans(store).items() if sp["status"] == "rest_only"] == []


def test_a_swap_inside_one_second_is_kept_in_vendor_order_and_named(store):
    verified(store, T)
    rows = [row(T - 300 + 5, "28970.75", us=561_621), row(T - 300 + 5, "28970.5", us=560_996), row(T + 1)]
    res = run(store, Ticks(rows))
    assert res["ok"] and res["swaps_in_second"] == 1
    sp = spans(store)[T - 300]
    assert sp["status"] == "rest_only" and "1 print is out of order in one second" in sp["reason"]
    (bar,) = store.bars("NQ", T - 300, T)
    assert (bar["open"], bar["close"]) == (D("28970.75"), D("28970.5"))   # vendor order, never sorted


def test_paging_restarts_at_the_newest_second_and_jumps_over_decided_spans(store):
    verified(store, T - 600)
    verified(store, T)
    rows = [row(T - 900 + 1), row(T - 900 + 2), row(T - 900 + 2, us=900), row(T - 600 + 5), row(T - 300 + 1),
            row(T + 1)]
    ticks = Ticks(rows)
    res = run(store, ticks, limit=3)
    assert res["ok"] and spans(store)[T - 900]["status"] == spans(store)[T - 300]["status"] == "rest_only"
    assert ticks.starts[1:] == [T - 900 + 2, T - 300]           # the restart second, then a jump over T - 600
    assert store.bars("NQ", T - 900, T - 600)[0]["trades"] == 3  # the repeated rows were not counted twice


@pytest.mark.parametrize("make, reason", [
    (lambda s: None, "the verifier has decided no span yet"),
    (lambda s: verified(s, T), "days is 1..7"),
])
def test_a_backfill_it_cannot_place_refuses_before_any_read(store, make, reason):
    make(store)
    res = run(store, lambda *a, **k: pytest.fail("read"), days=8 if "days" in reason else 1)
    assert res["ok"] is False and res["reason"].startswith(reason)


def test_no_print_past_a_missing_span_leaves_it_missing(store):
    verified(store, T)
    res = run(store, Ticks([row(T - 300 + 1)]))
    assert res["ok"] is False and "no print past a missing span" in res["reason"]
    assert T - 300 not in spans(store)


def test_an_undeclared_contract_refuses(store):
    verified(store, T)
    res = run(store, lambda *a, **k: pytest.fail("read"),
              fetch_symbols=lambda: json.dumps({"futures": [{"symbol": "NQ", "contract": None}]}))
    assert res["ok"] is False and "unverified" in res["reason"]


# --- the two-read rule ------------------------------------------ #

def test_a_null_contract_since_fills_only_from_the_live_feeds_first_read(store):
    verified(store, T)
    ticks = Ticks([row(T - 600 + 5), row(T - 300 + 5), row(T + 10)])
    res = run(store, ticks, now_s=T + 1200, fetch_symbols=symbols(since=None), observed=("NQZ6", T - 300))
    assert res["ok"] and res["contract"] == "NQZ6" and res["from_s"] == T - 300 and res["recorded"] == 1
    got = spans(store)
    assert got[T - 300]["status"] == "rest_only" and T - 600 not in got
    assert store.newest_identity("NQ") == ("NQZ6", T - 300)


@pytest.mark.parametrize("observed", [None, ("NQH7", T - 300)])
def test_a_null_contract_since_refuses_without_the_same_observed_contract(store, observed):
    verified(store, T)
    res = run(store, lambda *a, **k: pytest.fail("read"), fetch_symbols=symbols(since=None), observed=observed)
    assert res["ok"] is False and res["recorded"] == 0
    assert ("unverified" if observed is None else "has not observed this contract") in res["reason"]


# --- the runtime's background runner ----------------------------------------------------------------- #

@pytest.fixture
def runtime(tmp_path, monkeypatch):
    from dataservices import tickstream_runtime as rt
    monkeypatch.setattr(tb, "default_path", lambda: tmp_path / "bars.sqlite")
    monkeypatch.setitem(rt._backfill, "running", False)
    monkeypatch.setitem(rt._backfill, "last", None)
    return rt


def test_the_runner_fills_in_the_background_and_reports_the_result(runtime, tmp_path):
    verified(tb.BarStore(tmp_path / "bars.sqlite"), T)
    out = runtime.backfill_start("NQ", 1, fetch=Ticks([row(T - 300 + 1), row(T + 1)]), fetch_symbols=symbols(),
                                 clock_s=lambda: T + 1200, wait=True)
    assert out["ok"] is True
    last = runtime.backfill_status()["last"]
    assert last["ok"] and last["recorded"] == 1 and runtime.backfill_status()["running"] is False


def test_the_runner_refuses_a_second_run(runtime, monkeypatch):
    monkeypatch.setitem(runtime._backfill, "running", True)
    assert runtime.backfill_start("NQ")["reason"] == "a backfill is already running"


def test_an_in_session_span_with_no_rest_print_stays_missing(store):
    """A hole in the vendor's history reads like a quiet market; from REST alone it is not proof."""
    verified(store, T)
    res = run(store, Ticks([row(T - 900 + 1), row(T + 1)]))
    assert res["ok"] and res["recorded"] == 1 and res["left_empty"] >= 2
    assert T - 600 not in spans(store) and T - 300 not in spans(store)


class _FailingStore(tb.BarStore):
    def record(self, root, span, bars):
        if span["status"] == "rest_only":
            raise OSError("disk full")
        return super().record(root, span, bars)


def test_a_store_write_failure_is_a_failure_even_on_the_last_span(tmp_path):
    """Review B1: a failed write was once reported `ok` when it hit the last missing span."""
    bad = _FailingStore(tmp_path / "bad.sqlite")
    verified(bad, T)
    res = run(bad, Ticks([row(T - 300 + 1), row(T + 1)]))
    assert res["ok"] is False and res["recorded"] == 0
    assert res["reason"].startswith("bar store write failed (OSError); 1 span(s) left missing")
    good = tb.BarStore(tmp_path / "good.sqlite")                 # the same read, no fault
    verified(good, T)
    assert run(good, Ticks([row(T - 300 + 1), row(T + 1)]))["recorded"] == 1


def test_the_page_cap_and_a_stall_stop_with_their_reasons(store):
    verified(store, T)
    capped = run(store, Ticks([row(T - 900 + i) for i in range(1, 5)] + [row(T + 1)]), limit=2, max_pages=2)
    assert capped["ok"] is False and capped["reason"].startswith("page cap (2) reached")
    stalled = run(store, Ticks([row(T - 300 + 1), row(T - 300 + 1, us=900), row(T + 1)]), limit=1)
    assert stalled["ok"] is False and stalled["reason"].startswith("a page added no new print")


def test_a_left_empty_span_keeps_its_window_unproven_and_nothing_at_or_after_the_store_end_is_written(store):
    for s in range(T, T + 14_400, 300):
        if s not in (T + 600, T + 900):
            verified(store, s)
    verified(store, T + 14_400)                                  # the store now ends at T + 14_700
    res = run(store, Ticks([row(T + 600 + 1), row(T + 14_400 + 1), row(T + 14_700 + 1)]), now_s=T + 15_000)
    assert res["ok"] and "span(s) with no REST print left missing" in res["reason"]
    assert spans(store)[T + 600]["status"] == "rest_only" and T + 900 not in spans(store)
    assert T + 14_700 not in spans(store)                        # the verifier's span: never written here
    (w,) = tb.read_bars(store, "NQ", "4h", T, T + 14_400, now_s=T + 15_000)
    assert (w["status"], w["usable"]) == ("ended_unproven", False)


def test_the_bars_route_counts_rest_only_windows_apart_from_usable_ones(store, tmp_path, monkeypatch):
    from services import tickstream_feed
    monkeypatch.setattr(tb, "default_path", lambda: tmp_path / "bars.sqlite")
    for s in range(T - 14_400, T + 14_400, 300):
        if s != T - 7_200:
            verified(store, s)
    run(store, Ticks([row(T - 7_200 + 1), row(T - 6_900 + 1)]), now_s=T + 14_500)
    out = tickstream_feed.verified_bars("NQ", "4h", 10, now_s=T + 14_500)
    assert out["ok"] and (out["usable"], out["rest_only"]) == (1, 1)


def test_the_runner_refuses_a_bad_day_count_before_starting(runtime):
    out = runtime.backfill_start("NQ", 8)
    assert out["ok"] is False and out["reason"] == "days is 1..7" and runtime.backfill_status()["running"] is False


def failed(store, s, reason):
    store.record("NQ", {"start_s": s, "end_s": s + 300, "status": "failed", "reason": reason, "decided_at_s": s}, [])


@pytest.mark.parametrize("gap", tb.REFILLABLE)
def test_a_span_failed_only_on_a_live_connection_gap_is_refilled_rest_only(store, gap):
    """A reconnect left the live side with no evidence (box: 4 spans of
    the 08:00Z window failed `disconnect`, the window was lossy and the plan read 0 bars). REST refills it;
    the reason keeps the live failure."""
    for s in range(T, T + 14_400, 300):
        if s != T + 600:
            verified(store, s)
    failed(store, T + 600, gap)
    res = run(store, Ticks([row(T + 600 + 1, "21005"), row(T + 900 + 1)]), now_s=T + 14_500,
              fetch_symbols=symbols(since=T))
    assert res["ok"] and (res["missing"], res["connection_gaps"], res["recorded"], res["refilled"]) == (0, 1, 0, 1)
    assert "1 failed span(s) refilled from REST only" in res["reason"]
    sp = spans(store)[T + 600]
    assert sp["status"] == "rest_only"
    assert f"after it failed ({gap})" in sp["reason"] and "NOT cross-verified" in sp["reason"]
    assert store.bars("NQ", T + 600, T + 900)[0]["open"] == D("21005")
    (bar,) = tb.read_bars(store, "NQ", "4h", T, T + 14_400, now_s=T + 14_500)
    assert (bar["status"], bar["usable"]) == ("closed_rest_only", False)


@pytest.mark.parametrize("reason", [
    "live and REST disagree in 1 second(s), first at 1793218201 (3 live vs 2 REST prints)",
    "a loss event during the span (ticks_lagged)",
    "a loss event during the span (silence)",
    "live prints of more than one contract epoch (a roll)",
    f"pending_exhausted: {tb.LIVE_DISCONNECT}",
])
def test_any_other_failed_span_is_never_refilled(store, reason):
    verified(store, T + 300)
    failed(store, T, reason)
    res = run(store, Ticks([row(T + 1), row(T + 301)]), now_s=T + 1200, fetch_symbols=symbols(since=T))
    assert res["ok"] and res["connection_gaps"] == 0 and res["refilled"] == 0
    assert spans(store)[T] == {"start_s": T, "end_s": T + 300, "status": "failed", "reason": reason, "contract": None}
    assert store.bars("NQ", T, T + 300) == []


def test_a_connection_gap_span_with_no_rest_print_stays_failed(store):
    verified(store, T + 300)
    failed(store, T, tb.LIVE_DISCONNECT)
    res = run(store, Ticks([row(T + 301)]), now_s=T + 1200, fetch_symbols=symbols(since=T))
    assert res["ok"] and res["refilled"] == 0 and res["left_empty"] == 1
    assert spans(store)[T]["status"] == "failed"


def test_refill_replaces_only_a_connection_gap_failure(store):
    verified(store, T)
    failed(store, T + 300, "a loss event during the span (ticks_lagged)")
    span = {"start_s": T, "end_s": T + 300, "status": "rest_only", "reason": "x", "decided_at_s": T}
    assert store.refill("NQ", span, []) is False                              # verified: untouched
    assert store.refill("NQ", {**span, "start_s": T + 300, "end_s": T + 600}, []) is False
    assert store.refill("NQ", {**span, "start_s": T + 600, "end_s": T + 900}, []) is False   # absent: no insert
    assert set(spans(store)) == {T, T + 300}
    with pytest.raises(ValueError):
        store.refill("NQ", {**span, "status": "verified"}, [])


def test_the_connection_gap_reasons_are_the_strings_the_runtime_stores():
    """The backfill matches stored reasons exactly: a reworded constant would silently stop refilling."""
    assert tb.CONNECTION_GAPS == (
        "the connection ended before the span was fully received (disconnect)",
        "no single connection covered the span",
        "the root was not measured realtime from the span start on this connection")


def test_the_old_rest_order_refusal_is_refillable_and_pinned():
    """Before 2026-10-30 the verifier refused any REST swap, also one inside one second (box: 2 spans of the
    08:00Z window failed so). Those spans hold no evidence against the data."""
    assert tb.REFILLABLE == (*tb.CONNECTION_GAPS, "rest: a /ticks page was out of ascending order")


def test_a_stored_rest_order_failure_is_not_refilled_over_a_swap_across_seconds(store):
    """The old reason also covers a real swap across seconds. The backfill reads REST again and stops."""
    verified(store, T + 300)
    failed(store, T, tb.REST_ORDER_REFUSED)
    back = Ticks([row(T + 2), row(T + 1), row(T + 301)])
    res = run(store, back, now_s=T + 1200, fetch_symbols=symbols(since=T))
    assert (res["ok"], res["reason"], res["refilled"]) == (False, "a /ticks page went back across a second", 0)
    assert spans(store)[T]["status"] == "failed" and spans(store)[T]["reason"] == tb.REST_ORDER_REFUSED
    assert store.bars("NQ", T, T + 300) == []
    same = Ticks([row(T + 1, us=900), row(T + 1, us=200), row(T + 301)])
    assert run(store, same, now_s=T + 1200, fetch_symbols=symbols(since=T))["refilled"] == 1
    assert spans(store)[T]["status"] == "rest_only"


# --- the scheduled backfill ------------------------------------------ #

def _auto(monkeypatch, roots=("NQ",)):
    # The switch `tickstream_auto_backfill` was removed: the schedule is always on.
    from dataservices import tickstream_runtime as rt
    return rt, rt.AutoBackfill(roots)


def test_the_scheduled_backfill_starts_once_five_minutes_after_each_4h_boundary(monkeypatch):
    rt, ab = _auto(monkeypatch)
    calls = []
    start = lambda root, days: calls.append((root, days)) or {"ok": True}  # noqa: E731
    t0 = T + 3600                                       # 01:00Z: the next run is 04:05Z
    ab.step(t0, start=start)
    assert calls == [] and ab.due_s == T + 4 * 3600 + 300
    ab.step(T + 4 * 3600 + 299, start=start)
    assert calls == []
    ab.step(T + 4 * 3600 + 300, start=start)
    assert calls == [("NQ", rt.AUTO_BACKFILL_DAYS)] and ab.due_s == T + 8 * 3600 + 300
    ab.step(T + 4 * 3600 + 305, start=start)             # once per boundary, never per verify step
    assert len(calls) == 1
    assert ab.status()["outcomes"] == {"started": 1} and ab.status()["last"]["root"] == "NQ"
    assert ab.status()["last"]["started"] is True and ab.status(active=False)["active"] is False


def test_a_busy_backfill_is_retried_and_roots_run_in_turn(monkeypatch):
    rt, ab = _auto(monkeypatch, roots=("NQ", "ES"))
    busy = {"on": True}
    calls = []

    def start(root, days):
        calls.append(root)
        return {"ok": False, "reason": rt.BACKFILL_BUSY} if busy["on"] else {"ok": True}
    ab.step(T + 299, start=start)                       # 00:04:59Z: due 00:05Z
    ab.step(T + 300, start=start)
    assert calls == ["NQ"] and ab.queue == ["NQ", "ES"]  # the owner's run: NQ waits, nothing dropped
    busy["on"] = False
    ab.step(T + 305, start=start)
    ab.step(T + 310, start=start)
    assert calls == ["NQ", "NQ", "ES"] and ab.queue == []


def test_a_refused_start_is_recorded_and_not_retried_in_a_loop(monkeypatch):
    _, ab = _auto(monkeypatch)
    calls = []
    start = lambda root, days: calls.append(root) or {  # noqa: E731
        "ok": False, "reason": "root must be a futures root code"}
    ab.step(T + 299, start=start)
    ab.step(T + 300, start=start)
    ab.step(T + 305, start=start)
    assert calls == ["NQ"] and ab.status()["outcomes"] == {"refused": 1}
    assert ab.status()["last"]["started"] is False
    assert "futures root code" in ab.status()["last"]["reason"]


def test_the_real_busy_refusal_is_retried_not_dropped(monkeypatch):
    """The scheduler matches `backfill_start`'s own busy reason: a reworded reason would drop the root."""
    rt, ab = _auto(monkeypatch, roots=("NQ", "ES"))
    monkeypatch.setitem(rt._backfill, "running", True)
    ab.step(T + 299)
    ab.step(T + 300)                                    # the real `backfill_start`, busy
    assert ab.queue == ["NQ", "ES"] and ab.status()["outcomes"] == {}
