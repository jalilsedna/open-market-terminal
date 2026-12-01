"""`dataservices/tickstream_daily.py`: the contract-scale daily futures series from the bar store,
the default daily source of the futures entry plan. Network-free: a real `BarStore` in a temp dir."""
from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

from dataservices import tickstream_bars as tb
from dataservices import tickstream_daily as td
from marketdata import candles

D = Decimal
MON, TUE, WED = date(2026, 10, 26), date(2026, 10, 27), date(2026, 10, 28)
#: A read time after every fixture day has closed (plus the live settle time).
NOW = candles.cme_day_window(WED)[1] + 86_400


@pytest.fixture
def store(tmp_path, monkeypatch):
    path = tmp_path / "bars.sqlite"
    monkeypatch.setattr(tb, "default_path", lambda: path)
    return tb.BarStore(path)


def _span(store, root, s, status="verified", *, contract="NQZ6", price="21000.25"):
    bars = [] if status not in ("verified", "rest_only") else [
        {"start_s": s + 60 * i, "contract": contract, "open": D(price) + i, "high": D(price) + i + 1,
         "low": D(price) + i - 1, "close": D(price) + i, "volume": D(2), "trades": 2, "buy_volume": D(1),
         "sell_volume": D(1)} for i in range(5)]
    store.record(root, {"start_s": s, "end_s": s + 300, "status": status, "reason": "x",
                        "decided_at_s": s + 400}, bars)


def fill_day(store, day, *, root="NQ", status="verified", contract="NQZ6", price="21000.25", stop_at=None,
             switch_at=None, second="NQH7"):
    """Every 5-minute span of the CME trading day `day`. `stop_at` leaves the spans from that offset (in
    spans) undecided; `switch_at` tags the spans from that offset with the `second` contract."""
    lo, hi = candles.cme_day_window(day)
    for i, s in enumerate(range(lo, hi, 300)):
        if stop_at is not None and i >= stop_at:
            break
        _span(store, root, s, status, contract=second if switch_at is not None and i >= switch_at else contract,
              price=price)


def test_a_closed_day_is_one_bar_with_its_contract_and_the_last_trade_as_close(store):
    fill_day(store, MON, price="21000")
    fill_day(store, TUE, price="21100")
    out = td.read_daily("NQ=F", MON, TUE, now_s=NOW)
    assert out["ok"] is True and out["omitted"] == [] and out["contracts"] == ["NQZ6"]
    assert [r["date"] for r in out["rows"]] == ["2026-10-26", "2026-10-27"]
    first = out["rows"][0]
    assert (first["open"], first["high"], first["low"], first["close"]) == (21000.0, 21005.0, 20999.0, 21004.0)
    assert first["volume"] == 2.0 * 5 * 276 and first["trades"] == 2 * 5 * 276
    assert first["contract"] == "NQZ6" and first["_provider"] == "tickstream-verified"
    assert first["_status"] == "closed" and first["_series"] == "vendor_continuous_front"
    assert first["_close_basis"] == "last_trade" and "_roll_before" not in first
    assert (out["series"], out["close_basis"]) == ("vendor_continuous_front", "last_trade")


def test_a_day_closed_by_the_archive_import_is_served_and_stamped_rest_only(store):
    fill_day(store, MON, status="rest_only")
    fill_day(store, TUE)
    out = td.read_daily("NQ", MON, TUE, now_s=NOW)
    assert [(r["_provider"], r["_status"]) for r in out["rows"]] == [
        ("tickstream-rest-only", "closed_rest_only"), ("tickstream-verified", "closed")]


def test_the_first_bar_of_a_new_contract_is_flagged_and_a_split_day_is_omitted(store):
    fill_day(store, MON, contract="NQZ6")
    fill_day(store, TUE, contract="NQZ6", switch_at=100)              # the roll falls inside Tuesday
    fill_day(store, WED, contract="NQH7")
    out = td.read_daily("NQ", MON, WED, now_s=NOW)
    assert [r["date"] for r in out["rows"]] == ["2026-10-26", "2026-10-28"]
    assert "_roll_before" not in out["rows"][0] and out["rows"][1]["_roll_before"] is True
    assert out["contracts"] == ["NQH7", "NQZ6"]
    assert out["omitted"] == [{"date": "2026-10-27", "status": "roll_partial",
                               "reason": "1-minute bars of more than one contract fall in this window"}]


def test_a_day_with_an_unverified_span_or_a_failed_one_is_omitted_and_named(store):
    fill_day(store, MON, stop_at=200)                                 # the last 76 spans undecided
    lo, hi = candles.cme_day_window(TUE)
    fill_day(store, TUE, stop_at=10)
    _span(store, "NQ", lo + 300 * 10, "failed")                       # one failed span inside Tuesday
    for s in range(lo + 300 * 11, hi, 300):
        _span(store, "NQ", s)
    fill_day(store, WED)
    out = td.read_daily("NQ", MON, WED, now_s=NOW)
    assert [r["date"] for r in out["rows"]] == ["2026-10-28"]
    assert [(o["date"], o["status"]) for o in out["omitted"]] == [
        ("2026-10-26", "ended_unproven"), ("2026-10-27", "lossy")]
    assert "76 in-session span(s) not verified" in out["omitted"][0]["reason"]


def _drop_minutes(store, root, starts):
    """Remove stored 1-minute bars: a verified span whose edge minute had no trade in the store."""
    with store._connect() as c:
        c.executemany("DELETE FROM bars_1m WHERE root=? AND start_s=?", [(root, s) for s in starts])


def test_a_day_with_no_stored_edge_minute_is_served_with_its_edge_gap(store):
    """A gap of 5 minutes or less at a session edge is admitted and
    marked. The open is then the first stored trade and the close the last one."""
    fill_day(store, MON, price="21000")
    fill_day(store, TUE, price="21100")
    lo, hi = candles.cme_day_window(MON)
    _drop_minutes(store, "NQ", [lo, lo + 60, lo + 120, hi - 60, hi - 120])
    out = td.read_daily("NQ", MON, TUE, now_s=NOW)
    assert [r["date"] for r in out["rows"]] == ["2026-10-26", "2026-10-27"]
    first, second = out["rows"]
    assert first["_edge_gap"] == {"open_min": 3, "close_min": 2, "bound_min": 5}
    assert first["open"] == 21003.0                                   # the first stored minute's open
    assert "_edge_gap" not in second


def test_a_day_with_more_than_five_edge_minutes_missing_is_omitted_and_named(store):
    fill_day(store, MON)
    fill_day(store, TUE)
    lo, hi = candles.cme_day_window(TUE)
    _drop_minutes(store, "NQ", [hi - 60 * k for k in range(1, 7)])    # the last 6 minutes
    out = td.read_daily("NQ", MON, TUE, now_s=NOW)
    assert [r["date"] for r in out["rows"]] == ["2026-10-26"]
    assert out["omitted"] == [{"date": "2026-10-27", "status": "edge_gap",
                               "reason": "the session edge has no stored minute for longer than 5 minutes "
                                         "(open 0 min, close 6 min)"}]


def test_a_day_with_a_span_refilled_after_a_loss_event_is_served_with_its_count(store):
    """The archive refilled the span, and the day says so."""
    fill_day(store, MON)
    lo, _ = candles.cme_day_window(MON)
    with store._connect() as c:
        c.execute("UPDATE spans SET status='rest_only', reason=? WHERE root='NQ' AND start_s=?",
                  (f"archive run x{tb.REFILLED_NOTE}{tb.UPSTREAM_LOSS}", lo + 600))
    (row,) = td.read_daily("NQ", MON, MON, now_s=NOW)["rows"]
    assert row["_upstream_gap"] == {"spans": 1} and row["_status"] == "closed_rest_only"


def _undecide(store, root, starts):
    """Remove stored spans: an in-session span with no stored decision (its minute bars stay)."""
    with store._connect() as c:
        c.executemany("DELETE FROM spans WHERE root=? AND start_s=?", [(root, s) for s in starts])


def test_a_day_with_six_or_fewer_undecided_spans_is_served_with_their_count(store):
    """1 to 6 undecided spans of 276 are served and marked."""
    fill_day(store, MON)
    lo, _ = candles.cme_day_window(MON)
    _undecide(store, "NQ", [lo + 300 * k for k in range(10, 16)])
    (row,) = td.read_daily("NQ", MON, MON, now_s=NOW)["rows"]
    assert row["_unproven_spans"] == {"spans": 6, "bound": 6} and row["_status"] == "ended_unproven"
    assert row["_provider"] == "tickstream-rest-only" and row["trades"] == 2 * 5 * 276


def test_a_day_with_seven_undecided_spans_is_omitted_and_named(store):
    fill_day(store, MON)
    lo, _ = candles.cme_day_window(MON)
    _undecide(store, "NQ", [lo + 300 * k for k in range(10, 17)])
    out = td.read_daily("NQ", MON, MON, now_s=NOW)
    assert out["rows"] == [] and out["omitted"][0]["status"] == "ended_unproven"
    assert "7 in-session span(s) not verified" in out["omitted"][0]["reason"]


def test_a_day_with_a_failed_span_and_one_undecided_span_stays_omitted(store):
    fill_day(store, MON)
    lo, _ = candles.cme_day_window(MON)
    _undecide(store, "NQ", [lo + 300 * 10])
    with store._connect() as c:
        c.execute("UPDATE spans SET status='failed' WHERE root='NQ' AND start_s=?", (lo + 300 * 20,))
    out = td.read_daily("NQ", MON, MON, now_s=NOW)
    assert out["rows"] == [] and out["omitted"][0]["status"] == "lossy"


def test_a_day_still_forming_is_omitted_not_served(store):
    fill_day(store, MON)
    lo, hi = candles.cme_day_window(MON)
    out = td.read_daily("NQ", MON, MON, now_s=hi - 3600)
    assert out["ok"] is False and out["rows"] == [] and out["omitted"][0]["status"] == "forming"
    assert out["reason"] == "no closed trading day of the root in the range: each day is listed in omitted"


def test_a_root_with_nothing_stored_answers_no_rows_and_says_so(store):
    fill_day(store, MON, root="NQ")
    out = td.read_daily("ES=F", MON, MON, now_s=NOW)
    assert out["ok"] is False and out["rows"] == [] and out["root"] == "ES"
    assert out["reason"] == "no closed trading day of the root in the range: each day is listed in omitted"
    assert [(o["date"], o["status"]) for o in out["omitted"]] == [("2026-10-26", "ended_unproven")]
    assert "276 in-session span(s) not verified" in out["omitted"][0]["reason"]


@pytest.mark.parametrize("symbol", ["GC=F", "6E", "6B=F", "QQQ", ""])
def test_a_root_the_owner_did_not_select_is_refused_typed(store, symbol):
    out = td.read_daily(symbol, MON, TUE, now_s=NOW)
    assert out["ok"] is False and out["rows"] == [] and "is not a TickStream daily root (NQ, ES)" in out["reason"]
    assert td.ROOTS == ("NQ", "ES")


def test_an_absent_store_an_empty_range_and_a_weekend_are_refused_typed(store, tmp_path):
    assert td.read_daily("NQ", MON, TUE, now_s=NOW, path=tmp_path / "missing.sqlite")["reason"] == (
        "the TickStream bar store does not exist on this box")
    assert td.read_daily("NQ", TUE, MON, now_s=NOW)["reason"] == "from is on or before to"
    assert td.read_daily("NQ", date(2026, 10, 24), date(2026, 10, 25), now_s=NOW)["reason"] == (
        "the range holds no CME trading day")


def test_a_store_fault_degrades_to_its_type_never_a_path(store, monkeypatch, tmp_path):
    fill_day(store, MON)

    def boom(*_a, **_k):
        raise OSError(f"database is locked: {tmp_path}")
    monkeypatch.setattr(tb, "read_snapshot", boom)
    out = td.read_daily("NQ", MON, MON, now_s=NOW)
    assert out["ok"] is False and out["reason"] == "the bar store read failed (OSError)"
    assert str(tmp_path) not in str(out)


def test_the_read_writes_nothing(store):
    fill_day(store, MON)
    before = store.counts("NQ")
    td.read_daily("NQ", MON, MON, now_s=NOW)
    assert store.counts("NQ") == before


def _repair(store, root, starts):
    """Replace the stored spans at `starts` with repaired spans (the real write path)."""
    items = [({"start_s": s, "end_s": s + 300, "status": "repaired", "reason": "databento-trades; repaired",
               "contract": "NQZ6", "contract_since_s": None, "live_prints": None, "rest_prints": 10,
               "decided_at_s": s + 400},
              [{"start_s": s + 60 * i, "contract": "NQZ6", "open": D(1), "high": D(1), "low": D(1), "close": D(1),
                "volume": D(2), "trades": 2, "buy_volume": D(1), "sell_volume": D(1)} for i in range(5)])
             for s in starts]
    expected = {s: next((sp["status"] for sp in store.spans(root, s, s + 300)), None) for s in starts}
    assert store.repair_batch(root, items, expected=expected)["written"] == list(starts)


def test_a_served_day_with_repaired_spans_carries_the_repaired_mark(store):
    fill_day(store, MON, status="rest_only")
    lo, _ = candles.cme_day_window(MON)
    _repair(store, "NQ", [lo + 300 * k for k in range(4, 7)])
    (row,) = td.read_daily("NQ", MON, MON, now_s=NOW)["rows"]
    assert row["_repaired"] == {"spans": 3} and row["_status"] == "closed_rest_only"


def test_a_served_verified_day_with_a_repaired_span_is_closed_and_marked(store):
    fill_day(store, MON)
    lo, _ = candles.cme_day_window(MON)
    with store._connect() as c:          # a verified span is never repaired: take its decision away first
        c.execute("DELETE FROM spans WHERE root='NQ' AND start_s=?", (lo + 300 * 9,))
    _repair(store, "NQ", [lo + 300 * 9])
    (row,) = td.read_daily("NQ", MON, MON, now_s=NOW)["rows"]
    assert row["_repaired"] == {"spans": 1} and row["_status"] == "closed"


def test_a_day_with_no_repaired_span_has_no_repaired_mark(store):
    fill_day(store, MON)
    (row,) = td.read_daily("NQ", MON, MON, now_s=NOW)["rows"]
    assert "_repaired" not in row


def test_a_repaired_span_that_was_a_loss_event_refill_is_not_an_upstream_gap(store):
    """The repair replaces the lost prints, so the day is marked repaired, not `_upstream_gap`. The
    repaired reason keeps the old reason text."""
    fill_day(store, MON)
    lo, _ = candles.cme_day_window(MON)
    with store._connect() as c:
        c.execute("UPDATE spans SET status='rest_only', reason=? WHERE root='NQ' AND start_s=?",
                  (f"archive run x{tb.REFILLED_NOTE}{tb.UPSTREAM_LOSS}", lo + 600))
    _repair(store, "NQ", [lo + 600])
    with store._connect() as c:
        c.execute("UPDATE spans SET reason=? WHERE root='NQ' AND start_s=?",
                  (f"databento-trades; repaired a rest_only span: archive run x{tb.REFILLED_NOTE}{tb.UPSTREAM_LOSS}",
                   lo + 600))
    (row,) = td.read_daily("NQ", MON, MON, now_s=NOW)["rows"]
    assert "_upstream_gap" not in row and row["_repaired"] == {"spans": 1}


def test_a_served_day_of_repaired_spans_only_names_databento_as_its_provider(store):
    lo, hi = candles.cme_day_window(MON)
    _repair(store, "NQ", list(range(lo, hi, 300)))
    (row,) = td.read_daily("NQ", MON, MON, now_s=NOW)["rows"]
    assert row["_status"] == "closed" and row["_provider"] == "databento-trades"


# --- no_trades spans: a holiday half day ------------------------------------------------- #

#: Thanksgiving 2026: NQ, ES and YM halted at 12:00 CT. The last stored minute is 11:59 CT (box 2026-11-26).
HALF = date(2026, 11, 26)
NOW_HALF = candles.cme_day_window(HALF)[1] + 86_400
#: The 5-minute spans of the half day before 12:00 CT (17:00 CT the evening before to 12:00 CT).
HALT_AT = 228


def _half_day(store, *, halt_at=HALT_AT, lead=0):
    """`lead` leading spans and the spans from `halt_at` on are `no_trades`, the rest verified."""
    lo, hi = candles.cme_day_window(HALF)
    for i, s in enumerate(range(lo, hi, 300)):
        _span(store, "NQ", s, "no_trades" if i < lead or i >= halt_at else "verified", price="21000")
    return lo, hi


def test_half_day_with_trailing_no_trades_is_served(store):
    lo, hi = _half_day(store)
    assert hi - lo == 300 * (HALT_AT + 48)
    out = td.read_daily("NQ", HALF, HALF, now_s=NOW_HALF)
    (row,) = out["rows"]
    assert out["omitted"] == [] and row["_status"] == "closed"
    assert row["_no_trade_spans"] == {"spans": 48} and "_edge_gap" not in row
    assert row["close"] == 21004.0                                    # the close of the 11:59 CT minute


def test_leading_no_trades_run_is_not_edge_gap(store):
    _half_day(store, halt_at=10_000, lead=6)                          # the first 30 minutes have no trade
    (row,) = td.read_daily("NQ", HALF, HALF, now_s=NOW_HALF)["rows"]
    assert "_edge_gap" not in row and row["_no_trade_spans"] == {"spans": 6}
    assert row["_status"] == "closed"


def test_all_no_trades_day_is_omitted_as_no_trades(store):
    _half_day(store, halt_at=0)
    out = td.read_daily("NQ", HALF, HALF, now_s=NOW_HALF)
    assert out["rows"] == [] and out["ok"] is False
    assert out["omitted"] == [{"date": "2026-11-26", "status": "no_trades",
                               "reason": "Databento shows no trade in any in-session span of the day"}]


def test_all_no_trades_day_sits_in_date_order_among_the_omitted(store):
    fill_day(store, date(2026, 11, 25), stop_at=200)                  # ended_unproven, omitted
    _half_day(store, halt_at=0)
    out = td.read_daily("NQ", date(2026, 11, 25), HALF, now_s=NOW_HALF)
    assert [(o["date"], o["status"]) for o in out["omitted"]] == [
        ("2026-11-25", "ended_unproven"), ("2026-11-26", "no_trades")]


def test_gap_inside_verified_edge_still_counts(store):
    _, hi = _half_day(store)
    halt = hi - 48 * 300
    _drop_minutes(store, "NQ", [halt - 60 * k for k in range(1, 11)])  # the stored minutes stop at 11:49 CT
    out = td.read_daily("NQ", HALF, HALF, now_s=NOW_HALF)
    assert out["rows"] == []
    assert out["omitted"] == [{"date": "2026-11-26", "status": "edge_gap",
                               "reason": "the session edge has no stored minute for longer than 5 minutes "
                                         "(open 0 min, close 10 min)"}]


def test_a_day_with_no_no_trades_span_has_no_mark(store):
    fill_day(store, MON)
    (row,) = td.read_daily("NQ", MON, MON, now_s=NOW)["rows"]
    assert "_no_trade_spans" not in row
