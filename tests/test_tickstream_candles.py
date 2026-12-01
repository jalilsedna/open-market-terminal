"""TickStream tick-built candles to the S3 closed-candle contract
(dataservices/tickstream_candles.py). Network-free and clock-free; records are built directly as
`providers.tickstream.canonical` TradeRecords."""
from __future__ import annotations

import ast
import os
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from dataservices import tickstream_candles as tc
from providers.tickstream.canonical import (
    EpochStatus,
    FeedMeta,
    Identity,
    TimeUnit,
    TradeRecord,
    VendorTime,
)

REPO = Path(__file__).resolve().parents[1]
#: Tuesday 2026-10-27 14:00:00 UTC = 09:00 CT, inside the CME trading day of the 27th.
T = int(datetime(2026, 10, 27, 14, 0, tzinfo=UTC).timestamp())


def rec(ts, price="21000", size="1", *, unit="s", contract="NQZ6", status="declared",
        reconfirmed=True, gen=1):
    ident = Identity("NQ", EpochStatus(status), contract=contract if status == "declared" else None,
                     epoch_since_s=T - 86_400 if status == "declared" else None,
                     confirmed_through_s=T, reconfirmed=reconfirmed if status == "declared" else None)
    meta = FeedMeta(identity=ident, event_at=VendorTime(ts, TimeUnit(unit)),
                    received_at_ns=None, connection_generation=gen)
    return TradeRecord(meta, Decimal(price), Decimal(size), None)


def us(ts_s, frac=0):
    return ts_s * 1_000_000 + frac


def candles(result):
    return [e["candle"] for e in result["candles"]]


# --- the live tape --------------------------------------------------------------------------------- #

def test_the_live_tape_never_closes_a_candle():
    r = tc.build_live_candles("NQ", [rec(T), rec(T + 30)], "1m", now_s=T + 3600)
    [c] = candles(r)
    assert (c.status, c.trades, c.contract) == ("ended_unproven", 2, "NQZ6")
    assert r["data_through_s"] is None and r["candles"][0]["usable"] is False
    assert tc.usable_candles(r) == []


def test_a_window_still_open_is_forming():
    r = tc.build_live_candles("NQ", [rec(T)], "1m", now_s=T + 30)
    assert candles(r)[0].status == "forming"


def test_prints_are_ordered_by_event_time_and_same_second_prints_keep_input_order():
    r = tc.build_live_candles("NQ", [rec(T + 10, "3"), rec(T, "1"), rec(T + 10, "4"), rec(T, "2")],
                              "1m", now_s=T + 3600)
    [c] = candles(r)
    assert (c.open, c.close, c.high, c.low) == (Decimal(1), Decimal(4), Decimal(4), Decimal(1))
    assert (c.first_ts_us, c.last_ts_us) == (us(T), us(T + 10))     # whole seconds × 1e6


def test_a_print_at_the_window_end_opens_the_next_window():
    r = tc.build_live_candles("NQ", [rec(T), rec(T + 60)], "1m", now_s=T + 3600)
    assert [c.start_s for c in candles(r)] == [T, T + 60]


def test_a_gap_has_no_candle_never_a_filled_one():
    r = tc.build_live_candles("NQ", [rec(T), rec(T + 180)], "1m", now_s=T + 3600)
    assert [c.start_s for c in candles(r)] == [T, T + 180]


def test_an_event_time_ahead_of_the_caller_is_rejected_with_no_tolerance():
    r = tc.build_live_candles("NQ", [rec(T), rec(T + 1)], "1m", now_s=T)
    assert r["rejected"] == {"future_event_time": 1} and candles(r)[0].trades == 1


def test_a_late_print_lands_in_its_own_window_by_event_time():
    r = tc.build_live_candles("NQ", [rec(T + 120, "5"), rec(T + 5, "9")], "1m", now_s=T + 3600)
    first = candles(r)[0]
    assert (first.start_s, first.close) == (T, Decimal(9))


def test_identical_live_prints_in_one_second_are_kept():
    r = tc.build_live_candles("NQ", [rec(T), rec(T)], "1m", now_s=T + 3600)
    assert candles(r)[0].trades == 2


# --- identity and rolls ---------------------------------------------------------------------------- #

def test_an_undeclared_print_names_no_contract():
    r = tc.build_live_candles("NQ", [rec(T, status="unknown")], "1m", now_s=T + 3600)
    c = candles(r)[0]
    assert (c.contract, c.status) == (None, "identity_unknown")


def test_two_contracts_in_one_window_are_roll_partial():
    r = tc.build_live_candles("NQ", [rec(T), rec(T + 30, contract="NQH7")], "1m", now_s=T + 3600)
    assert {c.status for c in candles(r)} == {"roll_partial"}
    assert {c.contract for c in candles(r)} == {"NQZ6", "NQH7"}


def test_a_roll_loss_window_is_never_settled_by_rest():
    roll = {"kind": "roll", "from_ts_s": T + 20, "to_ts_s": T + 40}
    r = tc.build_live_candles("NQ", [rec(T), rec(T + 50, contract="NQH7")], "1m", now_s=T + 3600,
                              loss_windows=[roll])
    assert {c.status for c in candles(r)} == {"roll_partial"}
    assert r["losses"] == [(T + 20, T + 40)]


# --- loss windows and reconciliation --------------------------------------------------------------- #

def test_an_unreconciled_loss_window_makes_its_candles_lossy():
    loss = {"kind": "disconnect", "from_ts_s": T + 10, "to_ts_s": T + 70}
    r = tc.build_live_candles("NQ", [rec(T), rec(T + 70), rec(T + 200)], "1m", now_s=T + 3600,
                              loss_windows=[loss])
    assert [c.status for c in candles(r)] == ["lossy", "lossy", "ended_unproven"]


def test_an_open_reconnect_window_reaches_every_later_candle():
    loss = {"kind": "disconnect", "from_ts_s": T + 10, "to_ts_s": None}
    r = tc.build_live_candles("NQ", [rec(T, gen=1), rec(T + 300, gen=2)], "1m", now_s=T + 3600,
                              loss_windows=[loss])
    assert [c.status for c in candles(r)] == ["lossy", "lossy"]
    assert [e["quality"] for e in r["candles"]] == [{"generation_1": 1, "prints_live": 1},
                                                    {"generation_2": 1, "prints_live": 1}]


def test_a_reconciled_window_replaces_the_live_prints_in_its_seconds():
    loss = {"kind": "disconnect", "reconcilable": True, "from_ts_s": T + 10, "to_ts_s": T + 20}
    rest = {"root": "NQ", "from_ts_s": T + 10, "to_ts_s": T + 20, "status": "reconciled",
            "records": [rec(us(T + 10, 1), "7", unit="us"), rec(us(T + 15, 5), "8", unit="us"),
                        rec(us(T + 20, 9), "9", unit="us")]}
    live = [rec(T + 5, "1"), rec(T + 10, "2"), rec(T + 20, "3"), rec(T + 30, "4")]
    r = tc.build_live_candles("NQ", live, "1m", now_s=T + 3600, loss_windows=[loss],
                              reconciliations=[rest])
    [c] = candles(r)
    assert c.status == "ended_unproven"                   # settled loss is not passed; live never closes
    assert c.trades == 5 and (c.open, c.close) == (Decimal(1), Decimal(4))
    assert r["rejected"] == {"live_replaced_by_rest": 2} and r["losses"] == []
    assert r["candles"][0]["quality"]["prints_rest"] == 3


def test_an_incomplete_reconciliation_settles_nothing():
    loss = {"kind": "silence", "reconcilable": True, "from_ts_s": T + 10, "to_ts_s": T + 20}
    rest = {"root": "NQ", "from_ts_s": T + 10, "to_ts_s": T + 20, "status": "incomplete",
            "records": [rec(us(T + 12), unit="us")]}
    r = tc.build_live_candles("NQ", [rec(T + 10)], "1m", now_s=T + 3600, loss_windows=[loss],
                              reconciliations=[rest])
    [c] = candles(r)
    assert (c.status, c.trades) == ("lossy", 1)


def test_overlapping_reconciliations_never_count_a_second_twice():
    a = {"root": "NQ", "from_ts_s": T, "to_ts_s": T + 10, "status": "reconciled",
         "records": [rec(us(T + 10, 1), unit="us")]}
    b = {"root": "NQ", "from_ts_s": T + 10, "to_ts_s": T + 20, "status": "reconciled",
         "records": [rec(us(T + 10, 1), unit="us"), rec(us(T + 20), unit="us")]}
    r = tc.build_live_candles("NQ", [], "1m", now_s=T + 3600, reconciliations=[a, b])
    assert candles(r)[0].trades == 2


# --- a REST-proven span ---------------------------------------------------------------------------- #

def span(lo, hi, recs, status="reconciled"):
    return {"root": "NQ", "from_ts_s": lo, "to_ts_s": hi, "status": status, "reason": "x",
            "records": recs}


def test_a_reconciled_span_closes_the_windows_inside_it_and_no_others():
    recs = [rec(us(t), unit="us") for t in (T + 30, T + 61, T + 119, T + 125)]
    r = tc.build_rest_span_candles("NQ", span(T + 30, T + 125, recs), "1m", now_s=T + 3600)
    statuses = [(c.start_s - T, c.status) for c in candles(r)]
    assert statuses == [(0, "lossy"), (60, "closed"), (120, "ended_unproven")]
    assert [c.start_s for c in tc.usable_candles(r)] == [T + 60]
    assert r["data_through_s"] == T + 126


def test_an_unreconciled_span_proves_nothing():
    r = tc.build_rest_span_candles("NQ", span(T, T + 200, [rec(us(T + 61), unit="us")],
                                              status="incomplete"), "1m", now_s=T + 3600)
    assert [c.status for c in candles(r)] == ["lossy"] and r["data_through_s"] is None


def test_rows_outside_the_span_are_counted_not_placed():
    r = tc.build_rest_span_candles("NQ", span(T + 60, T + 119, [rec(us(T + 30), unit="us"),
                                                                 rec(us(T + 61), unit="us")]),
                                   "1m", now_s=T + 3600)
    assert r["rejected"] == {"outside_span": 1} and len(candles(r)) == 1


def test_a_closed_candle_with_an_unconfirmed_declaration_is_not_usable():
    recs = [rec(us(T + 61), unit="us", reconfirmed=False)]
    r = tc.build_rest_span_candles("NQ", span(T + 60, T + 120, recs), "1m", now_s=T + 3600)
    [entry] = r["candles"]
    assert entry["candle"].status == "closed" and entry["usable"] is False
    assert entry["quality"]["declaration_not_reconfirmed"] == 1
    assert "not re-confirmed" in entry["why_not_usable"]


# --- the CME trading day ------------------------------------------------------------------------- #

def test_daily_candles_follow_the_cme_trading_day_and_reject_the_halt():
    eve = int(datetime(2026, 10, 27, 23, 30, tzinfo=UTC).timestamp())    # 18:30 CT
    after_midnight = int(datetime(2026, 10, 28, 0, 30, tzinfo=UTC).timestamp())
    halt = int(datetime(2026, 10, 27, 21, 30, tzinfo=UTC).timestamp())   # 16:30 CT
    r = tc.build_live_candles("NQ", [rec(eve), rec(after_midnight), rec(halt)], "1d",
                              now_s=after_midnight + 10)
    [c] = candles(r)
    assert c.trades == 2 and r["rejected"] == {"outside_session": 1}


# --- malformed input ------------------------------------------------------------------------------- #

def test_malformed_records_are_counted_never_silently_dropped():
    r = tc.build_live_candles("NQ", [object(), rec(T), rec(T, price="1", size="0")], "1m",
                              now_s=T + 3600)
    assert r["rejected"] == {"malformed_record": 1, "non_positive_size": 1}
    assert candles(r)[0].trades == 1 and r["candles"][0]["quality"]["prints_live"] == 1


def test_provenance_is_on_every_result():
    r = tc.build_live_candles("NQ", [rec(T)], "1m", now_s=T + 3600)
    assert (r["provider"], r["root"], r["source"], r["interval"]) == ("tickstream", "NQ",
                                                                      "tickstream_live", "1m")


# --- default OFF --------------------------------------------------------------------------------- #

def test_only_the_owner_bars_read_builds_tick_candles():
    """One consumer: the live forming candle of
    `services/tickstream_feed.verified_bars`, display only (`tests/test_tickstream_live_candle.py`)."""
    skip = {".venv", ".git", "node_modules", ".claude", "web", "tests", "__pycache__"}
    users = []
    for root, dirs, files in os.walk(REPO):
        dirs[:] = [d for d in dirs if d not in skip]
        for name in files:
            path = Path(root) / name
            rel = path.relative_to(REPO).as_posix()
            if not name.endswith(".py") or rel == "dataservices/tickstream_candles.py":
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
                if any(n == "dataservices.tickstream_candles"
                       or n.startswith("dataservices.tickstream_candles.")
                       or (n.startswith(".") and n.rstrip(".").endswith("tickstream_candles"))
                       for n in names):
                    users.append(rel)
    assert sorted(set(users)) == ["services/tickstream_feed.py"]


# --- review r1 regressions ----------------------------------------------------------------------- #

def test_review_b1_a_roll_in_the_same_hole_as_a_reconciled_disconnect_stays_a_loss():
    disc = {"kind": "disconnect", "reconcilable": True, "from_ts_s": T + 10, "to_ts_s": T + 20}
    roll = {"kind": "roll", "reconcilable": False, "from_ts_s": T + 10, "to_ts_s": T + 20}
    rest = {"root": "NQ", "from_ts_s": T + 10, "to_ts_s": T + 20, "status": "reconciled",
            "records": [rec(us(T + 15), unit="us")]}
    r = tc.build_live_candles("NQ", [rec(T)], "1m", now_s=T + 3600, loss_windows=[disc, roll],
                              reconciliations=[rest])
    assert r["losses"] == [(T + 10, T + 20)] and candles(r)[0].status == "lossy"
    control = tc.build_live_candles("NQ", [rec(T)], "1m", now_s=T + 3600, loss_windows=[disc],
                                    reconciliations=[rest])
    assert control["losses"] == [] and candles(control)[0].status == "ended_unproven"


def test_review_b1_the_reconcilable_kinds_match_the_feed_state():
    from dataservices.tickstream_state import RECONCILABLE_LOSSES
    assert tc.RECONCILABLE_KINDS == RECONCILABLE_LOSSES


def test_review_b2_a_rejected_print_in_a_proven_span_leaves_no_candle_usable():
    good = rec(us(T + 61), unit="us")
    bad = rec(us(T + 62), size="0", unit="us")
    r = tc.build_rest_span_candles("NQ", span(T + 60, T + 120, [good, bad]), "1m", now_s=T + 3600)
    [entry] = r["candles"]
    assert entry["candle"].status == "closed" and entry["usable"] is False
    assert "rejected" in entry["why_not_usable"] and tc.usable_candles(r) == []
    control = tc.build_rest_span_candles("NQ", span(T + 60, T + 120, [good]), "1m", now_s=T + 3600)
    assert control["candles"][0]["usable"] is True


def test_review_b2_a_row_outside_the_span_does_not_spoil_it():
    r = tc.build_rest_span_candles("NQ", span(T + 60, T + 120, [rec(us(T + 61), unit="us"),
                                                                 rec(us(T + 500), unit="us")]),
                                   "1m", now_s=T + 3600)
    assert r["rejected"] == {"outside_span": 1} and r["candles"][0]["usable"] is True


def test_a_malformed_record_in_a_span_leaves_no_candle_usable():
    r = tc.build_rest_span_candles("NQ", span(T + 60, T + 120, [rec(us(T + 61), unit="us"),
                                                                 object()]), "1m", now_s=T + 3600)
    assert tc.usable_candles(r) == []


def test_span_boundaries_a_window_starting_at_the_span_start_and_ending_at_its_last_second():
    inside = tc.build_rest_span_candles("NQ", span(T + 60, T + 119, [rec(us(T + 60), unit="us")]),
                                        "1m", now_s=T + 3600)
    assert candles(inside)[0].status == "closed"             # start == lo, end == hi + 1
    short = tc.build_rest_span_candles("NQ", span(T + 60, T + 118, [rec(us(T + 60), unit="us")]),
                                       "1m", now_s=T + 3600)
    assert candles(short)[0].status == "ended_unproven"      # hi + 1 == end - 1


def test_a_declared_print_without_a_reconfirmation_answer_is_not_confirmed():
    r = tc.build_rest_span_candles("NQ", span(T + 60, T + 120, [rec(us(T + 61), unit="us",
                                                                     reconfirmed=None)]),
                                   "1m", now_s=T + 3600)
    assert r["candles"][0]["usable"] is False


def test_two_contracts_inside_a_proven_span_are_never_usable():
    recs = [rec(us(T + 61), unit="us"), rec(us(T + 62), unit="us", contract="NQH7")]
    r = tc.build_rest_span_candles("NQ", span(T + 60, T + 120, recs), "1m", now_s=T + 3600)
    assert {c.status for c in candles(r)} == {"roll_partial"} and tc.usable_candles(r) == []


def test_a_future_rest_row_is_rejected_and_spoils_the_span():
    r = tc.build_rest_span_candles("NQ", span(T + 60, T + 120, [rec(us(T + 61), unit="us"),
                                                                 rec(us(T + 100), unit="us")]),
                                   "1m", now_s=T + 90)
    assert r["rejected"] == {"future_event_time": 1}


def test_reconciliations_not_applied_are_counted():
    other = {"root": "ES", "from_ts_s": T, "to_ts_s": T + 5, "status": "reconciled", "records": []}
    bad = {"root": "NQ", "from_ts_s": T + 5, "to_ts_s": T, "status": "reconciled", "records": []}
    failed = {"root": "NQ", "from_ts_s": T, "to_ts_s": T + 5, "status": "incomplete", "records": []}
    r = tc.build_live_candles("NQ", [rec(T + 1)], "1m", now_s=T + 3600,
                              reconciliations=[other, bad, failed])
    assert r["rejected"] == {"reconciliation_not_applied": 2, "unreadable_reconciliation": 1}
    assert candles(r)[0].trades == 1


def test_the_live_daily_path_is_never_usable():
    r = tc.build_live_candles("NQ", [rec(T)], "1d", now_s=T + 7 * 86_400)
    assert tc.usable_candles(r) == [] and candles(r)[0].status == "ended_unproven"
