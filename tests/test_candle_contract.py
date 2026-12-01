"""Half-open UTC windows, the CME trading day and the closed-candle status.

Network-free and clock-free: every instant is built from a Chicago wall time, so DST and the
UTC-midnight cases are explicit.
"""
from __future__ import annotations

import ast
import os
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from marketdata import candles as mc
from marketdata import cme_hours
from services import session_clock

REPO = Path(__file__).resolve().parents[1]
CT = cme_hours.CT
US = 1_000_000


def ct(y, mo, d, h, mi=0, s=0) -> int:
    """UTC epoch seconds of a Chicago wall time."""
    return int(datetime(y, mo, d, h, mi, s, tzinfo=CT).timestamp())


def _utc(ts_s: int) -> datetime:
    return datetime.fromtimestamp(ts_s, UTC)


def p(ts_s, price="100", size="1", contract="NQZ6", us=0):
    return {"ts_us": ts_s * US + us, "price": Decimal(price), "size": Decimal(size), "contract": contract}


# --- one hours table ------------------------------------------------------------------------------ #

def test_the_session_clock_reads_the_same_hours_table():
    assert session_clock._WEEK_OPEN is cme_hours.WEEK_OPEN
    assert session_clock._WEEK_CLOSE is cme_hours.WEEK_CLOSE
    assert session_clock._CME_BREAK is cme_hours.CME_BREAK
    assert session_clock._CT is cme_hours.CT
    # the trading-day boundaries are the halt's edges and the week's open/close
    assert cme_hours.CME_BREAK == (cme_hours.WEEK_CLOSE[1], cme_hours.WEEK_OPEN[1])


# --- half-open windows ---------------------------------------------------------------------------- #

def test_a_print_at_the_window_end_belongs_to_the_next_window_only():
    start = 1_793_000_000 - 1_793_000_000 % 3600
    assert mc.utc_window(start, "1h") == (start, start + 3600)
    assert mc.utc_window(start + 3599, "1h") == (start, start + 3600)
    assert mc.utc_window(start + 3600, "1h") == (start + 3600, start + 7200)


def test_four_hour_windows_are_utc_epoch_aligned():
    t = int(datetime(2026, 10, 27, 13, 5, tzinfo=CT).timestamp())
    start, end = mc.utc_window(t, "4h")
    assert _utc(start).hour % 4 == 0 and end - start == 14_400


def test_unknown_interval_is_a_programming_error():
    with pytest.raises(ValueError):
        mc.build_candles("NQ", [], "2h", now_s=0, data_through_s=None)


# --- the CME trading day -------------------------------------------------------------------------- #

def test_the_evening_session_and_the_utc_midnight_fall_in_one_trading_day():
    before = ct(2026, 10, 27, 18, 30)                 # Tue 18:30 CT = 23:30 UTC (CDT)
    after = ct(2026, 10, 27, 19, 30)                  # Tue 19:30 CT = 00:30 UTC Wednesday
    assert _utc(before).day != _utc(after).day
    assert mc.cme_trading_day(before) == mc.cme_trading_day(after) == date(2026, 10, 28)
    out = mc.build_candles("NQ", [p(before), p(after, "101")], mc.DAILY,
                           now_s=ct(2026, 10, 28, 16, 1), data_through_s=ct(2026, 10, 28, 17, 0))
    (c,) = out["candles"]
    assert (c.trades, c.open, c.close, c.status) == (2, Decimal("100"), Decimal("101"), "closed")


def test_sunday_reopen_opens_mondays_day_and_the_weekend_and_halt_are_outside_every_day():
    assert mc.cme_trading_day(ct(2026, 11, 8, 17, 0)) == date(2026, 11, 9)      # Sunday reopen
    assert mc.cme_trading_day(ct(2026, 11, 8, 16, 59)) is None                  # Sunday before it
    assert mc.cme_trading_day(ct(2026, 11, 6, 16, 0)) is None                   # Friday close
    assert mc.cme_trading_day(ct(2026, 11, 6, 17, 30)) is None                  # Friday evening
    assert mc.cme_trading_day(ct(2026, 11, 7, 12, 0)) is None                   # Saturday
    assert mc.cme_trading_day(ct(2026, 11, 10, 16, 30)) is None                 # daily halt
    assert mc.cme_trading_day(ct(2026, 11, 10, 15, 59, 59)) == date(2026, 11, 10)
    assert mc.cme_day_window(date(2026, 11, 7)) is None
    out = mc.build_candles("NQ", [p(ct(2026, 11, 10, 16, 30)), p(ct(2026, 11, 7, 12, 0))],
                           mc.DAILY, now_s=ct(2026, 11, 12, 0), data_through_s=None)
    assert out == {"candles": [], "rejected": {"outside_session": 2}}           # counted, not folded


@pytest.mark.parametrize("day", [date(2026, 10, 30), date(2026, 11, 2), date(2026, 11, 3),
                                 date(2027, 3, 15), date(2027, 3, 16)])
def test_every_trading_day_is_17_00_to_16_00_chicago_and_23_hours_across_dst(day):
    """The DST switch is at 02:00 on a Sunday, never inside a 17:00→16:00 window."""
    start, end = mc.cme_day_window(day)
    assert end - start == 23 * 3600
    assert datetime.fromtimestamp(start, CT).time() == cme_hours.CME_BREAK[1]
    assert datetime.fromtimestamp(end, CT).time() == cme_hours.CME_BREAK[0]


def test_monday_runs_from_sunday_evening_and_dst_is_applied_in_chicago_time():
    start, end = mc.cme_day_window(date(2026, 11, 2))          # DST ended Sun 2026-11-01 02:00
    s, e = datetime.fromtimestamp(start, CT), datetime.fromtimestamp(end, CT)
    assert (s.date(), s.hour, e.date(), e.hour) == (date(2026, 11, 1), 17, date(2026, 11, 2), 16)
    assert end - start == 23 * 3600                             # both ends in CST
    start, end = mc.cme_day_window(date(2027, 3, 15))           # DST began Sun 2027-03-14 02:00
    assert end - start == 23 * 3600                             # both ends in CDT
    # the UTC offset of the window start differs across the change: the rule is Chicago time
    assert _utc(mc.cme_day_window(date(2026, 10, 30))[0]).hour == 22
    assert _utc(mc.cme_day_window(date(2026, 11, 3))[0]).hour == 23


# --- status ---------------------------------------------------------------------------------------- #

def test_an_open_1h_or_4h_candle_is_forming_and_never_usable():
    t = ct(2026, 10, 27, 9, 10)
    for interval in ("1h", "4h"):
        start, end = mc.utc_window(t, interval)
        out = mc.build_candles("NQ", [p(t)], interval, now_s=end - 1, data_through_s=end + 99)
        (c,) = out["candles"]
        assert c.status == "forming" and not c.usable and mc.closed_only(out["candles"]) == []


def test_an_ended_candle_is_closed_only_when_the_source_is_proven_past_its_end():
    t = ct(2026, 10, 27, 9, 10)
    start, end = mc.utc_window(t, "1h")
    late = mc.build_candles("NQ", [p(t)], "1h", now_s=end + 600, data_through_s=end - 1)
    assert late["candles"][0].status == "ended_unproven"            # clock alone proves nothing
    none = mc.build_candles("NQ", [p(t)], "1h", now_s=end + 600, data_through_s=None)
    assert none["candles"][0].status == "ended_unproven"
    ok = mc.build_candles("NQ", [p(t)], "1h", now_s=end, data_through_s=end)
    assert ok["candles"][0].status == "closed" and ok["candles"][0].usable


def test_a_holiday_reads_unproven_never_closed():
    """No holiday calendar exists: Thanksgiving 2026-11-26 has a window, no data proves it."""
    start, end = mc.cme_day_window(date(2026, 11, 26))
    status, reason = mc.candle_status(start, end, now_s=end + 86_400, data_through_s=start + 60)
    assert status == "ended_unproven" and "no holiday calendar" in reason


def test_an_overlapping_unreconciled_loss_window_makes_the_candle_lossy():
    t = ct(2026, 10, 27, 9, 10)
    start, end = mc.utc_window(t, "1h")
    kw = dict(now_s=end + 60, data_through_s=end + 60)
    assert mc.candle_status(start, end, losses=[(start - 100, start)], **kw)[0] == "lossy"   # touches start
    assert mc.candle_status(start, end, losses=[(end - 1, None)], **kw)[0] == "lossy"      # still open
    assert mc.candle_status(start, end, losses=[(None, start + 5)], **kw)[0] == "lossy"    # unknown start
    assert mc.candle_status(start, end, losses=[(end, end + 50)], **kw)[0] == "closed"     # next window
    assert mc.candle_status(start, end, losses=[(start - 100, start - 1)], **kw)[0] == "closed"


def test_a_roll_inside_a_window_makes_both_contracts_partial_and_neither_usable():
    t = ct(2026, 12, 18, 9, 10)
    start, end = mc.utc_window(t, "1h")
    out = mc.build_candles("NQ", [p(t, contract="NQZ6"), p(t + 60, contract="NQH7"),
                                  p(t + 3600, contract="NQH7")], "1h",
                           now_s=end + 7200, data_through_s=end + 7200)
    first, second, after = out["candles"]
    assert {first.contract, second.contract} == {"NQZ6", "NQH7"}
    assert first.status == second.status == "roll_partial"
    assert after.contract == "NQH7" and after.status == "closed" and after.start_s == end   # no gap
    assert sum(c.trades for c in out["candles"]) == 3                                       # no duplicate


def test_a_print_without_a_declared_contract_is_not_usable():
    t = ct(2026, 10, 27, 9, 10)
    _, end = mc.utc_window(t, "1h")
    (c,) = mc.build_candles("NQ", [p(t, contract=None)], "1h", now_s=end, data_through_s=end)["candles"]
    assert c.status == "identity_unknown" and not c.usable


def test_invalid_timestamps_floats_and_empty_sizes_are_rejected_and_counted():
    t = ct(2026, 10, 27, 9, 10)
    bad = [{"ts_us": "yesterday", "price": Decimal(1), "size": Decimal(1), "contract": "NQZ6"},
           {"ts_us": True, "price": Decimal(1), "size": Decimal(1), "contract": "NQZ6"},
           {"ts_us": t, "price": Decimal(1), "size": Decimal(1), "contract": "NQZ6"},     # seconds, not µs
           {"ts_us": t * US, "price": 1.5, "size": Decimal(1), "contract": "NQZ6"},
           {"ts_us": t * US, "price": Decimal("NaN"), "size": Decimal(1), "contract": "NQZ6"},
           {"ts_us": t * US, "price": Decimal(1), "size": Decimal(0), "contract": "NQZ6"}]
    out = mc.build_candles("NQ", bad, "1h", now_s=t + 9999, data_through_s=t + 9999)
    assert out == {"candles": [], "rejected": {"non_positive_size": 1, "not_decimal": 2, "unreadable_ts": 3}}


def test_ohlcv_follow_event_time_not_arrival_order():
    t = ct(2026, 10, 27, 9, 10)
    _, end = mc.utc_window(t, "1h")
    rows = [p(t + 30, "103", "2"), p(t, "100", "1"), p(t + 10, "99", "1"), p(t + 40, "101", "3")]
    (c,) = mc.build_candles("NQ", rows, "1h", now_s=end, data_through_s=end)["candles"]
    assert (c.open, c.high, c.low, c.close, c.volume, c.trades) == (
        Decimal("100"), Decimal("103"), Decimal("99"), Decimal("101"), Decimal("7"), 4)
    assert (c.first_ts_us, c.last_ts_us) == (t * US, (t + 40) * US)


def test_only_the_tick_candle_builder_uses_the_candle_contract():
    """Default OFF: the builder of closed candles (itself called by nothing, `tests/test_tickstream_candles.py`),
    the verified-bars store (`dataservices/tickstream_bars.py`, written while the feed runs), the archive import (`dataservices/tickstream_archive.py`, an operator
    CLI that imports whole CME trading days) and the daily series of the futures entry plan
    (`dataservices/tickstream_daily.py`) and the Databento
    daily futures import (`dataservices/databento_futures.py`, an operator CLI) and the Databento
    span repair (`dataservices/databento_span_repair.py`, an operator CLI and a daily box timer)
    are the users; consumers adopt them behind their own switch."""
    skip = {".venv", ".git", "node_modules", ".claude", "web", "tests", "__pycache__"}
    users = []
    for root, dirs, files in os.walk(REPO):
        dirs[:] = [d for d in dirs if d not in skip]
        for name in files:
            path = Path(root) / name
            rel = path.relative_to(REPO).as_posix()
            if not name.endswith(".py") or rel == "marketdata/candles.py":
                continue
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"), filename=rel)):
                names = []
                if isinstance(node, ast.Import):
                    names = [a.name for a in node.names]
                elif isinstance(node, ast.ImportFrom):
                    base = ("." * node.level) + (node.module or "")
                    names = [base] + [f"{base}.{a.name}" for a in node.names]
                elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                    names = [node.value]                       # importlib.import_module("…")
                if any(n == "marketdata.candles" or n.startswith("marketdata.candles.")
                       or (n.startswith(".") and n.rstrip(".").endswith("candles")) for n in names):
                    users.append(rel)
    assert sorted(users) == ["dataservices/databento_futures.py",
                             "dataservices/databento_span_repair.py",
                             "dataservices/tickstream_archive.py", "dataservices/tickstream_bars.py",
                             "dataservices/tickstream_candles.py", "dataservices/tickstream_daily.py"]


def test_a_tie_in_event_time_keeps_input_order_for_open_and_close():
    t = ct(2026, 10, 27, 9, 10)
    _, end = mc.utc_window(t, "1h")
    kw = dict(now_s=end, data_through_s=end)
    (c,) = mc.build_candles("NQ", [p(t, "100"), p(t, "105")], "1h", **kw)["candles"]
    assert (c.open, c.close) == (Decimal("100"), Decimal("105"))
    (c,) = mc.build_candles("NQ", [p(t, "105"), p(t, "100")], "1h", **kw)["candles"]
    assert (c.open, c.close) == (Decimal("105"), Decimal("100"))


def test_a_print_exactly_at_the_end_opens_the_next_candle():
    t = ct(2026, 10, 27, 9, 10)
    start, end = mc.utc_window(t, "1h")
    out = mc.build_candles("NQ", [p(start), p(end)], "1h", now_s=end + 7200, data_through_s=end + 7200)
    assert [(c.start_s, c.trades) for c in out["candles"]] == [(start, 1), (end, 1)]


def test_the_daily_end_is_half_open_at_16_00_ct():
    inside, at_end = ct(2026, 10, 27, 15, 59, 59), ct(2026, 10, 27, 16, 0, 0)
    out = mc.build_candles("NQ", [p(inside), p(at_end)], mc.DAILY,
                           now_s=ct(2026, 10, 28, 0), data_through_s=ct(2026, 10, 27, 17, 0))
    (c,) = out["candles"]
    assert c.trades == 1 and c.status == "closed" and out["rejected"] == {"outside_session": 1}


def test_bool_prices_and_sizes_are_not_decimals():
    t = ct(2026, 10, 27, 9, 10)
    rows = [{"ts_us": t * US, "price": True, "size": Decimal(1), "contract": "NQZ6"},
            {"ts_us": t * US, "price": Decimal(1), "size": False, "contract": "NQZ6"}]
    assert mc.build_candles("NQ", rows, "1h", now_s=t, data_through_s=None)["rejected"] == {"not_decimal": 2}


def test_an_unknown_and_a_declared_contract_in_one_window_are_both_partial():
    t = ct(2026, 10, 27, 9, 10)
    _, end = mc.utc_window(t, "1h")
    out = mc.build_candles("NQ", [p(t, contract=None), p(t + 5)], "1h", now_s=end, data_through_s=end)
    assert sorted(c.status for c in out["candles"]) == ["roll_partial", "roll_partial"]


def test_forming_wins_over_lossy_and_roll_partial():
    t = ct(2026, 10, 27, 9, 10)
    start, end = mc.utc_window(t, "1h")
    out = mc.build_candles("NQ", [p(t), p(t + 5, contract="NQH7")], "1h", now_s=end - 1,
                           data_through_s=end, losses=[(start, None)])
    assert [c.status for c in out["candles"]] == ["forming", "forming"]


def test_friday_last_candles_stay_unproven_through_the_weekend_until_a_later_print():
    """No print arrives between Friday 16:00 CT and the Sunday 17:00 CT reopen, so nothing proves
    Friday's last hour complete before then (fail closed); the reopen's first print does."""
    last = ct(2026, 11, 6, 15, 30)                              # Friday
    start, end = mc.utc_window(last, "1h")
    saturday = ct(2026, 11, 7, 12, 0)
    assert mc.candle_status(start, end, now_s=saturday, data_through_s=last)[0] == "ended_unproven"
    reopen_print = ct(2026, 11, 8, 17, 0, 3)
    assert mc.candle_status(start, end, now_s=reopen_print, data_through_s=reopen_print)[0] == "closed"


def test_daily_window_and_trading_day_agree_for_every_minute_of_a_week():
    start = ct(2026, 11, 8, 16, 0)                       # Sunday before the reopen
    for minute in range(0, 7 * 24 * 60, 7):
        ts = start + minute * 60
        day = mc.cme_trading_day(ts)
        if day is None:
            continue
        lo, hi = mc.cme_day_window(day)
        assert lo <= ts < hi, (ts, day)
