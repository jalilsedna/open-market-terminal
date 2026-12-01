"""`dataservices/futures_daily_joined.py`: the stored Databento history, then the stored TickStream
days, back-adjusted at each measured TickStream roll. Network-free: one temp `futures_daily.db`."""
from __future__ import annotations

from contextlib import closing
from datetime import UTC, date, datetime, timedelta

import pytest

from dataservices import databento_futures as dbf
from dataservices import futures_daily_joined as fdj
from dataservices import futures_daily_tickstream as fdt
from marketdata import candles

DB_FIRST, DB_LAST = date(2026, 11, 2), date(2026, 11, 13)          # Databento: GCZ6 at 4000
TS_FIRST, TS_LAST = date(2026, 11, 16), date(2026, 11, 20)         # TickStream: GCZ6, then GCG7 from 11-18
ROLL_DAY = "2026-11-18"
NOW = candles.cme_day_window(TS_LAST)[1] + 3600


def _days(first, last):
    d, out = first, []
    while d <= last:
        if candles.cme_day_window(d) is not None:
            out.append(d)
        d += timedelta(days=1)
    return out


@pytest.fixture
def path(tmp_path):
    p = tmp_path / "futures_daily.db"
    with closing(dbf._connect(p)) as conn, conn:
        d = DB_FIRST - timedelta(days=3)
        while d <= TS_LAST:
            conn.execute("INSERT INTO futures_daily_condition VALUES (?,?,?,?)", (d.isoformat(), "available", None, "t"))
            d += timedelta(days=1)
        for d in _days(DB_FIRST, DB_LAST):
            conn.execute("INSERT INTO futures_daily VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                         ("GC", d.isoformat(), "GCZ6", 1, 4000.0, 4010.0, 3990.0, 4000.0, 100.0, 23, "databento", "r"))
    return p


def _ts(path, *, roll=True, ratio=1.01):
    rows = []
    for d in _days(TS_FIRST, TS_LAST):
        new = d.isoformat() >= ROLL_DAY
        px = 4040.0 if new else 4000.0
        rows.append({"date": d.isoformat(), "contract": "GCG7" if new else "GCZ6", "open": px, "high": px + 10,
                     "low": px - 10, "close": px, "volume": 50.0, "trades": 9, "_status": "closed_rest_only",
                     **({"_edge_gap": {"open_min": 2, "close_min": 0, "bound_min": 5}} if d == TS_FIRST else {}),
                     **({"_upstream_gap": {"spans": 1}} if d == TS_LAST else {})})
    fdt.record_days("GC", rows, now_s=1, path=path)
    if roll:
        roll_s = candles.cme_day_window(date.fromisoformat(ROLL_DAY))[0]
        fdt.record_rolls("GC", [{"roll_s": roll_s, "old_contract": "GCZ6", "new_contract": "GCG7", "ratio": ratio,
                                 "old_close": "4000", "new_close": "4040", "old_minute_s": roll_s - 60,
                                 "new_minute_s": roll_s}], now_s=1, path=path)


def test_the_tickstream_days_follow_the_databento_history_and_older_rows_take_the_roll_ratio(path):
    _ts(path)
    out = fdj.read_joined("GC", DB_FIRST, TS_LAST, now_s=NOW, path=path)
    assert out["ok"] is True and out["databento_through"] == "2026-11-13" and out["tickstream_days"] == 5
    by = {r["date"]: r for r in out["rows"]}
    assert by["2026-11-20"]["close"] == 4040.0 and by["2026-11-20"]["_adjustment"] == 1.0
    assert by["2026-11-18"]["_roll_seam"] is True
    assert by["2026-11-17"]["close"] == pytest.approx(4000.0 * 1.01) and by["2026-11-17"]["_provider"] == "tickstream"
    assert by["2026-11-13"]["close"] == pytest.approx(4000.0 * 1.01)          # a Databento row, scaled
    assert by["2026-11-13"]["_adjustment"] == pytest.approx(1.01)
    assert by["2026-11-16"]["_edge_gap"] == {"open_min": 2, "close_min": 0}
    assert by["2026-11-20"]["_upstream_gap"] == {"spans": 1} and "_upstream_gap" not in by["2026-11-19"]
    assert by["2026-11-13"].get("_provider") != "tickstream"


def test_a_roll_with_no_stored_ratio_ends_the_series_at_the_roll(path):
    _ts(path, roll=False)
    out = fdj.read_joined("GC", DB_FIRST, TS_LAST, now_s=NOW, path=path)
    assert out["unmeasured_roll"] == ROLL_DAY
    assert [r["date"] for r in out["rows"]] == ["2026-11-18", "2026-11-19", "2026-11-20"]


def test_a_tickstream_day_on_or_before_the_databento_history_is_never_served(path):
    fdt.record_days("GC", [{"date": "2026-11-13", "contract": "GCZ6", "open": 1.0, "high": 1.0, "low": 1.0,
                            "close": 1.0, "volume": 1.0, "trades": 1, "_status": "closed"}], now_s=1, path=path)
    _ts(path)
    out = fdj.read_joined("GC", DB_FIRST, TS_LAST, now_s=NOW, path=path)
    assert {r["date"]: r["close"] for r in out["rows"]}["2026-11-13"] == pytest.approx(4040.0)


def test_a_joined_series_whose_newest_day_is_old_is_stale(path):
    _ts(path)
    later = int(datetime(2026, 12, 4, 23, 0, tzinfo=UTC).timestamp())
    out = fdj.read_joined("GC", DB_FIRST, TS_LAST, now_s=later, path=path)
    assert out["ok"] is False and "stale" in out["reason"] and out["rows"] == []


def test_without_tickstream_days_the_series_is_the_databento_history(path):
    db_now = candles.cme_day_window(DB_LAST)[1] + 3600
    out = fdj.read_joined("GC", DB_FIRST, DB_LAST, now_s=db_now, path=path)
    plain = dbf.read_adjusted("GC", DB_FIRST, DB_LAST, now_s=db_now, path=path)
    assert out["tickstream_days"] == 0
    assert [(r["date"], r["close"]) for r in out["rows"]] == [(r["date"], r["close"]) for r in plain["rows"]]
