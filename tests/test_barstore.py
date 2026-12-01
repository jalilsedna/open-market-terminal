"""Persistent bar store — save / load / coverage / dedupe / delete over a temp SQLite file."""
from __future__ import annotations

from pathlib import Path

from services import barstore


def _use_tmp(monkeypatch, tmp_path: Path):
    monkeypatch.setattr(barstore, "_path", lambda: tmp_path / "bars.db")


def _bars(closes, day="2026-01-01"):
    # Small ±0.1 wick around each close — realistic (the store's sanity guard rejects a bar
    # whose low is ≤ 0 or whose wick is an implausible multiple of the body).
    return [{"date": f"{day} {i:02d}:00:00", "open": c, "high": c + 0.1, "low": c - 0.1, "close": c}
            for i, c in enumerate(closes)]


def test_bars_table_is_without_rowid(monkeypatch, tmp_path):
    # The store is WITHOUT ROWID so the PK is the storage b-tree (no duplicate hidden-rowid
    # index) — a fresh file must be created that way. Behavior is pinned by the other tests;
    # this pins the space-saving layout so a future edit can't silently drop it.
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTA", "15min", _bars([1, 2]))
    with barstore._db() as conn:
        sql = conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='bars'").fetchone()[0]
    assert "WITHOUT ROWID" in sql.upper()


def test_save_and_load_roundtrip(monkeypatch, tmp_path):
    _use_tmp(monkeypatch, tmp_path)
    n = barstore.save_bars("tsta", "15min", _bars([1.1, 1.2, 1.3]))
    assert n == 3
    rows = barstore.load_bars("TSTA", "15min")
    assert len(rows) == 3 and rows[0]["close"] == 1.1
    assert [r["date"] for r in rows] == sorted(r["date"] for r in rows)  # ascending


def test_upsert_dedupes_overlap(monkeypatch, tmp_path):
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTA", "15min", _bars([1.0, 1.1, 1.2]))
    barstore.save_bars("TSTA", "15min", _bars([9.0, 9.1, 9.2]))  # same timestamps → replace
    rows = barstore.load_bars("TSTA", "15min")
    assert len(rows) == 3 and rows[0]["close"] == 9.0               # last write wins, no dupes


def test_coverage_and_range(monkeypatch, tmp_path):
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTA", "15min", _bars([1, 2, 3]))
    barstore.save_bars("TSTC", "15min", _bars([1, 2]))
    cov = {(c["symbol"], c["interval"]): c for c in barstore.coverage()}
    assert cov[("TSTA", "15min")]["bars"] == 3
    assert cov[("TSTC", "15min")]["bars"] == 2
    windowed = barstore.load_bars("TSTA", "15min", start="2026-01-01 01:00:00")
    assert len(windowed) == 2                                       # 01:00 and 02:00


def test_delete_series(monkeypatch, tmp_path):
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTA", "15min", _bars([1, 2, 3]))
    assert barstore.delete_series("TSTA", "15min") == 3
    assert barstore.load_bars("TSTA", "15min") == []


def test_delete_symbol_removes_all_intervals(monkeypatch, tmp_path):
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTA", "1min", _bars([1, 2, 3]))
    barstore.save_bars("TSTA", "5min", _bars([1, 2]))
    barstore.save_bars("TSTC", "1min", _bars([1, 2]))
    assert barstore.delete_symbol("tsta") == 5                # both TSTA series, all years
    assert {c["symbol"] for c in barstore.coverage()} == {"TSTC"}


def test_save_bars_rejects_blank_symbol(monkeypatch, tmp_path):
    _use_tmp(monkeypatch, tmp_path)
    assert barstore.save_bars("", "1min", _bars([1, 2])) == 0
    assert barstore.save_bars("   ", "1min", _bars([1, 2])) == 0
    assert barstore.coverage() == []  # nothing stored under a blank symbol


def test_load_daily_aggregates_intraday_in_sql(monkeypatch, tmp_path):
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTA", "1min", _bars([1, 2, 3], day="2026-01-01"))
    barstore.save_bars("TSTA", "1min", _bars([5, 6], day="2026-01-02"))
    daily = barstore.load_daily("tsta", "1min")
    assert [d["date"] for d in daily] == ["2026-01-01", "2026-01-02"]  # one row/day, ascending
    d0 = daily[0]
    assert d0["open"] == 1 and d0["close"] == 3          # first bar's open, last bar's close
    assert d0["high"] == 3.1 and round(d0["low"], 4) == 0.9   # extremes across the day (3+0.1, 1-0.1)
    d1 = daily[1]
    assert d1["open"] == 5 and d1["close"] == 6
    assert d1["high"] == 6.1 and round(d1["low"], 4) == 4.9


def test_load_daily_best_picks_richest_interval(monkeypatch, tmp_path):
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTA", "1min", _bars([1, 2, 3], day="2026-01-01"))   # 5 bars total
    barstore.save_bars("TSTA", "1min", _bars([5, 6], day="2026-01-02"))
    barstore.save_bars("TSTA", "60min", _bars([9], day="2026-01-01"))        # thinner series
    daily = barstore.load_daily_best("tsta")
    # From the richer 1min series; its last day (01-02) may be incomplete, so it is withheld (F13).
    assert [d["date"] for d in daily] == ["2026-01-01"]
    assert daily[0]["close"] == 3                                      # 1min's last bar, not 60min's 9
    assert barstore.load_daily_best("NOPE") == []                      # nothing stored → []


def test_load_daily_best_materializes_and_caches(monkeypatch, tmp_path):
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTA", "1min", _bars([1, 2, 3], day="2026-01-01"))
    barstore.save_bars("TSTA", "1min", _bars([5, 6], day="2026-01-02"))

    d1 = barstore.load_daily_best("TSTA")
    assert [r["date"] for r in d1] == ["2026-01-01"]        # 01-02 is the source's open last day
    # A derived '1d' series is now materialized, so the next call reads it — no re-aggregate.
    assert ("TSTA", "1d") in {(c["symbol"], c["interval"]) for c in barstore.coverage()}

    calls = {"n": 0}
    orig = barstore.load_daily
    monkeypatch.setattr(barstore, "load_daily",
                        lambda s, iv: (calls.__setitem__("n", calls["n"] + 1), orig(s, iv))[1])
    d2 = barstore.load_daily_best("TSTA")
    assert d2 == d1 and calls["n"] == 0                 # served from the cached '1d' series

    # Fresh intraday advances the source → the daily is rebuilt once.
    barstore.save_bars("TSTA", "1min", _bars([7, 8], day="2026-01-03"))
    d3 = barstore.load_daily_best("TSTA")
    assert [r["date"] for r in d3][-1] == "2026-01-02" and calls["n"] == 1   # 01-02 now complete


def test_bar_ok_guard_rejects_bad_bars():
    from services.barstore import _bar_ok
    assert _bar_ok("1d", 1.13, 1.14, 1.12, 1.135) is True           # normal daily bar
    assert _bar_ok("1d", 1.13, 2.0, 1.12, 1.137) is False           # TSTA spurious 2.0 high
    assert _bar_ok("1d", 1.13, 1.14, 0.0, 1.13) is False            # non-positive low
    assert _bar_ok("1d", 1.13, 1.10, 1.12, 1.13) is False           # high < low (inverted)
    assert _bar_ok("1d", 1.13, 1.14, 1.12, 2.0) is False            # close outside [low, high]
    assert _bar_ok("1d", 1.13, float("inf"), 1.12, 1.13) is False   # non-finite
    # Intraday keeps large wicks (thin-book prints) — only daily+ applies the spike check.
    assert _bar_ok("1m", 100.0, 200.0, 99.0, 100.0) is True
    assert _bar_ok("1d", 100.0, 200.0, 99.0, 100.0) is False
    # A partial bar (missing field) keeps the store's lenient behavior.
    assert _bar_ok("1d", None, 1.14, 1.12, 1.13) is True


def test_save_bars_drops_invalid_and_keeps_good(monkeypatch, tmp_path):
    _use_tmp(monkeypatch, tmp_path)
    good = {"date": "2026-01-01", "open": 1.13, "high": 1.14, "low": 1.12, "close": 1.135}
    spike = {"date": "2026-01-02", "open": 1.13, "high": 2.0, "low": 1.12, "close": 1.137}
    n = barstore.save_bars("TSTA", "1d", [good, spike])
    assert n == 1                                                    # the spike bar was dropped
    days = [r["date"] for r in barstore.load_bars("TSTA", "1d")]
    assert days == ["2026-01-01"]


def test_delete_bad_bars_cleans_existing(monkeypatch, tmp_path):
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTA", "1d", _bars([1.13], day="2026-01-01")     # clean, one bar per
                       + _bars([1.14], day="2026-01-03"))                  # day (F12: a daily read
                                                                           # is one row per day)
    # Inject pre-guard corruption directly (bypasses save_bars): a 2.0-high daily + a low≤0.
    with barstore._db() as conn:
        conn.execute("INSERT INTO bars VALUES ('TSTA','1d','2026-02-01',1.13,2.0,1.12,1.137,0)")
        conn.execute("INSERT INTO bars VALUES ('TSTA','1d','2026-02-02',1.13,1.14,-1.0,1.13,0)")
    assert barstore.delete_bad_bars() == 2
    assert barstore.delete_bad_bars() == 0                          # idempotent
    highs = [r["high"] for r in barstore.load_bars("TSTA", "1d")]
    assert 2.0 not in highs and len(highs) == 2                     # only the clean bars remain


def test_catalog_never_uses_strftime_on_every_row():
    """The coverage aggregation must slice the year out of the ISO text, never parse it.

    `strftime('%Y', ts)` parses a date per row and no index can serve it — observed
    2026-08-01 hanging PENDING and blocking the Strategies page. The store's ISO timestamps
    make the year a string slice, which is the pattern `load_daily` already uses.
    """
    from services import barstore

    assert "substr(ts,1,4)" in barstore._COVERAGE_AGG
    assert "strftime" not in barstore._COVERAGE_AGG


def test_catalog_read_does_not_aggregate_the_bars_table():
    """🔴 THE POINT OF `bars_coverage`: the READ must not touch `bars`.

    Caching alone could not fix the row-storm, because the cache is IN-PROCESS — every deploy
    empties it and the next visitor pays a full aggregation over millions of intraday rows
    (observed 2026-08-11 as a multi-second `Loading catalog…` on the box). This asserts the
    read path selects from the maintained summary, so a future edit cannot quietly restore
    the scan and leave only the cache standing between it and the operator.
    """
    import inspect
    import re

    from services import barstore

    # @cached wraps it — unwrap, or this reads the decorator's wrapper instead. Strip the
    # docstring: it *describes* the old behaviour, so prose would false-match.
    fn = inspect.unwrap(barstore.coverage_by_year)
    code = inspect.getsource(fn).replace(fn.__doc__ or "", "")
    assert "FROM bars_coverage" in code
    # `\b` matters: "FROM bars_coverage" contains the substring "FROM bars".
    assert not re.search(r"FROM bars\b", code)
    assert "GROUP BY" not in code


def test_catalog_is_cached_and_writes_drop_it(monkeypatch, tmp_path):
    """Cached because it only changes on ingest — but a stale catalog after an import would
    under-report exactly when the operator is looking at it, so writes must invalidate."""
    import config
    from cache import store as cache_store
    from services import barstore

    monkeypatch.setenv("DB_PATH", str(tmp_path / "app.db"))
    config.get_settings.cache_clear()
    cache_store.clear()
    try:
        assert barstore.coverage_by_year() == []          # cold → cached empty
        barstore.save_bars("AAPL", "1d", [{"date": "2026-01-02", "open": 1.0, "high": 1.0,
                                           "low": 1.0, "close": 1.0}])
        rows = barstore.coverage_by_year()                 # must NOT serve the stale empty
        assert [r["symbol"] for r in rows] == ["AAPL"]
        assert rows[0]["year"] == "2026" and rows[0]["bars"] == 1
    finally:
        cache_store.clear()
        config.get_settings.cache_clear()


# --- `bars_coverage`: the maintained summary behind /data/catalog -----------------------
#
# The summary is only worth having if it can never disagree with the table it summarises.
# These compute the ground truth by aggregating `bars` directly and assert the stored
# summary matches it after every kind of mutation — a drifting catalog would misreport what
# the operator (and now every customer) has stored.

def _truth(barstore_mod) -> list[dict]:
    """Coverage computed the expensive way, straight from `bars` — the ground truth."""
    with barstore_mod._db() as conn:
        return [dict(r) for r in conn.execute(
            f"{barstore_mod._COVERAGE_AGG} GROUP BY symbol, interval, year "
            "ORDER BY symbol, interval, year DESC")]


def _stored(barstore_mod) -> list[dict]:
    with barstore_mod._db() as conn:
        return [dict(r) for r in conn.execute(
            "SELECT symbol, interval, year, bars, date_from, date_to FROM bars_coverage "
            "ORDER BY symbol, interval, year DESC")]


def _assert_in_step(barstore_mod):
    assert _stored(barstore_mod) == _truth(barstore_mod)


def test_reimporting_a_year_updates_the_count_rather_than_doubling(monkeypatch, tmp_path):
    """A re-upload upserts on the PK, so the bar COUNT must stay put — the summary is
    recomputed for the scope, never incremented, precisely so a re-import cannot inflate it."""
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTA", "15min", _bars([1, 2, 3]))
    assert _stored(barstore)[0]["bars"] == 3
    barstore.save_bars("TSTA", "15min", _bars([1, 2, 3]))     # same rows again
    assert _stored(barstore)[0]["bars"] == 3
    _assert_in_step(barstore)


def test_delete_bad_bars_rebuilds_and_invalidates(monkeypatch, tmp_path):
    """🔴 REGRESSION: `delete_bad_bars` deleted rows and never invalidated the catalog, so the
    cache kept reporting bars that no longer existed. Its deletes span arbitrary
    (symbol, interval) pairs, so it rebuilds the whole summary — the one place that is right.
    """
    from cache import store as cache_store

    _use_tmp(monkeypatch, tmp_path)
    cache_store.clear()
    try:
        barstore.save_bars("TSTA", "1d", _bars([1, 2]))
        with barstore._db() as conn:   # a spike bar the guard would reject at the funnel
            conn.execute("INSERT INTO bars VALUES ('TSTA','1d','2026-03-01',1.0,9.0,0.9,1.0,0)")
            barstore._refresh_coverage(conn, "TSTA", "1d")
        before = barstore.coverage_by_year()[0]["bars"]     # populates the cache
        assert barstore.delete_bad_bars() == 1
        after = barstore.coverage_by_year()[0]["bars"]      # must NOT serve the stale count
        assert after == before - 1
        _assert_in_step(barstore)
    finally:
        cache_store.clear()


# --- F12: one row per day, the exchange candle wins ------------ #

def _day(ts, o, c, v=10.0):
    return {"date": ts, "open": o, "high": max(o, c) + 0.1, "low": min(o, c) - 0.1, "close": c,
            "volume": v}


def test_f12_a_day_stored_twice_reads_once_and_the_exchange_candle_wins(monkeypatch, tmp_path):
    """Box, 2026-09-26: TSTB `1d` held 6,497 rows over 3,249 days — each day as a derived
    plain date AND an imported `…T00:00:00Z` candle. Closes agreed; opens did not on some days."""
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTB", "1d", [_day("2024-01-02", 100.0, 105.0),       # derived
                                         _day("2024-01-03", 105.0, 106.0)])
    barstore.save_bars("TSTB", "1d", [_day("2024-01-02T00:00:00Z", 101.0, 105.0),  # imported
                                         _day("2024-01-03T00:00:00Z", 105.0, 106.0)])
    rows = barstore.load_daily_best("TSTB")
    assert [r["date"] for r in rows] == ["2024-01-02", "2024-01-03"]     # one per day, one spelling
    assert rows[0]["open"] == 101.0                                     # the exchange's open


def test_f12_the_derived_daily_fills_only_days_the_import_lacks(monkeypatch, tmp_path):
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTB", "1d", [_day("2026-01-01T00:00:00Z", 1.5, 2.9)])
    barstore.save_bars("TSTB", "1min", _bars([1, 2, 3], day="2026-01-01"))   # a gap-free day…
    barstore.save_bars("TSTB", "1min", _bars([5, 6], day="2026-01-02"))      # …one not imported…
    barstore.save_bars("TSTB", "1min", _bars([8], day="2026-01-03"))         # …and a later day
    rows = barstore.load_daily_best("TSTB")
    assert [(r["date"], r["open"]) for r in rows] == [("2026-01-01", 1.5), ("2026-01-02", 5)]
    with barstore._db() as conn:
        stored = [r[0] for r in conn.execute(
            "SELECT ts FROM bars WHERE symbol='TSTB' AND interval='1d' ORDER BY ts")]
    # No derived copy beside the import; the open last day is stored but withheld on read (F13).
    assert stored == ["2026-01-01T00:00:00Z", "2026-01-02", "2026-01-03"]


def test_f12_an_import_after_the_derived_daily_still_wins(monkeypatch, tmp_path):
    """The order the box saw: derived first, the exchange file imported later."""
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTB", "1min", _bars([1, 2, 3], day="2026-01-01"))
    barstore.save_bars("TSTB", "1min", _bars([4], day="2026-01-02"))   # 01-01 is now complete
    assert barstore.load_daily_best("TSTB")[0]["open"] == 1           # derived: first minute
    barstore.save_bars("TSTB", "1d", [_day("2026-01-01T00:00:00Z", 1.5, 2.9)])
    rows = barstore.load_daily_best("TSTB")
    assert [(r["date"], r["open"]) for r in rows] == [("2026-01-01", 1.5)]


def test_f12_every_daily_read_sees_one_row_per_day(monkeypatch, tmp_path):
    """A direct `load_bars(symbol, "1d")` read must not see the doubled days either."""
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTB", "1d", [_day("2024-01-02", 100.0, 105.0),
                                         _day("2024-01-02T00:00:00Z", 101.0, 105.0)])
    rows = barstore.load_bars("TSTB", "1d")
    assert [(r["date"], r["open"]) for r in rows] == [("2024-01-02", 101.0)]



# --- F13: the source's last day may be incomplete; it is not served as a daily bar ---------- #

def test_f13_a_partial_last_day_is_withheld_until_a_later_day_completes_it(monkeypatch, tmp_path):
    """Box: the 1-minute series stop 2026-07-09 ~12:00 UTC, and that half-day was served as a
    daily bar. More minutes of the same day never rebuilt it (the cache compares whole days)."""
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTB", "1min", _bars([1, 2], day="2026-01-01"))
    barstore.save_bars("TSTB", "1min", _bars([5, 6], day="2026-01-02"))
    assert [r["date"] for r in barstore.load_daily_best("TSTB")] == ["2026-01-01"]
    later = [{"date": "2026-01-02 05:00:00", "open": 7, "high": 7.1, "low": 6.9, "close": 7}]
    barstore.save_bars("TSTB", "1min", later)                          # same day, still open
    assert [r["date"] for r in barstore.load_daily_best("TSTB")] == ["2026-01-01"]
    barstore.save_bars("TSTB", "1min", _bars([9], day="2026-01-03"))    # a later day arrives
    day2 = barstore.load_daily_best("TSTB")[-1]
    assert (day2["date"], day2["open"], day2["close"]) == ("2026-01-02", 5, 7)   # rebuilt whole


def test_f13_an_imported_candle_for_the_last_day_is_served(monkeypatch, tmp_path):
    """The exchange's own candle is a whole day whatever the intraday store holds."""
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTB", "1min", _bars([1, 2], day="2026-01-01"))
    barstore.save_bars("TSTB", "1d", [_day("2026-01-01T00:00:00Z", 1.5, 2.0)])
    assert [(r["date"], r["open"]) for r in barstore.load_daily_best("TSTB")] == [
        ("2026-01-01", 1.5)]


# --------------------------------------------------------------------------- #
# newest_daily_by_symbol — /doctor's deep-history staleness read (§7 item 24)  #
# --------------------------------------------------------------------------- #
def _daily(days):
    return [{"date": d, "open": 1.0, "high": 1.1, "low": 0.9, "close": 1.0} for d in days]


def test_newest_daily_by_symbol_reads_each_series_end(monkeypatch, tmp_path):
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTA", "1d", _daily(["2026-07-15", "2026-07-16"]))
    barstore.save_bars("TSTB", "1d", _daily(["2026-07-09"]))
    barstore.save_bars("TSTB", "1m", _bars([1.0, 1.1], day="2026-10-01"))   # not a daily series

    assert barstore.newest_daily_by_symbol() == {"TSTA": "2026-07-16", "TSTB": "2026-07-09"}


def test_newest_daily_by_symbol_is_never_served_from_a_cache(monkeypatch, tmp_path):
    """A freshness read answered from a cache is the stale answer it exists to catch."""
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTA", "1d", _daily(["2026-07-16"]))
    assert barstore.newest_daily_by_symbol() == {"TSTA": "2026-07-16"}

    barstore.save_bars("TSTA", "1d", _daily(["2026-10-07"]))   # the nightly refresh lands
    assert barstore.newest_daily_by_symbol() == {"TSTA": "2026-10-07"}


def test_newest_daily_by_symbol_never_rebuilds_an_unbuilt_summary(monkeypatch, tmp_path):
    """A store that predates `bars_coverage` answers None; the doctor must not trigger the
    one-time rebuild over every bar (the row-storm class)."""
    _use_tmp(monkeypatch, tmp_path)
    barstore.save_bars("TSTA", "1d", _daily(["2026-07-16"]))
    with barstore._db() as conn:
        conn.execute("DELETE FROM bars_coverage")

    assert barstore.newest_daily_by_symbol() is None
    with barstore._db() as conn:
        assert conn.execute("SELECT COUNT(*) FROM bars_coverage").fetchone()[0] == 0
