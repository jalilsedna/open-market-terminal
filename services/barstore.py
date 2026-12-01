"""Persistent historical bar store — the terminal's own data warehouse.

SQLite on the **same mounted volume** as the app DB (so it survives Railway redeploys),
in its own `bars.db` file to keep the multi-million-row history out of the small app DB.
Stores OHLC bars keyed by `(symbol, interval, ts)` so an uploaded/fetched series is kept
**once and reused** by any backtest/strategy — instead of re-uploading every time or being
limited to a provider's shallow intraday window. Connect-per-call, dependency-free.

`INSERT OR REPLACE` on the primary key means overlapping re-uploads dedupe cleanly. Store
resampled bars (e.g. 15-min) rather than raw 1-min to keep the volume lean.

The table is **`WITHOUT ROWID`**: its primary key `(symbol, interval, ts)` *is* the storage
b-tree, so SQLite keeps no separate hidden-rowid table + duplicate PK index — which for a
multi-million-row intraday store cuts the on-disk size materially with **no behavior change**
(every query, ordering, and returned value is identical; `INSERT OR REPLACE` dedupe is
unchanged). This only takes effect for a *freshly created* file — an existing rowid-based
`bars.db` keeps its layout until rebuilt (re-ingest into a new file, which the ingest does).
"""
from __future__ import annotations

import contextlib
import logging
import math
import re
import sqlite3
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

from cache.store import cached, invalidate
from marketdata import daily_bars

log = logging.getLogger("market_terminal.barstore")

# A daily+ bar whose high exceeds the body top (or low falls below the body bottom) by more
# than this multiple is a corrupt spike, not a real candle — a >50% intrabar wick that returns
# within the session doesn't happen on the liquid instruments we store (this is the class that
# put a 2.0 high on a ~1.13 EURUSD daily bar). Intraday (1m/5m) wicks on thin books can be
# legitimately large, so the wick check is DAILY-ONLY; structural checks apply to every bar.
_MAX_DAILY_WICK = 1.5


def _is_daily_or_coarser(interval: str) -> bool:
    """True for a daily-or-longer interval label (1d / 1w / 1mo / 1y), where a large intrabar
    wick is implausible. Intraday labels (1m, 5m, 15min, 1h, 4h) return False."""
    return bool(re.fullmatch(r"\d*d|\d*w|\d*wk|\d*mo|\d*y", (interval or "").strip().lower()))


def _bar_ok(interval: str, o, h, lo, c) -> bool:
    """Sanity guard for a bar at the store's single write funnel. A fully-populated OHLC bar
    must be finite, positive, and internally consistent (high is the max, low the min, both
    bracketing open/close); daily+ bars must also have no spurious spike wick. A partial bar
    (any of O/H/L/C missing) keeps the store's existing lenient behavior — it can't be a
    spike daily candle and some callers store close-only series."""
    if any(v is None for v in (o, h, lo, c)):
        return True
    try:
        o, h, lo, c = float(o), float(h), float(lo), float(c)
    except (TypeError, ValueError):
        return False
    if any(not math.isfinite(v) or v <= 0 for v in (o, h, lo, c)):
        return False
    if h < lo or h < o or h < c or lo > o or lo > c:
        return False
    if _is_daily_or_coarser(interval):
        body_hi, body_lo = max(o, c), min(o, c)
        if h > body_hi * _MAX_DAILY_WICK or lo < body_lo / _MAX_DAILY_WICK:
            return False
    return True


#: The schema version of `bars.db` (MAR-192). Bump it with every table, column or index change.
BARS_SCHEMA_VERSION = 1
_STAMPED: set[str] = set()


def _path() -> Path:
    from config import get_settings
    return Path(get_settings().db_path).parent / "bars.db"


@contextlib.contextmanager
def _db():
    path = _path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), check_same_thread=False)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute(
            """CREATE TABLE IF NOT EXISTS bars (
                   symbol TEXT NOT NULL, interval TEXT NOT NULL, ts TEXT NOT NULL,
                   open REAL, high REAL, low REAL, close REAL, volume REAL,
                   PRIMARY KEY (symbol, interval, ts)) WITHOUT ROWID"""
        )
        # Maintained summary of `bars`, one row per (symbol, interval, year) — see
        # `coverage_by_year`. Kept in step at every write funnel so the catalog is an
        # O(series) read instead of an aggregation over millions of intraday rows.
        conn.execute(
            """CREATE TABLE IF NOT EXISTS bars_coverage (
                   symbol TEXT NOT NULL, interval TEXT NOT NULL, year TEXT NOT NULL,
                   bars INTEGER NOT NULL, date_from TEXT, date_to TEXT,
                   PRIMARY KEY (symbol, interval, year)) WITHOUT ROWID"""
        )
        # Validated provider history (2026-10-19, trusted data path): the ONLY source a GOVERNED
        # series (crypto / FX & metals, `is_governed`) is read from. Every row names the provider
        # that served it; `bar_series_provenance` holds the series' verified identity. Written
        # only by `save_validated_series` (`services/bar_history_ingest.py`).
        conn.execute(
            """CREATE TABLE IF NOT EXISTS validated_bars (
                   symbol TEXT NOT NULL, interval TEXT NOT NULL, ts TEXT NOT NULL,
                   open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
                   volume REAL, provider TEXT NOT NULL,
                   PRIMARY KEY (symbol, interval, ts)) WITHOUT ROWID"""
        )
        conn.execute(
            """CREATE TABLE IF NOT EXISTS bar_series_provenance (
                   symbol TEXT NOT NULL, interval TEXT NOT NULL, provider TEXT NOT NULL,
                   provider_symbol TEXT, exchange TEXT, currency_base TEXT, currency_quote TEXT,
                   instrument_type TEXT, first_ts TEXT, last_ts TEXT, rows INTEGER,
                   validated_at TEXT NOT NULL, report TEXT,
                   PRIMARY KEY (symbol, interval)) WITHOUT ROWID"""
        )
        if str(path) not in _STAMPED:  # once per file and process: one read, at most one warning
            from app.schema_version import stamp
            stamp(conn, "bars.db", BARS_SCHEMA_VERSION)
            _STAMPED.add(str(path))
        conn.row_factory = sqlite3.Row
        yield conn
        conn.commit()
    finally:
        conn.close()


# --------------------------------------------------------------------------------------------- #
# Governed series: crypto and FX/metals history is read ONLY from validated provider batches
# --------------------------------------------------------------------------------------------- #

#: Quotes that make `BASE-QUOTE` a crypto series (USD and the USD stablecoins the old imports used).
_CRYPTO_QUOTES = frozenset({"USD", "USDT", "USDC", "BUSD", "FDUSD", "TUSD", "DAI"})
#: Currency / metal codes that make a six-letter symbol an FX or spot-metal pair.
_FX_CODES = frozenset({"USD", "EUR", "GBP", "JPY", "CHF", "AUD", "CAD", "NZD", "XAU", "XAG",
                       "XPT", "XPD",
                       "SEK", "NOK", "DKK", "SGD", "HKD", "MXN", "ZAR", "TRY", "CNH", "PLN"})


#: Why a governed series refuses an upload / import, in the words every surface uses.
GOVERNED_REASON = ("crypto and FX/metals history is stored only from validated provider batches "
                   "(services/bar_history_ingest.py); an uploaded file is never used for them")


def is_governed(symbol: str) -> bool:
    """Is `symbol` a crypto or FX/metals series — one whose stored history must be VALIDATED?

    🔴 THE OLD IMPORTS ARE NOT TRUSTED (owner direction 2026-10-19). `bars` holds, for these keys,
    Binance USDT history under `-USD` names (a USDT price is not a USD price), daily copies derived
    from it, native `-USDT` tails, and FX/metals rows written with no record of which provider
    served them. None of that may reach analysis. A governed series is read only from
    `validated_bars` (identity-checked, provider on every row); with no validated batch it reads
    EMPTY, so a consumer reports unavailable/insufficient data instead of falling back to an
    import. Writers of `bars` are not trusted for these keys either way. Pure."""
    sym = (symbol or "").upper().strip()
    if _is_crypto(sym):
        return True
    return len(sym) == 6 and sym.isalpha() and sym[:3] in _FX_CODES and sym[3:] in _FX_CODES


def _is_crypto(symbol: str) -> bool:
    """`BASE-QUOTE` with a crypto quote (`_CRYPTO_QUOTES`). Pure."""
    base, sep, quote = (symbol or "").upper().strip().rpartition("-")
    return bool(sep) and base.isalnum() and quote in _CRYPTO_QUOTES


def _crypto_daily_defects(rows: list[dict]) -> str | None:
    """Why ascending crypto daily bars fail the shared rule (`marketdata/daily_bars.check`: every
    calendar day, no missing day — owner decision 2026-10-21, `docs/defects.md` §7 item 64 — plus
    dates, duplicates and OHLC), or None. Pure but for the UTC clock."""
    checked = daily_bars.check(rows, "crypto", today=datetime.now(UTC).date(), include_today=True,
                               max_missing_fraction=None)
    if not checked["reasons"]:
        return None
    where = [f"a hole {d['after']} → {d['date']}" if d["check"] == "gap" else f"{d['check']} on {d['date']}"
             for d in sorted(checked["defects"], key=lambda d: d.get("after") or d["date"])]
    located = f"; first located: {where[0]}" + (f", last: {where[-1]}" if len(where) > 1 else "") if where else ""
    return "; ".join(checked["reasons"]) + located


#: Why a governed crypto series' stored daily history was NOT read (`load_daily_best`), by symbol —
#: so `splice_stored` can say so instead of reading as "nothing stored" (§7 item 64). Cleared when
#: the series next passes. A per-symbol fact about the store, not request state.
_STORED_REFUSED: dict[str, str] = {}


def _validated(symbol: str, interval: str, start: str | None = None,
               end: str | None = None) -> list[dict]:
    """A governed series' validated rows, ascending, each stamped `_provider` (the same stamp the
    provider fetchers put on served rows, so `bar_source` / `served_provider` read it)."""
    q = ("SELECT ts AS date, open, high, low, close, volume, provider AS _provider "
         "FROM validated_bars WHERE symbol=? AND interval=?")
    args: list = [symbol.upper().strip(), interval]
    if start:
        q += " AND ts>=?"
        args.append(start)
    if end:
        q += " AND ts<=?"
        args.append(end)
    q += " ORDER BY ts"
    with _db() as conn:
        return [dict(r) for r in conn.execute(q, args).fetchall()]


def save_validated_series(symbol: str, interval: str, rows: list[dict], provenance: dict,
                          *, replace: bool) -> int:
    """Write ONE validated provider series and its provenance in one transaction.

    The caller (`services/bar_history_ingest.py` for `1d`, `services/crypto_intraday_ingest.py` for
    intraday) has already verified identity, timestamps and
    OHLC; this refuses anything not governed or without a provider, and never touches `bars`.
    `replace=True` swaps the whole series (a full ingest); otherwise rows upsert (incremental) and
    the provenance range extends. Returns rows written."""
    sym = (symbol or "").upper().strip()
    provider = str(provenance.get("provider") or "").strip()
    if not is_governed(sym) or not provider:
        raise ValueError(f"not a governed series with a provider: {sym!r} / {provider!r}")
    data = [(sym, interval, str(r["date"]), float(r["open"]), float(r["high"]), float(r["low"]),
             float(r["close"]), float(r.get("volume") or 0.0), provider) for r in rows]
    if not data:
        return 0
    with _db() as conn:
        if replace:
            conn.execute("DELETE FROM validated_bars WHERE symbol=? AND interval=?", (sym, interval))
        conn.executemany("INSERT OR REPLACE INTO validated_bars VALUES (?,?,?,?,?,?,?,?,?)", data)
        first, last, n = conn.execute(
            "SELECT MIN(ts), MAX(ts), COUNT(*) FROM validated_bars WHERE symbol=? AND interval=?",
            (sym, interval)).fetchone()
        conn.execute(
            "INSERT OR REPLACE INTO bar_series_provenance VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (sym, interval, provider, provenance.get("provider_symbol"), provenance.get("exchange"),
             provenance.get("currency_base"), provenance.get("currency_quote"),
             provenance.get("instrument_type"), first, last, n,
             str(provenance.get("validated_at") or ""), provenance.get("report")))
    _invalidate_catalog()
    return len(data)


def iter_validated(symbol: str, interval: str, start: str, end: str) -> Iterator[tuple]:
    """Stored validated rows in one closed time span, oldest first, one at a time: `(ts, open, high,
    low, close, volume)`. For an OFFLINE ingest that compares a batch with the store
    (`services/crypto_intraday_ingest.py`). It holds no series in memory. A request path does not use it."""
    with _db() as conn:
        for row in conn.execute(
                "SELECT ts, open, high, low, close, volume FROM validated_bars "
                "WHERE symbol=? AND interval=? AND ts>=? AND ts<=? ORDER BY ts",
                (symbol.upper().strip(), interval, start, end)):
            yield tuple(row)


def validated_series(symbol: str | None = None) -> list[dict]:
    """Provenance of every validated series (or one symbol's): provider, verified identity, range."""
    q = "SELECT * FROM bar_series_provenance"
    args: list = []
    if symbol:
        q += " WHERE symbol=?"
        args.append(symbol.upper().strip())
    with _db() as conn:
        return [dict(r) for r in conn.execute(q + " ORDER BY symbol, interval", args).fetchall()]


#: What `validated_series_summary` reads from a stored report. SQLite reads the JSON, because a full
#: daily report can hold every bar, and that report must not load into a request's memory.
_SUMMARY_SQL = """
SELECT symbol, interval, provider, provider_symbol, exchange, currency_base, currency_quote,
       instrument_type, first_ts, last_ts, rows, validated_at,
       CASE WHEN ok THEN json_extract(report, '$.coverage') END AS coverage,
       CASE WHEN ok THEN json_extract(report, '$.scope') END AS scope,
       CASE WHEN ok THEN json_extract(report, '$.max_gap_days') END AS max_gap_days,
       CASE WHEN ok THEN json_extract(report, '$.missing_sessions') END AS missing_sessions,
       CASE WHEN ok THEN json_extract(report, '$.batches[#-1].gaps') END AS latest_gaps,
       CASE WHEN ok THEN json_extract(report, '$.batches[#-1].missing_share') END AS latest_missing_share,
       CASE WHEN ok THEN json_extract(report, '$.batches[#-1].largest_gap.bars') END AS latest_largest_gap_bars,
       CASE WHEN ok THEN CASE WHEN json_type(report, '$.batches') = 'array' THEN
            (SELECT COUNT(*) FROM json_each(report, '$.batches')) END END AS batches,
       CASE WHEN ok THEN CASE WHEN json_type(report, '$.batches') = 'array' THEN
            (SELECT COUNT(*) FROM json_each(report, '$.batches') WHERE CASE WHEN type = 'object' THEN
                 json_type(value, '$.bars') = 'integer' AND json_type(value, '$.zero_volume_bars') = 'integer'
                 ELSE 0 END) END END AS batches_with_volume_counts,
       CASE WHEN ok THEN CASE WHEN json_type(report, '$.batches') = 'array' THEN
            (SELECT SUM(CASE WHEN type = 'object' THEN json_extract(value, '$.bars') END)
             FROM json_each(report, '$.batches')) END END AS batch_bars,
       CASE WHEN ok THEN CASE WHEN json_type(report, '$.batches') = 'array' THEN
            (SELECT SUM(CASE WHEN type = 'object' THEN json_extract(value, '$.zero_volume_bars') END)
             FROM json_each(report, '$.batches')) END END AS batch_zero_volume_bars
FROM (SELECT *, json_valid(report) AS ok FROM bar_series_provenance)
ORDER BY symbol, interval LIMIT ?"""


def validated_series_summary(limit: int) -> list[dict] | None:
    """Each validated series' identity, range and report facts, for a request path. At most `limit`
    rows. Read-only: it opens the file `mode=ro`, so an absent store stays absent (None)."""
    path = _path()
    if not path.is_file():
        return None
    conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, check_same_thread=False)
    try:
        conn.row_factory = sqlite3.Row
        return [dict(r) for r in conn.execute(_SUMMARY_SQL, (limit,)).fetchall()]
    finally:
        conn.close()


def save_bars(symbol: str, interval: str, bars: list[dict]) -> int:
    """Upsert OHLC bars (each `{date|ts, open, high, low, close[, volume]}`) for one
    (symbol, interval). Re-uploading overlapping ranges dedupes on the key. Returns the
    number of rows written.

    Atomicity: the entire executemany runs in one SQLite transaction via _db(). If the
    process is interrupted mid-write the WAL is never checkpointed and the DB stays
    clean — no partial series can be left behind."""
    sym = (symbol or "").upper().strip()
    if not sym:
        return 0  # never store under a blank symbol — that produces un-addressable junk rows
    rows = []
    dropped = 0
    for b in bars:
        ts = b.get("date") if b.get("date") is not None else b.get("ts")
        if ts is None or b.get("close") is None:
            continue
        o, h, lo, c = b.get("open"), b.get("high"), b.get("low"), b.get("close")
        if not _bar_ok(interval, o, h, lo, c):
            dropped += 1
            continue
        rows.append((sym, interval, str(ts), o, h, lo, c, b.get("volume") or 0.0))
    if dropped:
        log.warning("barstore: dropped %d invalid bar(s) for %s %s (failed the sanity guard)",
                    dropped, sym, interval)
    if not rows:
        return 0
    with _db() as conn:
        conn.executemany("INSERT OR REPLACE INTO bars VALUES (?,?,?,?,?,?,?,?)", rows)
        # Same transaction as the write: the summary can never describe a state the store
        # was never in, even if the process dies mid-ingest.
        _refresh_coverage(conn, sym, interval)
    _invalidate_catalog()
    return len(rows)


def load_bars(symbol: str, interval: str, start: str | None = None,
              end: str | None = None) -> list[dict]:
    """Stored bars for (symbol, interval), ascending, in the engine's `{date,...}` shape. A `1d`
    read is one row per day (`_one_row_per_day`, F12). A GOVERNED series reads only its validated
    provider rows (`is_governed`) — empty when none."""
    if is_governed(symbol):
        return _validated(symbol, interval, start, end)
    q = "SELECT ts AS date, open, high, low, close, volume FROM bars WHERE symbol=? AND interval=?"
    args: list = [symbol.upper().strip(), interval]
    if start:
        q += " AND ts>=?"
        args.append(start)
    if end:
        q += " AND ts<=?"
        args.append(end)
    q += " ORDER BY ts"
    with _db() as conn:
        rows = [dict(r) for r in conn.execute(q, args).fetchall()]
    # F12: a daily day may be stored twice (derived + imported); every daily read sees it once.
    return _one_row_per_day(rows) if interval == _DERIVED_DAILY else rows


def stored_refusal(symbol: str) -> str | None:
    """Why a governed crypto series' stored daily history was last refused at the read boundary
    (`load_daily_best`), or None. Reporting only."""
    return _STORED_REFUSED.get((symbol or "").upper().strip())


def load_daily(symbol: str, interval: str) -> list[dict]:
    """Daily OHLC for (symbol, interval), aggregated **in SQL** from any finer interval —
    so a multi-million-row intraday series collapses to ~one row per day inside SQLite
    instead of materialising every bar in Python (which hangs on 16y of 1-min history).

    Day = the date part of `ts` (`substr(ts,1,10)`, matching the store's ISO timestamps);
    open = first bar of the day, close = last, high/low = extremes, volume = sum. Ascending,
    in the engine's `{date, open, high, low, close, volume}` shape. A GOVERNED series reads empty
    (`is_governed`): its daily history is its validated `1d` series, never an aggregate of intraday bars."""
    if is_governed(symbol):
        return []
    q = """
        WITH d AS (
            SELECT substr(ts,1,10) AS day, open, high, low, close, volume,
                   ROW_NUMBER() OVER (PARTITION BY substr(ts,1,10) ORDER BY ts ASC)  AS rn_first,
                   ROW_NUMBER() OVER (PARTITION BY substr(ts,1,10) ORDER BY ts DESC) AS rn_last
            FROM bars WHERE symbol=? AND interval=?
        )
        SELECT day AS date,
               MAX(CASE WHEN rn_first=1 THEN open  END) AS open,
               MAX(high)                                AS high,
               MIN(low)                                 AS low,
               MAX(CASE WHEN rn_last=1  THEN close END) AS close,
               SUM(volume)                              AS volume
        FROM d GROUP BY day ORDER BY day
    """
    with _db() as conn:
        return [dict(r) for r in conn.execute(q, (symbol.upper().strip(), interval)).fetchall()]


_DERIVED_DAILY = "1d"   # interval label for the materialized daily series (derived from intraday)


# F12 (docs/database-phase1.md, box-measured 2026-09-26): two writers share the `1d` label. The
# derived daily below is saved as plain dates (`2024-01-02`, `load_daily`'s `substr(ts,1,10)`);
# The old freqtrade import stored the exchange's own daily candle stamped
# `2024-01-02T00:00:00Z`. The key kept both, so every crypto day was stored twice and every consumer received it twice. Closes
# always agreed; the open differed on some days (up to 4.5 %), because the derived open is the
# first STORED minute of the day. Owner decision 2026-09-26: the exchange candle wins, the derived
# copy fills only the days the import lacks. With no provenance column (F2) the spelling is the
# only marker of an imported row, so storage keeps it and the read collapses to one row per day.
def _is_plain_day(ts: object) -> bool:
    return len(str(ts)) == 10


def _one_row_per_day(bars: list[dict]) -> list[dict]:
    """One bar per calendar day, ascending, `date` spelled `YYYY-MM-DD`. Where a day is stored
    twice, the imported (time-stamped) exchange candle wins over the derived plain-date copy."""
    by_day: dict[str, dict] = {}
    for b in bars:
        day = str(b.get("date"))[:10]
        held = by_day.get(day)
        if held is None or (_is_plain_day(held.get("date")) and not _is_plain_day(b.get("date"))):
            by_day[day] = b
    return [{**by_day[d], "date": d} for d in sorted(by_day)]


def _imported_days(sym: str) -> set[str]:
    """Days `sym` already holds an imported (time-stamped) `1d` candle for. Reads the daily
    series only (thousands of rows), never the intraday table."""
    with _db() as conn:
        return {r[0] for r in conn.execute(
            "SELECT DISTINCT substr(ts,1,10) FROM bars WHERE symbol=? AND interval=? "
            "AND length(ts) > 10", (sym, _DERIVED_DAILY)).fetchall()}


def load_daily_best(symbol: str) -> list[dict]:
    """Daily OHLC for `symbol`, **materialized once** as a stored ``1d`` series so callers
    (calibration, candlestick calibration) never re-aggregate millions of intraday rows on
    the request path — the #404 regression that made the opportunity scan take minutes.

    The daily series is built from the richest stored intraday interval via `load_daily` and
    saved back under ``1d``; subsequent calls read it directly (cheap) and rebuild only when
    the source interval has advanced past the cached daily's last day (e.g. a fresh import).
    Returns [] when nothing is stored. A GOVERNED series returns its validated provider `1d` rows
    only — never an import, never a daily derived from one (`is_governed`)."""
    sym = (symbol or "").upper().strip()
    if not sym:
        return []
    if is_governed(sym):
        rows = _validated(sym, _DERIVED_DAILY)
        if rows and _is_crypto(sym) and (why := _crypto_daily_defects(rows)):
            # The approved crypto rule at the READ boundary (§7 item 64): a stored series promoted
            # under the older allowance and holding a missing day is not read — never rewritten.
            log.warning("stored %s daily history not read: %s", sym, why)
            _STORED_REFUSED[sym] = why
            return []
        _STORED_REFUSED.pop(sym, None)
        return rows
    cov = {c["interval"]: c for c in coverage(sym) if c.get("interval")}
    if not cov:
        return []
    # Richest *source* series = the non-derived interval with the most bars.
    src_iv, src_cov = max(((iv, c) for iv, c in cov.items() if iv != _DERIVED_DAILY),
                          key=lambda kv: kv[1].get("bars") or 0, default=(None, None))
    if src_iv is None:                                   # only the daily exists
        return load_bars(sym, _DERIVED_DAILY)
    cached = cov.get(_DERIVED_DAILY)
    src_last = str(src_cov.get("date_to") or "")[:10]
    if cached and src_last and str(cached.get("date_to") or "")[:10] >= src_last:
        return _complete_days(sym, load_bars(sym, _DERIVED_DAILY), src_last)   # cache current
    daily = load_daily(sym, src_iv)                      # (re)aggregate once, then persist
    if daily:
        imported = _imported_days(sym)                   # F12: never beside an exchange candle
        derived = [b for b in daily if str(b.get("date"))[:10] not in imported]
        if derived:
            save_bars(sym, _DERIVED_DAILY, derived)
        # What was STORED (guard-filtered): a dropped spike bar never leaks here.
        return _complete_days(sym, load_bars(sym, _DERIVED_DAILY), src_last)
    return daily


def _complete_days(sym: str, rows: list[dict], src_last: str) -> list[dict]:
    """F13 (docs/database-phase1.md): the source's LAST day may be incomplete — an intraday
    import can stop mid-day (the box's 1-minute series end 2026-07-09 ~12:00 UTC) — so a daily
    derived from it is not a day. Drop it unless the exchange's own candle covers that day. When
    a later day arrives, `src_last` advances past the cache and the rebuild recomputes this day
    whole, so it returns complete. Cost: one indexed read of the `1d` rows, no intraday read."""
    if not src_last or src_last in _imported_days(sym):
        return rows
    return [r for r in rows if str(r.get("date"))[:10] != src_last]


#: `history.source` values: which side of `splice_stored` the rows came from.
_SOURCES = {(True, False): "provider", (True, True): "provider+stored", (False, True): "stored"}

#: What makes a recent crypto or FX/metals series and a stored one the SAME instrument: the
#: `bar_series_provenance` columns a verified live read stamps on every row under `_identity`
#: (`providers/twelvedata/client.py` `stamp_identity`, called by `market.crypto_history` / `fx_history`).
_IDENTITY_FIELDS = ("provider", "provider_symbol", "exchange", "currency_quote", "interval")


def _identity_of(fields: object, *, venue: bool = True) -> tuple[str, ...] | None:
    """An identity as a comparable tuple; None when a required field is missing (unverifiable).
    `venue=False` (spot FX/metals: no venue is asked for) still COMPARES the exchange field — both
    sides come from the same request shape — but does not require it. Pure."""
    if not isinstance(fields, dict):
        return None
    vals = tuple(str(fields.get(k) or "").strip().casefold() for k in _IDENTITY_FIELDS)
    required = [v for k, v in zip(_IDENTITY_FIELDS, vals, strict=True) if venue or k != "exchange"]
    return vals if all(required) else None


def _join_refusal(symbol: str, served: list[dict]) -> str | None:
    """Why `served` crypto or FX/metals bars must not be joined to the stored series, or None to join.

    🔴 §7 item 55 (owner decision 2026-10-20): production `/regime/BTC-USD` spliced the validated
    Coinbase Pro history in front of Binance-sourced recent bars and called it one series. Two
    series join only when both are the same instrument — provider, pair, venue, quote currency and
    interval, field by field. Bars with no verified identity, or a stored series without one, never
    join. §7 item 57 (owner authorization 2026-10-21): the same rule for FX/metals, whose venue is
    compared but not required. Equity splices are outside both decisions."""
    if not served or not is_governed(symbol):
        return None
    venue = _is_crypto(symbol)
    recent = {_identity_of(r.get("_identity"), venue=venue) for r in served if isinstance(r, dict)}
    prov = next((p for p in validated_series(symbol) if p.get("interval") == _DERIVED_DAILY), None)
    stored = _identity_of(prov, venue=venue) if prov else None
    if len(recent) != 1 or None in recent:
        return "the recent bars carry no single verified instrument identity; stored history not joined"
    if stored is None:
        return "the stored history has no recorded instrument identity; not joined"
    if recent != {stored}:
        got = " · ".join(next(iter(recent)))
        return f"different instruments (recent {got}; stored {' · '.join(stored)}); not joined"
    return None


def _window_refusal(served: list[dict]) -> str | None:
    """Why stored bars must not go in front of `served`, a validated read cut to a REDUCED window
    (`market.VALIDATION`), or None. Pure.

    §7 item 57: the live read starts after its last located provider defect, so every stored bar
    before that start lies in the stretch the rule just excluded. A store promoted earlier as a
    full series (or with an older window) would otherwise bridge the excluded defect."""
    v = next((r.get("_validation") for r in served
              if isinstance(r, dict) and isinstance(r.get("_validation"), dict)), None)
    if not v or v.get("coverage") != "reduced":
        return None
    w = v.get("window") or {}
    return (f"the recent read excludes provider history through {w.get('excludes_through')} "
            f"(a located defect); stored bars before its window start {w.get('start')} are not joined")


def _series_refusal(served: list[dict]) -> str | None:
    """Why stored bars must not go in front of `served` rows that name their own series, or None. Pure.

    MAR-118: a daily futures read from the Databento store (`ratio_back_adjusted`) or the TickStream bar
    store (`vendor_continuous_front`) stamps each row with `_series`. `bars.db` keeps no series name for
    a futures symbol, so its bars are another series: a join puts prices of another scale in front of
    the served rows, and the step at the join reads as a price move. Rows with no `_series` (every read
    while both futures settings are `none`) join as before."""
    named = sorted({str(r.get("_series")) for r in served if isinstance(r, dict) and r.get("_series")})
    if not named:
        return None
    return (f"the recent bars are the named series {', '.join(named)}; the stored history names no "
            "series and is not joined")


class _SelectedSeriesAbsent(Exception):
    """Internal: the selected daily series of the symbol did not answer (`splice_stored`)."""


def _selected_series(symbol: str) -> str | None:
    """`market.selected_daily_series(symbol)`. A failure to read the settings is None: the splice then works
    as it did before MAR-118."""
    try:
        from dataservices import market  # noqa: PLC0415 — lazy, as the other imports of this module

        return market.selected_daily_series(symbol)
    except Exception:  # noqa: BLE001
        return None


def _crypto_seam_refusal(symbol: str, deep: list[dict], served: list[dict]) -> str | None:
    """Why stored crypto bars `deep` must not go in front of `served`, or None. Pure but for the
    UTC clock. §7 item 64 (owner decision 2026-10-21): crypto may miss no calendar day, so the
    stored bars joined — and the step from the last of them to the first recent bar — must pass
    the daily rule (`_crypto_daily_defects`) too; a join never bridges a missing day. With no
    recent bars, the stored series is the whole read and is checked alone."""
    if not _is_crypto(symbol):
        return None
    head = sorted(served, key=lambda r: str(r.get("date", "")))[:1]
    why = _crypto_daily_defects(sorted(deep, key=lambda r: str(r.get("date", ""))) + head)
    return f"the stored history fails the crypto daily rule at the join ({why}); not joined" if why else None


def splice_stored(symbol: str, served: list[dict], *, asset: str | None,
                  unavailable: str | None = None) -> tuple[list[dict], dict]:
    """A provider's daily bars with the deeper STORED history spliced in front — and a label
    saying which is which. Returns `(rows, history)`.

    The splice is the one every deep-history reader used (regime, VoC, Supertrend/SMC, factor
    history, leverage rotation, calibration): when `bars.db` holds at least as many daily bars as
    the provider served, its bars strictly BEFORE the provider's first date go in front. The rows
    are exactly what that block produced.

    🔴 IT USED TO BE SILENT (2026-10-19, brief 60 milestone follow-up). When the provider read
    failed or answered empty, the stored series became the WHOLE read and nothing said so — for
    crypto, Binance USDT history under `-USD` names, frozen at 2026-07-09. `history` now names it:
    `source` (`provider` / `provider+stored` / `stored` / None), `provider_bars`, `stored_bars`,
    `stored_through` (the last stored bar used), `last_bar`, and `freshness`
    (`bar_freshness.classify_daily` on the last bar; None when `asset` is unknown or nothing was
    read). `bars.db` keeps no per-row provider, so a stored bar names no provider. A failing store
    read degrades to the provider rows.

    Crypto and FX/metals join ONE instrument only (`_join_refusal`, §7 items 55 and 57): when the
    recent and stored bars are not provably the same pair, venue, quote and interval, nothing stored
    is joined, the rows are the recent bars alone, and `join_refused` says why. `unavailable` is the
    caller's short reason the recent read failed; recorded as `unavailable` so an empty or
    stored-only read names it instead of reading as merely thin. Crypto also joins only CONTIGUOUS
    history (`_crypto_seam_refusal`, §7 item 64): no missing day in the stored bars or at the seam;
    and only COMPLETED crypto days are used (§7 item 65, `bar_freshness.completed_crypto`): the rows,
    `provider_bars`, `last_bar` and freshness all describe the bars a reader calculates on, while
    `provider_validation` keeps what was served (its `bars`, `last_bar`, `completed_through`). A validated FX/metals read's own
    record (`market.VALIDATION`: `coverage` `full` / `reduced`, the weekend bars left out, a reduced
    window's start, exclusion and depth) is carried as `provider_validation`. Served rows that name
    their own series (`_series`, the daily futures stores of MAR-118) join nothing stored
    (`_series_refusal`)."""
    served = list(served or [])
    validation = next((r.get("_validation") for r in served
                       if isinstance(r, dict) and isinstance(r.get("_validation"), dict)), None)
    # Keyed on the SYMBOL (`BASE-QUOTE`, the form `market.crypto_history` canonicalises to), so an
    # `asset=None` caller (calibration's scripts splice) is covered too (review r1 S3).
    if served and _is_crypto(symbol):
        # §7 item 65: only COMPLETED crypto days are history — a forming or unverifiably complete
        # newest bar is never a reader's input, a join's seam or the label's last bar. Applied once
        # (idempotent on the live read, which already serves completed days only).
        from services import bar_freshness  # noqa: PLC0415
        served = bar_freshness.completed_crypto(served)
    rows, deep = served, []
    refused = None
    selected = None if served else _selected_series(symbol)
    try:
        if selected:
            # MAR-118 (owner decision 2026-11-11): the selected series did not answer. The stored history is
            # another series, so it is not read alone: the reader gets no row and abstains.
            raise _SelectedSeriesAbsent(selected)
        local = load_daily_best(symbol)
        if local and len(local) >= len(served):
            cut = min((str(r["date"])[:10] for r in served if r.get("date")), default=None)
            deep = [b for b in local if cut is None or str(b.get("date"))[:10] < cut]
            refused = (_join_refusal(symbol, served) or _window_refusal(served) or _series_refusal(served)
                       or _crypto_seam_refusal(symbol, deep, served)) if deep else None
            if refused:
                deep = []
            else:
                rows = sorted(deep + served, key=lambda r: str(r.get("date", "")))
    except _SelectedSeriesAbsent:
        rows, deep = served, []
        refused = (f"the selected daily series {selected} of {symbol} did not answer; the stored history "
                   "names no series and is not read alone")
    except Exception:  # noqa: BLE001 — stored history is a best-effort deepener, never required
        rows, deep, refused = served, [], None
    ordered = sorted(rows, key=lambda r: str(r.get("date", "")))
    last = str(ordered[-1].get("date") or "")[:10] if ordered else None
    stored_through = max((str(b.get("date") or "")[:10] for b in deep), default=None)
    source = _SOURCES.get((bool(served), bool(deep)))
    freshness = None
    if ordered and asset:
        try:
            from services import bar_freshness  # noqa: PLC0415
            # Judged on the bars used: for crypto, completed days only (§7 items 64–65).
            freshness = bar_freshness.classify_daily(
                ordered, asset=asset, provider="bars.db (stored)" if source == "stored" else None)
        except Exception:  # noqa: BLE001 — a label that cannot be computed is absent, not guessed
            freshness = None
    history = {"source": source, "provider_bars": len(served), "stored_bars": len(deep),
               "stored_through": stored_through, "last_bar": last, "freshness": freshness}
    if refused:
        history["join_refused"] = refused
    if not deep and (why := _STORED_REFUSED.get((symbol or "").upper().strip())):
        history["stored_refused"] = (f"the stored history fails the crypto daily rule ({why}); "
                                     "not read — it stays on disk unchanged")
    if validation:
        history["provider_validation"] = validation
    if unavailable and not served:
        history["unavailable"] = unavailable
    return rows, history


def coverage(symbol: str | None = None, interval: str | None = None) -> list[dict]:
    """Catalog of what's stored: per (symbol, interval) the bar count + date span."""
    q = ("SELECT symbol, interval, COUNT(*) AS bars, MIN(ts) AS date_from, MAX(ts) AS date_to "
         "FROM bars")
    cond, args = [], []
    if symbol:
        cond.append("symbol=?")
        args.append(symbol.upper().strip())
    if interval:
        cond.append("interval=?")
        args.append(interval)
    if cond:
        q += " WHERE " + " AND ".join(cond)
    q += " GROUP BY symbol, interval ORDER BY symbol, interval"
    with _db() as conn:
        rows = [dict(r) for r in conn.execute(q, args).fetchall()]
    # Governed legacy rows are not available history (`is_governed`): never listed as such.
    return [r for r in rows if not is_governed(r["symbol"])]


def _invalidate_catalog() -> None:
    """Drop the cached catalog after any write — a stale catalog would under-report a fresh
    import, which is the one moment the operator actually looks at it."""
    invalidate("services.barstore.coverage_by_year")


# The aggregation itself, scoped. `substr(ts,1,4)`, never `strftime('%Y', ts)`: timestamps are
# stored as ISO text (see the schema and `load_daily`'s `substr(ts,1,10)`), so the year is a
# string slice, while `strftime` parses a date per row and can use no index.
_COVERAGE_AGG = ("SELECT symbol, interval, substr(ts,1,4) AS year, "
                 "COUNT(*) AS bars, MIN(ts) AS date_from, MAX(ts) AS date_to FROM bars")


def _refresh_coverage(conn, symbol: str | None = None, interval: str | None = None) -> None:
    """Recompute `bars_coverage` for one scope, inside the caller's transaction.

    Scoped on purpose: `(symbol, interval)` is the PRIMARY KEY prefix, so a scoped recompute is
    an index range scan over the series just written rather than a scan of the whole store. An
    unscoped call (both args None) rebuilds everything and is reserved for the rare
    whole-store mutations and the one-time backfill.
    """
    cond, args = [], []
    if symbol is not None:
        cond.append("symbol=?")
        args.append(symbol)
    if interval is not None:
        cond.append("interval=?")
        args.append(interval)
    where = (" WHERE " + " AND ".join(cond)) if cond else ""
    # Delete-then-insert over the same scope, so a year that lost its last bar disappears
    # instead of lingering with a stale count.
    conn.execute(f"DELETE FROM bars_coverage{where}", args)
    conn.execute(
        f"INSERT INTO bars_coverage (symbol, interval, year, bars, date_from, date_to) "
        f"{_COVERAGE_AGG}{where} GROUP BY symbol, interval, year", args)


def _coverage_is_stale(conn) -> bool:
    """True when the summary has never been built for an existing store — the one-time backfill
    for a `bars.db` that predates this table. An EMPTY store legitimately has empty coverage, so
    both sides are checked; `LIMIT 1` keeps it O(1) rather than counting rows."""
    if conn.execute("SELECT 1 FROM bars_coverage LIMIT 1").fetchone():
        return False
    return bool(conn.execute("SELECT 1 FROM bars LIMIT 1").fetchone())


@cached("reference")
def coverage_by_year(symbol: str | None = None,
                     interval: str | None = None) -> list[dict]:
    """Catalog broken down by year: one row per (symbol, interval, year), newest first.
    Each row includes bar count + exact date span within that year.

    **Reads the maintained `bars_coverage` summary — it does NOT aggregate `bars`.** Aggregating
    the whole table is the `bars.db` row-storm class this repo has been bitten by twice: observed
    2026-08-01, `/data/catalog` hung PENDING and blocked the Strategies page behind it, and again
    2026-08-11 as a multi-second `Loading catalog…` on every first visit after a deploy. Caching
    alone could not fix that — the cache is in-process, so a deploy empties it and the next
    visitor pays the scan. The summary is kept in step by `_refresh_coverage` at every write
    funnel, so it survives restarts and the read is O(series).

    An existing store built before this table backfills itself once, on first read.
    """
    with _db() as conn:
        if _coverage_is_stale(conn):
            _refresh_coverage(conn)
        q = "SELECT symbol, interval, year, bars, date_from, date_to FROM bars_coverage"
        cond, args = [], []
        if symbol:
            cond.append("symbol=?")
            args.append(symbol.upper().strip())
        if interval:
            cond.append("interval=?")
            args.append(interval)
        if cond:
            q += " WHERE " + " AND ".join(cond)
        q += " ORDER BY symbol, interval, year DESC"
        rows = [dict(r) for r in conn.execute(q, args).fetchall()]
    # Governed legacy rows are not available history (`is_governed`): never listed as such. A
    # validated series is described by its provenance (`validated_series`).
    return [r for r in rows if not is_governed(r["symbol"])]


def newest_daily_by_symbol() -> dict[str, str] | None:
    """The newest stored `1d` bar date (`YYYY-MM-DD`) per symbol — how far deep history reaches.

    For `/doctor`'s staleness rows: a nightly refresh that stops (or never ran — 2026-07 to
    2026-10, handoff §7 item 24) must be VISIBLE, not discovered months later. Reads the
    maintained `bars_coverage` summary, so it is O(series), never an aggregation over `bars`.
    Deliberately NOT cached: a freshness read served from a cache is the stale answer it exists to
    catch. Returns `None` when the summary has never been built for a store that holds bars — this
    read never triggers that one-time rebuild itself (`coverage_by_year` does)."""
    with _db() as conn:
        if _coverage_is_stale(conn):
            return None
        rows = conn.execute("SELECT symbol, MAX(date_to) FROM bars_coverage WHERE interval='1d' "
                            "GROUP BY symbol").fetchall()
        validated = conn.execute("SELECT symbol, last_ts FROM bar_series_provenance "
                                 "WHERE interval='1d'").fetchall()
    # A governed series is as fresh as its VALIDATED history — never its legacy rows.
    out = {str(sym): str(last)[:10] for sym, last in rows
           if sym and last and not is_governed(str(sym))}
    out.update({str(sym): str(last)[:10] for sym, last in validated if sym and last})
    return out


def delete_bad_bars() -> int:
    """Remove structurally-invalid or spurious-spike bars left by bad legacy imports (a corrupt
    tick that produced e.g. a 2.0 high on a ~1.13 EURUSD daily bar), mirroring `delete_unnamed`
    for the pre-guard data already on disk. Structural checks (non-positive, inverted, or
    OHLC-invariant violations) run on every interval; the daily-wick spike check runs on daily+
    series only. Returns rows removed. Idempotent. NULL fields are left alone (a NULL comparison
    is never true), so partial bars are untouched."""
    removed = 0
    with _db() as conn:
        cur = conn.execute(
            "DELETE FROM bars WHERE open<=0 OR high<=0 OR low<=0 OR close<=0 "
            "OR high<low OR high<open OR high<close OR low>open OR low>close")
        removed += cur.rowcount
        daily_ivs = [r["interval"] for r in conn.execute("SELECT DISTINCT interval FROM bars")
                     if _is_daily_or_coarser(r["interval"])]
        for iv in daily_ivs:
            cur = conn.execute(
                "DELETE FROM bars WHERE interval=? AND open IS NOT NULL AND close IS NOT NULL "
                "AND (high > ? * max(open, close) OR low < min(open, close) / ?)",
                (iv, _MAX_DAILY_WICK, _MAX_DAILY_WICK))
            removed += cur.rowcount
        # Unscoped rebuild: this is the one mutation whose deletes are spread across arbitrary
        # (symbol, interval) pairs, so there is no cheap scope to recompute. It is a rare
        # admin-only maintenance action, so paying a full rebuild here is the right trade.
        if removed:
            _refresh_coverage(conn)
    # 🔴 This invalidation was MISSING before 2026-08-11: rows were deleted while the cached
    # catalog kept reporting them, so the operator saw counts for bars that no longer existed.
    _invalidate_catalog()
    return removed


def delete_series(symbol: str, interval: str) -> int:
    """Drop a stored series; returns rows removed."""
    with _db() as conn:
        cur = conn.execute("DELETE FROM bars WHERE symbol=? AND interval=?",
                            (symbol.upper().strip(), interval))
        removed = cur.rowcount
        conn.execute("DELETE FROM bars_coverage WHERE symbol=? AND interval=?",
                     (symbol.upper().strip(), interval))
    _invalidate_catalog()
    return removed


def delete_symbol(symbol: str) -> int:
    """Drop every series (all intervals, all years) for one symbol; returns rows removed."""
    with _db() as conn:
        cur = conn.execute("DELETE FROM bars WHERE symbol=?", (symbol.upper().strip(),))
        removed = cur.rowcount
        conn.execute("DELETE FROM bars_coverage WHERE symbol=?", (symbol.upper().strip(),))
    _invalidate_catalog()
    return removed
