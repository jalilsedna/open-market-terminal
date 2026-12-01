"""Validated provider history for the GOVERNED series (crypto, FX & metals) — and the targeted,
recoverable retirement of the legacy candle imports. OFFLINE CLI only, never a request path.

🔴 WHY (owner direction 2026-10-19: correct data first). `bars.db` held, for crypto and FX/metals,
history nobody can vouch for: Binance USDT candles stored under `-USD` names (a USDT price is not a
USD price), daily copies derived from them, native `-USDT` tails, and FX/metals rows written with
no record of which provider served them. `barstore.is_governed` now keeps all of it out of every
read; this module fills the gap with history that IS verified, and retires the old rows:

  plan            read-only: the legacy rows per series, the validated series, free disk.
  stage           fetch each series from Twelve Data (one request per series, budgeted, paced),
                  VALIDATE it, and write it to a STAGING file with its report. Nothing reaches
                  consumers.
  promote         move the series that passed validation from the staging file into
                  `validated_bars` (+ provenance). Consumers read them from that moment on.
  refresh         the nightly top-up: a small incremental `stage` + `promote` in one run.
  backup          copy every governed legacy row out of `bars` into a separate restorable SQLite
                  file with a manifest (rows, span and SHA-256 per series).
  purge-legacy    delete the governed legacy rows from `bars` — only against a backup whose
                  manifest still matches the store, series by series.
  restore-legacy  put a backup's rows back into `bars` (the rollback of `purge-legacy`).

Every mutating command needs `--execute`; without it, it reports what it WOULD do. Validation
REJECTS a series rather than repairing it: wrong identity (Twelve Data's own `meta` must name the
pair and interval asked for), unordered/duplicate/future timestamps, an impossible OHLC bar, gaps
beyond tolerance, or a last bar that is not current. A rejected or never-fetched series stays
UNAVAILABLE — nothing falls back to an import. History shorter than the deepest consumer's window
(`MIN_HISTORY_DAYS`) is kept but reported as a depth gap: an access/plan question for the owner,
never filled from legacy data. One exception to "rejects": an FX/metals series whose only defects
are LOCATED in its deeper history may be kept as the clean window after the last of them, stated as
`coverage: reduced` (`_reduced_window`) — the defective stretch leaves whole, nothing is repaired.
"""
from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import logging
import shutil
import sqlite3
import time
from datetime import UTC, date, datetime
from pathlib import Path

from dataservices import twelvedata_reads as td
from marketdata import daily_bars
from services import barstore

log = logging.getLogger("market_terminal.bar_history_ingest")

PROVIDER = "twelvedata"
#: The series this ingest writes: the FX/metals pairs, 8 requests for a full stage. Crypto left
#: the nightly ingest (owner decision 2026-11-16, MAR-216): the live daily read is Coinbase Exchange
#: (MAR-215), and Twelve Data lists 7 of the 8 coins on no Coinbase venue. The stored crypto series
#: stay on disk unchanged. The validator keeps its crypto rule: the live read shares it.
FX_PAIRS =("EURUSD", "GBPUSD", "USDJPY", "USDCHF", "AUDUSD", "USDCAD", "XAUUSD", "XAGUSD")
#: The session, timestamp, duplicate, OHLC and gap rules and the depth floor are ONE rule with the
#: live FX/metals read (`marketdata/daily_bars.py`, `docs/defects.md` §7 item 57).
MIN_HISTORY_DAYS = daily_bars.MIN_HISTORY_DAYS
MAX_GAP_DAYS = daily_bars.MAX_GAP_DAYS
MAX_MISSING_FRACTION = daily_bars.MAX_MISSING_FRACTION
FULL_OUTPUTSIZE = 5000          # Twelve Data's per-request cap; one request covers ~13 years
INCREMENTAL_OUTPUTSIZE = 40     # the nightly top-up window, overlapping the stored tail
DEFAULT_BUDGET = len(FX_PAIRS)
DEFAULT_PACE_S = 8.0            # Twelve Data's free tier allows 8 requests a minute
REVISION_TOLERANCE = 1e-6       # relative close difference on an overlapping day
#: Twelve Data's quote-currency names and THE crypto USD venue live in `providers/twelvedata/client.py`,
#: shared with the live crypto read (`market.crypto_history`), so stored and recent history are
#: verified by one rule (owner decisions 2026-10-20; `docs/defects.md` §7 item 55). Every crypto
#: `-USD` series is requested from that venue and must be SERVED by it; a coin Twelve Data does not
#: carry there stays UNAVAILABLE.
QUOTE_NAMES = td.QUOTE_NAMES
CRYPTO_VENUE = td.CRYPTO_USD_VENUE
VENUES = {"crypto": CRYPTO_VENUE}
#: The FX/metals session calendar is Monday–Friday (owner decision 2026-10-20; `daily_bars`).
SESSION_WEEKDAYS = daily_bars.SESSION_WEEKDAYS


def _venue_reason(asset: str, served_exchange: object) -> str | None:
    """Why a series' served venue fails identity, or None. Pure."""
    return td.venue_reason(served_exchange, VENUES.get(asset))


def universe() -> dict[str, str]:
    """symbol → asset for every series this module ingests: FX/metals only since MAR-216."""
    return {p: "forex" for p in FX_PAIRS}


def expected_pair(symbol: str) -> str:
    """The Twelve Data pair the series MUST be served as: `BTC-USD` → `BTC/USD`, `EURUSD` →
    `EUR/USD`. Pure."""
    sym = symbol.upper()
    if "-" in sym:
        base, _, quote = sym.rpartition("-")
        return f"{base}/{quote}"
    return f"{sym[:3]}/{sym[3:]}"


def _utc_today() -> date:
    return datetime.now(UTC).date()


def _now() -> datetime:
    return datetime.now(UTC)


# --------------------------------------------------------------------------------------------- #
# Validation (pure)
# --------------------------------------------------------------------------------------------- #

_day = daily_bars.day


def validate(symbol: str, asset: str, rows: list[dict], meta: dict, *, today: date,
             now: datetime | None = None, existing_tail: list[dict] | None = None,
             reduce_to_window: bool = True) -> dict:
    """Verify one fetched daily series. Returns a report: `ok`, `reasons` (why it was rejected),
    `rows` (the complete bars to store: today's still-printing bar is dropped, never stored),
    identity, span, depth and freshness. Rejects, never repairs. Bars dated outside the asset's
    session calendar (`SESSION_WEEKDAYS`: FX/metals weekends) are not sessions: they are dropped
    before every check and listed in `non_session_dropped` — a calendar rule, never a repair.

    `existing_tail` (incremental runs) is the validated rows already stored for the overlapping
    days: a provider that REVISED one of them fails the batch — a full re-ingest is the honest
    response, never a silent overwrite.

    A FULL batch rejected only for located defects in its deeper history may instead be accepted
    as a REDUCED window — see `_reduced_window`. `coverage` says which (`full` / `reduced`; None
    when rejected, and for an incremental batch — coverage belongs to the stored series); `defects`
    lists every located defect by date either way."""
    from services import bar_freshness

    reasons: list[str] = []
    identity = {"requested": expected_pair(symbol), "served": meta.get("symbol"),
                "interval": meta.get("interval"), "exchange": meta.get("exchange"),
                "currency_base": meta.get("currency_base"),
                "currency_quote": meta.get("currency_quote"), "type": meta.get("type")}
    reasons += td.identity_reasons(symbol, meta, interval="1day", exchange=VENUES.get(asset))

    # Session calendar, timestamps, duplicates, OHLC and gaps: ONE rule with the live FX/metals
    # read (`marketdata/daily_bars.py`). Bars outside the session calendar are dropped before every
    # other check and recorded, never stored; `defects` lists every located defect by date — the
    # evidence a rejection rests on, and the bound of any reduced window (`_reduced_window`).
    checked = daily_bars.check(rows, asset, today=today)
    reasons += checked["reasons"]
    complete, off, defects = checked["rows"], checked["off"], checked["defects"]
    good_days, missing, biggest = checked["days"], checked["missing"], checked["max_gap_days"]

    freshness = None
    if complete:
        freshness = bar_freshness.classify_daily(complete, asset=asset, provider=PROVIDER, now=now)
        if not freshness.get("current"):
            reasons.append(f"freshness: the last complete bar is not current ({freshness.get('reason')})")

    if existing_tail and not ({str(o.get("date")) for o in existing_tail}
                              & {str(r.get("date")) for r in complete}):
        reasons.append("revision: the batch does not overlap the stored tail — a hole would open; "
                       "re-ingest the series in full")
    revised = 0
    for old in existing_tail or []:
        new = next((r for r in complete if str(r.get("date")) == str(old.get("date"))), None)
        if new is not None:
            a, b = float(old["close"]), float(new["close"])
            if abs(a - b) > REVISION_TOLERANCE * max(abs(a), abs(b), 1e-12):
                revised += 1
    if revised:
        reasons.append(f"revision: {revised} already-stored day(s) changed — re-ingest the series in full")

    first = good_days[0].isoformat() if good_days else None
    last = good_days[-1].isoformat() if good_days else None
    depth_days = (good_days[-1] - good_days[0]).days if len(good_days) >= 2 else 0
    report = {"symbol": symbol.upper(), "asset": asset, "ok": not reasons, "reasons": reasons,
              "coverage": None if reasons or existing_tail is not None else "full", "window": None,
              "identity": identity, "bars": len(complete), "first": first, "last": last,
              "depth_days": depth_days, "depth_ok": depth_days >= MIN_HISTORY_DAYS,
              "missing_sessions": missing, "max_gap_days": biggest,
              "non_session_bars": len(off),
              "non_session_dropped": sorted({str(r.get("date")) for r in off}),
              "defects": defects,
              "freshness": ({k: freshness.get(k) for k in ("state", "current", "last_session",
                                                           "expected_session", "reason")}
                            if freshness else None),
              "rows": complete}
    if reasons and reduce_to_window and existing_tail is None:
        return _reduced_window(report, meta, today=today, now=now)
    return report


#: The only failures a reduced window may start after (`daily_bars.WINDOWABLE`, shared with the
#: live FX/metals read).
_WINDOWABLE = daily_bars.WINDOWABLE
#: The assets a reduced window applies to — the owner's scope (2026-10-20: the five FX/metals pairs
#: whose deep history holds provider defects). Crypto stays reject-or-full.
_WINDOWED_ASSETS = {"forex"}


def _reduced_window(full: dict, meta: dict, *, today: date, now: datetime | None) -> dict:
    """A rejected full batch → the contiguous window AFTER its last located defect, when that
    window passes every check again and still reaches `MIN_HISTORY_DAYS`; otherwise the
    rejection unchanged, with the window that was tried. Pure.

    Owner direction 2026-10-20 (clean, correctly identified data; valid shorter history accepted
    when its reduced depth is reported): Twelve Data's deep FX/metals history holds impossible
    bars and holes (box 2026-10-20: EURUSD 2008 holes, USDJPY/USDCHF/USDCAD/XAGUSD OHLC bars
    2010–2022-05) while the years after the last of them are clean. Nothing is repaired, bridged
    or dropped one bar at a time: EVERY bar up to the last defect leaves, the window starts on a
    stated date for a stated reason, and the report says `coverage: reduced`."""
    if full["asset"] not in _WINDOWED_ASSETS or not daily_bars.windowable(full):
        return full
    cutoff = daily_bars.window_cutoff(full["defects"])
    window = [r for r in full["rows"] if (d := _day(r.get("date"))) is not None and d > cutoff]
    inner = validate(full["symbol"], full["asset"], window, meta, today=today, now=now,
                     reduce_to_window=False)
    tried = {"start": inner["first"], "excludes_through": cutoff.isoformat(),
             "served_first": full["first"], "served_bars": full["bars"],
             "excluded_bars": full["bars"] - len(window),
             "reason": daily_bars.window_reason(full["defects"]),
             "full_series_reasons": full["reasons"]}
    if not inner["ok"] or not inner["depth_ok"]:
        why = inner["reasons"] or [f"depth: {inner['depth_days']} days after the last defect, "
                                   f"under the {MIN_HISTORY_DAYS}-day consumer window"]
        return {**full, "window": {**tried, "accepted": False, "rejected_because": why}}
    return {**inner, "coverage": "reduced", "window": {**tried, "accepted": True},
            "defects": full["defects"], "non_session_bars": full["non_session_bars"],
            "non_session_dropped": full["non_session_dropped"]}


# --------------------------------------------------------------------------------------------- #
# Staging
# --------------------------------------------------------------------------------------------- #

@contextlib.contextmanager
def _staging(path: Path):
    conn = sqlite3.connect(str(path))
    try:
        conn.execute("""CREATE TABLE IF NOT EXISTS staged_bars (
                            symbol TEXT NOT NULL, ts TEXT NOT NULL, open REAL, high REAL, low REAL,
                            close REAL, volume REAL, PRIMARY KEY (symbol, ts))""")
        conn.execute("""CREATE TABLE IF NOT EXISTS staged_reports (
                            symbol TEXT PRIMARY KEY, mode TEXT NOT NULL, ok INTEGER NOT NULL,
                            report TEXT NOT NULL, fetched_at TEXT NOT NULL)""")
        yield conn
        conn.commit()
    finally:
        conn.close()


def _provenance_of(symbol: str) -> dict | None:
    rows = barstore.validated_series(symbol)
    return next((r for r in rows if r["interval"] == "1d"), None)


def reduced_windows() -> dict[str, str]:
    """symbol → window start, for every validated daily series stored as a REDUCED window
    (`_reduced_window`): what `/doctor` reports beside its counts. An unreadable provenance report
    RAISES (`/doctor` then says "unverified") — never read as a full series."""
    out: dict[str, str] = {}
    for prov in barstore.validated_series():
        if prov.get("interval") != "1d":
            continue
        report = json.loads(prov.get("report") or "{}")
        if not isinstance(report, dict):
            raise ValueError(f"unreadable provenance report for {prov.get('symbol')}")
        if report.get("coverage") == "reduced":
            out[str(prov["symbol"])] = str((report.get("window") or {}).get("start")
                                           or prov.get("first_ts"))
    return out


def stage(staging: Path, symbols: list[str] | None = None, *, budget: int = DEFAULT_BUDGET,
          pace_s: float = DEFAULT_PACE_S, incremental: bool = False, execute: bool = False,
          sleep=time.sleep) -> dict:
    """Fetch + validate each series into `staging`. One Twelve Data request per series; stops at
    `budget` requests, and at the first rate-limit refusal (HTTP 429). `incremental` fetches only
    the recent window of a series that already has validated history (a series without any is
    fetched in full). Without `execute`, reports the requests it would make and fetches nothing."""
    targets = universe()
    chosen = [s.upper() for s in symbols] if symbols else list(targets)
    unknown = sorted(set(chosen) - set(targets))
    if unknown:
        raise ValueError(f"not in the ingest universe: {unknown}")
    plan = []
    for sym in chosen:
        prov = _provenance_of(sym) if incremental else None
        plan.append({"symbol": sym, "asset": targets[sym], "mode": "incremental" if prov else "full",
                     "outputsize": INCREMENTAL_OUTPUTSIZE if prov else FULL_OUTPUTSIZE,
                     "exchange": VENUES.get(targets[sym])})
    out: dict = {"execute": execute, "budget": budget, "requests": 0, "planned": plan,
                 "results": [], "stopped": None}
    if not execute:
        return out
    today, now = _utc_today(), _now()
    # FX/metals are checked against the FX trading day (17:00 New York roll), the live read's
    # `today`: a run between the roll and UTC midnight would otherwise refuse the whole series for
    # the next day's forming bar (§7 item 77). That forming bar is still dropped, never stored.
    fx_today = daily_bars.fx_trading_date(now)
    with _staging(staging) as conn:
        # A run starts clean for every series it covers: an older staged batch (an earlier,
        # unpromoted stage) must never be promoted after this run stopped before reaching it.
        for item in plan:
            conn.execute("DELETE FROM staged_bars WHERE symbol=?", (item["symbol"],))
            conn.execute("DELETE FROM staged_reports WHERE symbol=?", (item["symbol"],))
        for i, item in enumerate(plan):
            if out["requests"] >= budget:
                out["stopped"] = f"request budget {budget} reached"
                break
            if i and pace_s:
                sleep(pace_s)
            sym = item["symbol"]
            try:
                rows, meta = td.series(sym, interval="1d", outputsize=item["outputsize"],
                                       exchange=item["exchange"])
            except td.TwelveDataDisabled:
                out["stopped"] = "no Twelve Data key: nothing requested"
                break
            except td.TwelveDataError as exc:
                out["requests"] += 1
                # Typed fields only (the class, the HTTP/API status, the transport) — never the
                # exception's text, which can carry a URL.
                result = {"symbol": sym, "ok": False, "reasons": ["fetch failed"],
                          "error_type": type(exc).__name__, "status": exc.status,
                          "transport": exc.transport}
                out["results"].append(result)
                # An older staged batch must not survive a failed fetch and be promoted later.
                conn.execute("DELETE FROM staged_bars WHERE symbol=?", (sym,))
                conn.execute("INSERT OR REPLACE INTO staged_reports VALUES (?,?,?,?,?)",
                             (sym, item["mode"], 0, json.dumps(result), now.isoformat()))
                if exc.status == 429:
                    out["stopped"] = "rate limited (429): stopped, nothing more requested"
                    break
                continue
            out["requests"] += 1
            tail = barstore.load_bars(sym, "1d")[-INCREMENTAL_OUTPUTSIZE:] \
                if item["mode"] == "incremental" else None
            report = validate(sym, item["asset"], rows, meta,
                              today=fx_today if item["asset"] == "forex" else today, now=now,
                              existing_tail=tail)
            kept = report.pop("rows")
            conn.execute("DELETE FROM staged_bars WHERE symbol=?", (sym,))
            if report["ok"]:
                conn.executemany(
                    "INSERT INTO staged_bars VALUES (?,?,?,?,?,?,?)",
                    [(sym, str(r["date"]), r["open"], r["high"], r["low"], r["close"],
                      r.get("volume") or 0.0) for r in kept])
            conn.execute("INSERT OR REPLACE INTO staged_reports VALUES (?,?,?,?,?)",
                         (sym, item["mode"], int(report["ok"]), json.dumps(report),
                          now.isoformat()))
            out["results"].append({k: report[k] for k in ("symbol", "ok", "reasons", "coverage",
                                                          "window", "defects", "bars", "first",
                                                          "last",
                                                          "depth_days", "depth_ok",
                                                          "non_session_bars", "identity")})
    return out


def promote(staging: Path, *, execute: bool = False) -> dict:
    """Move every series whose staged report passed into `validated_bars` (+ provenance). A full
    stage REPLACES the series; an incremental one extends it. Rejected series are listed, never
    moved — they stay unavailable.

    A FAILED row of a series this module no longer plans (crypto since MAR-216) is an old record: a
    run deletes only the rows of the series it plans, so it would stay for ever. It is listed under
    `not_planned` with its typed error and `fetched_at`, never hidden, and it is not a failure of
    this run (`exit_code`). Box 2026-11-21: eight 404 rows of 2026-11-16 failed every refresh."""
    out: dict = {"execute": execute, "promoted": [], "rejected": [], "not_planned": []}
    with _staging(staging) as conn:
        reports = conn.execute("SELECT symbol, mode, ok, report, fetched_at FROM staged_reports "
                               "ORDER BY symbol").fetchall()
        for sym, mode, ok, report_text, fetched_at in reports:
            report = json.loads(report_text)
            if not ok:
                if sym not in universe():
                    out["not_planned"].append(
                        {"symbol": sym, "reasons": report.get("reasons"),
                         "error_type": report.get("error_type"), "status": report.get("status"),
                         "fetched_at": fetched_at})
                else:
                    out["rejected"].append({"symbol": sym, "reasons": report.get("reasons")})
                continue
            # A batch staged under an older rule (box 2026-10-20: nine crypto batches served by
            # Binance) passed checks it may fail now — never promote it; re-stage instead. Every
            # report this rule writes carries `non_session_bars`; the asset comes from the
            # universe (the trusted key), never from the report.
            ident = report.get("identity") or {}
            asset = universe().get(sym)
            why = ("not in the ingest universe" if asset is None
                   else "staged under an older rule; re-stage the series"
                   if "non_session_bars" not in report
                   else _venue_reason(asset, ident.get("exchange")))
            # A full re-stage REPLACES the series, so it never silently SHORTENS one. A batch that now
            # starts later than the validated history it would replace is an owner decision. That holds
            # for a reduced window and for a plain full batch, which one request caps at
            # `FULL_OUTPUTSIZE` bars. Keep a stored series current with `stage --incremental`.
            prior = _provenance_of(sym) or {}
            if (not why and mode == "full"
                    and str(prior.get("first_ts") or "9999") < str(report.get("first"))):
                batch = "a reduced window" if report.get("coverage") == "reduced" else "a full batch"
                why = (f"{batch} from {report.get('first')} would shorten the stored "
                       f"series (from {prior.get('first_ts')}); not promoted — an owner decision")
            if why:
                out["rejected"].append({"symbol": sym, "reasons": [why]})
                continue
            rows = [{"date": ts, "open": o, "high": h, "low": lo, "close": c, "volume": v}
                    for ts, o, h, lo, c, v in conn.execute(
                        "SELECT ts, open, high, low, close, volume FROM staged_bars "
                        "WHERE symbol=? ORDER BY ts", (sym,)).fetchall()]
            item = {"symbol": sym, "mode": mode, "bars": len(rows), "first": report.get("first"),
                    "last": report.get("last"), "depth_ok": report.get("depth_ok"),
                    "coverage": report.get("coverage")}
            if mode != "full":
                full = json.loads(prior.get("report") or "{}")
                report_text = json.dumps({**full, "latest_refresh": report})
                item["coverage"] = full.get("coverage")   # the stored series', not the batch's
            if execute:
                barstore.save_validated_series(sym, "1d", rows, {
                    "provider": PROVIDER, "provider_symbol": ident.get("served"),
                    "exchange": ident.get("exchange"), "currency_base": ident.get("currency_base"),
                    "currency_quote": ident.get("currency_quote"),
                    "instrument_type": ident.get("type"), "validated_at": fetched_at,
                    "report": report_text}, replace=(mode == "full"))
                conn.execute("DELETE FROM staged_bars WHERE symbol=?", (sym,))
                conn.execute("DELETE FROM staged_reports WHERE symbol=?", (sym,))
            out["promoted"].append(item)
    return out


def refresh(*, budget: int = DEFAULT_BUDGET, execute: bool = False, sleep=time.sleep) -> dict:
    """The nightly top-up: an incremental stage of every series, then promote what passed."""
    staging = barstore._path().parent / "bars_staging.db"
    staged = stage(staging, budget=budget, incremental=True, execute=execute, sleep=sleep)
    return {"stage": staged, "promote": promote(staging, execute=execute) if execute else None}


# --------------------------------------------------------------------------------------------- #
# Legacy rows: inventory, backup, purge, restore
# --------------------------------------------------------------------------------------------- #

def legacy_inventory() -> list[dict]:
    """Every governed (symbol, interval) still in `bars`: rows and span. Read-only, from the
    maintained `bars_coverage` summary (O(series)) — never an aggregation over `bars`. Refuses
    when that summary was never built: an empty inventory must mean "nothing", never "unknown"."""
    with barstore._db() as conn:
        if barstore._coverage_is_stale(conn):
            raise RuntimeError("bars_coverage was never built — open the Data tab's catalog once "
                               "(it builds the summary), then re-run")
        rows = conn.execute("SELECT symbol, interval, SUM(bars), MIN(date_from), MAX(date_to) "
                            "FROM bars_coverage GROUP BY symbol, interval").fetchall()
    return [{"symbol": s, "interval": iv, "rows": int(n or 0), "from": f, "to": t}
            for s, iv, n, f, t in rows if barstore.is_governed(str(s))]


def plan() -> dict:
    """Read-only: what is governed in `bars`, what is validated, and the disk the backup needs."""
    path = barstore._path()
    legacy = legacy_inventory()
    with barstore._db() as conn:
        total = conn.execute("SELECT SUM(bars) FROM bars_coverage").fetchone()[0] or 0
    size = path.stat().st_size if path.exists() else 0
    legacy_rows = sum(x["rows"] for x in legacy)
    estimate = int(size * legacy_rows / total) if total else 0
    free = shutil.disk_usage(path.parent).free if path.parent.exists() else None
    return {"bars_db_bytes": size, "rows_total": int(total), "legacy_rows": legacy_rows,
            "legacy_series": legacy, "backup_estimate_bytes": estimate, "free_bytes": free,
            "validated": barstore.validated_series(),
            "universe": universe(), "min_history_days": MIN_HISTORY_DAYS}


def _series_digest(conn, symbol: str, interval: str, table: str = "bars") -> tuple[int, str]:
    h = hashlib.sha256()
    n = 0
    for row in conn.execute(f"SELECT ts, open, high, low, close, volume FROM {table} "  # noqa: S608
                            "WHERE symbol=? AND interval=? ORDER BY ts", (symbol, interval)):
        h.update(json.dumps(list(row)).encode())
        n += 1
    return n, h.hexdigest()


def backup(dest: Path, *, execute: bool = False) -> dict:
    """Copy every governed legacy row out of `bars` into `dest` (a new SQLite file with the same
    `bars` schema) and write `<dest>.manifest.json` (rows, span, SHA-256 per series). Refuses an
    existing `dest`, and too little free disk (1.2 × the estimate)."""
    p = plan()
    out = {"execute": execute, "dest": str(dest), "series": len(p["legacy_series"]),
           "rows": p["legacy_rows"], "estimate_bytes": p["backup_estimate_bytes"],
           "free_bytes": p["free_bytes"]}
    if dest.exists():
        raise ValueError(f"backup target exists: {dest}")
    if p["free_bytes"] is not None and p["free_bytes"] < 1.2 * p["backup_estimate_bytes"]:
        raise ValueError(f"not enough free disk: {p['free_bytes']} < 1.2 × {p['backup_estimate_bytes']}")
    if not execute:
        return out
    manifest = {"created_at": _now().isoformat(), "source": str(barstore._path()), "series": []}
    dst = sqlite3.connect(str(dest))
    try:
        dst.execute("""CREATE TABLE bars (symbol TEXT NOT NULL, interval TEXT NOT NULL,
                       ts TEXT NOT NULL, open REAL, high REAL, low REAL, close REAL, volume REAL,
                       PRIMARY KEY (symbol, interval, ts)) WITHOUT ROWID""")
        with barstore._db() as src:
            # One read transaction: every series is copied and digested from the same WAL snapshot,
            # so a write landing during the backup cannot split a series between two states.
            src.execute("BEGIN")
            for s in p["legacy_series"]:
                cur = src.execute("SELECT symbol, interval, ts, open, high, low, close, volume "
                                  "FROM bars WHERE symbol=? AND interval=? ORDER BY ts",
                                  (s["symbol"], s["interval"]))
                while chunk := cur.fetchmany(50_000):
                    dst.executemany("INSERT INTO bars VALUES (?,?,?,?,?,?,?,?)", chunk)
                dst.commit()
                n_src, d_src = _series_digest(src, s["symbol"], s["interval"])
                n_dst, d_dst = _series_digest(dst, s["symbol"], s["interval"])
                if (n_src, d_src) != (n_dst, d_dst):
                    raise RuntimeError(f"backup mismatch for {s['symbol']} {s['interval']}")
                manifest["series"].append({**s, "rows": n_src, "sha256": d_src})
    finally:
        dst.close()
    Path(f"{dest}.manifest.json").write_text(json.dumps(manifest, indent=1), encoding="utf-8")
    out["manifest"] = f"{dest}.manifest.json"
    return out


def purge_legacy(backup_path: Path, *, execute: bool = False) -> dict:
    """Delete the governed legacy rows from `bars`, series by series, ONLY where the backup's
    manifest matches both the store and the backup file (same rows, same SHA-256). A series that
    changed since the backup is skipped and reported. Nothing outside the governed series, and
    nothing outside `bars` (`validated_bars`, the app DB, evidence), is touched.

    The check and the delete are ONE write transaction per series (`BEGIN IMMEDIATE`): no writer can
    add a row between the digest that matched the backup and the DELETE, so a row the backup does not
    hold is never deleted. The count deleted must equal the count verified, else the series rolls back."""
    manifest = json.loads(Path(f"{backup_path}.manifest.json").read_text(encoding="utf-8"))
    out: dict = {"execute": execute, "purged": [], "skipped": []}
    bk = sqlite3.connect(str(backup_path))
    try:
        for s in manifest["series"]:
            sym, iv = s["symbol"], s["interval"]
            if not barstore.is_governed(sym):
                out["skipped"].append({"symbol": sym, "interval": iv, "why": "not governed"})
                continue
            saved = _series_digest(bk, sym, iv)
            with barstore._db() as conn:
                conn.execute("PRAGMA busy_timeout=10000")
                # A dry run reads one snapshot and blocks no writer. Only a real purge takes the lock.
                conn.execute("BEGIN IMMEDIATE" if execute else "BEGIN")
                live = _series_digest(conn, sym, iv)
                if live[0] == 0:
                    out["already_purged"] = [*out.get("already_purged", []),
                                             {"symbol": sym, "interval": iv}]
                    continue
                if live != (s["rows"], s["sha256"]) or saved != live:
                    out["skipped"].append({"symbol": sym, "interval": iv,
                                           "why": "store or backup differs from the manifest"})
                    continue
                removed = live[0]
                if execute:
                    removed = conn.execute("DELETE FROM bars WHERE symbol=? AND interval=?",
                                           (sym, iv)).rowcount
                    if removed != live[0]:
                        raise RuntimeError(f"purge count mismatch for {sym} {iv}: {removed} != {live[0]}")
                    conn.execute("DELETE FROM bars_coverage WHERE symbol=? AND interval=?", (sym, iv))
            out["purged"].append({"symbol": sym, "interval": iv, "rows": removed})
    finally:
        bk.close()
    if execute and out["purged"]:
        barstore._invalidate_catalog()
    return out


def restore_legacy(backup_path: Path, *, execute: bool = False) -> dict:
    """Put a backup's rows back into `bars` (INSERT OR IGNORE) and rebuild their coverage — the
    rollback of `purge-legacy`. The rows stay governed: restoring them does NOT make them readable."""
    manifest = json.loads(Path(f"{backup_path}.manifest.json").read_text(encoding="utf-8"))
    out: dict = {"execute": execute, "restored": []}
    if not execute:
        out["restored"] = [{"symbol": s["symbol"], "interval": s["interval"], "rows": s["rows"]}
                           for s in manifest["series"]]
        return out
    bk = sqlite3.connect(str(backup_path))
    try:
        for s in manifest["series"]:
            sym, iv = s["symbol"], s["interval"]
            if _series_digest(bk, sym, iv) != (s["rows"], s["sha256"]):
                out["restored"].append({"symbol": sym, "interval": iv, "verified": False,
                                        "why": "the backup file differs from its manifest"})
                continue
            cur = bk.execute("SELECT symbol, interval, ts, open, high, low, close, volume FROM bars "
                             "WHERE symbol=? AND interval=? ORDER BY ts", (sym, iv))
            with barstore._db() as conn:
                while chunk := cur.fetchmany(50_000):
                    conn.executemany("INSERT OR IGNORE INTO bars VALUES (?,?,?,?,?,?,?,?)", chunk)
                barstore._refresh_coverage(conn, sym, iv)
                live = _series_digest(conn, sym, iv)
            out["restored"].append({"symbol": sym, "interval": iv, "rows": live[0],
                                    "verified": live == (s["rows"], s["sha256"])})
    finally:
        bk.close()
    barstore._invalidate_catalog()
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description="Validated crypto/FX history; legacy import retirement")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("plan")
    st = sub.add_parser("stage")
    st.add_argument("--staging", type=Path, default=None)
    st.add_argument("--symbols", nargs="*", default=None)
    st.add_argument("--budget", type=int, default=DEFAULT_BUDGET)
    st.add_argument("--incremental", action="store_true")
    pr = sub.add_parser("promote")
    pr.add_argument("--staging", type=Path, default=None)
    rf = sub.add_parser("refresh")
    rf.add_argument("--budget", type=int, default=DEFAULT_BUDGET)
    bk = sub.add_parser("backup")
    bk.add_argument("--dest", type=Path, required=True)
    pg = sub.add_parser("purge-legacy")
    pg.add_argument("--backup", type=Path, required=True)
    rs = sub.add_parser("restore-legacy")
    rs.add_argument("--backup", type=Path, required=True)
    for p in (st, pr, rf, bk, pg, rs):
        p.add_argument("--execute", action="store_true", help="without it: report only")
    args = ap.parse_args()
    from app.log_redaction import configure_cli  # noqa: PLC0415 — CLI-only
    configure_cli()   # NOT a bare basicConfig: that printed a live provider key (2026-10-07)

    default_staging = barstore._path().parent / "bars_staging.db"
    if args.cmd == "plan":
        result = plan()
    elif args.cmd == "stage":
        result = stage(args.staging or default_staging, args.symbols, budget=args.budget,
                       incremental=args.incremental, execute=args.execute)
    elif args.cmd == "promote":
        result = promote(args.staging or default_staging, execute=args.execute)
    elif args.cmd == "refresh":
        result = refresh(budget=args.budget, execute=args.execute)
    elif args.cmd == "backup":
        result = backup(args.dest, execute=args.execute)
    elif args.cmd == "purge-legacy":
        result = purge_legacy(args.backup, execute=args.execute)
    else:
        result = restore_legacy(args.backup, execute=args.execute)
    print(json.dumps(result, indent=1, default=str))
    raise SystemExit(exit_code(args.cmd, result))


def exit_code(cmd: str, result: dict) -> int:
    """0 only when the command did everything asked: no stop, no failed or rejected series, no
    skipped purge, no unverified restore — so `refresh-data.sh`'s `|| log "!! … failed"` fires."""
    stage_out = result.get("stage") if cmd == "refresh" else result
    if cmd in ("stage", "refresh") and stage_out.get("execute") and (
            stage_out.get("stopped") or any(not r.get("ok") for r in stage_out.get("results", []))):
        return 1
    promote_out = result.get("promote") if cmd == "refresh" else result
    if cmd in ("promote", "refresh") and promote_out and promote_out.get("rejected"):
        return 1
    if cmd == "purge-legacy" and result.get("skipped"):
        return 1
    if cmd == "restore-legacy" and any(r.get("verified") is False for r in result["restored"]):
        return 1
    return 0


if __name__ == "__main__":
    main()
