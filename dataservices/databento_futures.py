"""The stored daily futures history from Databento: plan, price, import and read (MAR-118, owner decisions
2026-11-10: at least 5 years, the CME trading day, the volume roll).

What a stored bar is:
  * **One CME trading day** (`marketdata.candles.cme_day_window`: 17:00 CT the evening before to 16:00 CT),
    aggregated from Databento `ohlcv-1h` bars of ONE contract. Open is the first hour's open, close the last
    hour's close (the last trade, not the settlement: `close_basis`), high and low the extremes, volume the
    sum. `hours` counts the hourly bars: an hour without a trade has no bar (Databento convention), and a
    holiday session is short. A day with no hourly bar is not stored and is named in the import report.
  * **One contract a day**: the instrument that Databento's `<ROOT>.v.0` (volume roll) maps on the UTC date
    of the day's close. The roll is the vendor's declared mapping, read from `symbology.resolve`; this
    module computes no roll. The hourly bars are requested for that instrument only, so the evening of a
    roll day never mixes two contracts. `contract` is the raw code (for example `NQZ6`).
  * **Only closed days**: a day is planned only when its window ended before the plan was made and before
    the end of the vendor's `ohlcv-1h` data (`metadata.get_dataset_range`).
  * **The evening after a roll.** The contract of day D is fixed by the UTC date of D's close, so it also
    holds the evening of D-1 (from 17:00 CT), when that contract may still be the second month. If it
    traded thinly then, the bar opens at its first traded hour and `hours` is lower. This is the owner's
    rule (2026-11-10), not a missing read; `hours` stays visible.

The import is an operator CLI (`scripts/databento_futures_import.py`): `plan` reads free symbology and
metadata only and prices every request; `apply` buys exactly the planned requests, and only when their
summed price is at or below the owner's `max_usd`. Days already stored are not planned again.

The store is its own SQLite file next to the app database (`futures_daily.db`). `read_daily` is the series
as traded. `read_adjusted` is the ratio back-adjusted series (owner decision 2026-11-10) that
`market.futures_history` serves for NQ, ES, GC, 6E, 6B, YM, HG and SI (no selector since MAR-190 group 2).

The roll ratio is MEASURED, never assumed. For each change of contract in the stored series, `plan_rolls`
prices one request for the hours of BOTH contracts on the last CME day of the old one, and `apply_rolls`
stores the two closes of the last hour in which both traded. `read_adjusted` multiplies every bar before a
roll by `to_close / from_close`, so the newest contract keeps its prices as traded and a return across a roll
is a price move. A roll that is not measured ends the series: no bar before it is served.

The vendor's condition of a day is recorded, never assumed (owner decision 2026-11-11). `refresh_conditions`
stores the condition of each UTC date (free). `read_adjusted` serves a CME day only when every UTC date that
its window touches is `available`: a `degraded`, `pending`, `missing` or unrecorded day is omitted and named.
A roll ratio is measured on the last such day of the old contract.

A stored copy is not the vendor's data of today (owner decision 2026-11-11: import the day again). The
vendor names the date on which it last changed each UTC date. `restated_days` names each stored day with a
change on or after its purchase date, and `plan` buys such a day again. `plan_rolls` measures again a ratio
whose overlap day changed so. The vendor names a date, not a time, so a change on the purchase date itself
cannot be told from the first publication: such a day is bought one more time on a later date, never more.
"""
from __future__ import annotations

import math
import re
import sqlite3
import uuid
from collections.abc import Callable
from contextlib import closing
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from marketdata import candles
from marketdata.contract_identity import parse_contract_code
from providers.databento import futures_history as fh

#: YM joined in MAR-119 stage 2, after its first import and roll ratios (box 2026-11-15). HG joined in MAR-204
#: stage 2 (box 2026-11-15: 1291 days stored, 25 of 25 rolls measured). SI joined in MAR-227 (box 2026-11-19: 1303 days stored, 0.29 USD).
ROOTS = ("NQ", "ES", "GC", "6E", "6B", "YM", "HG", "SI")
#: A root that the operator imports by name only (`scripts/databento_futures_import.py --roots <ROOT>`), before
#: its first import. It is not in `ROOTS`, so the daily timer, the health check and `market.futures_history` do
#: not use it. CL is staged for the GEX scorecard only (owner approval 2026-11-23, MAR-228). Joining CL to
#: `ROOTS` is a separate owner decision. The CL curve in `CURVE_ROOTS` is a separate store.
STAGED_ROOTS: tuple[str, ...] = ("CL",)
#: The roots of the daily curve store (MAR-171) and the first day that is bought for it. Every futures root that
#: the system reads gets its curve (owner decision 2026-11-16: buy every curve that a symbol needs).
#: ZQ (30-day fed funds) joined for the rate-expectation input of MAR-177 (owner decision 2026-11-24, chat:
#: buy the full history, 4.15 USD quoted on 2026-11-13). Nothing reads it for a verdict yet.
CURVE_ROOTS: tuple[str, ...] = ("GC", "SI", "HG", "CL", "NG", "ES", "NQ", "YM", "6E", "6B", "ZN", "ZQ")
CURVE_START = "2010-06-06"
_CODE_CHUNK = 500
PROVIDER = "databento"
SERIES = "volume_front_month"
CLOSE_BASIS = "last_trade"
SERIES_ADJUSTED = "ratio_back_adjusted"
CONDITION_OK = "available"      # the one vendor condition of a UTC date that `read_adjusted` serves
#: `read_adjusted` serves the series only when its newest bar is one of this many newest closed CME trading
#: days. The vendor publishes a day some hours after its close, and the import buys a day only 24 hours after
#: its close (`MIN_AGE_HOURS`), so the newest closed day is often absent. An older store is stale: it is
#: refused, never served. 4, not 3 (owner decision 2026-11-11): with 3 and the 24-hour rule, the store was at
#: the limit from Tuesday to Friday, so one missed run made it stale.
MAX_LAG_TRADING_DAYS = 4
#: The largest distance of a roll ratio from 1 that `apply_rolls` stores. The ratio of two adjacent contracts
#: is the cost of carry of one roll period: about 1 % for an index future or gold, less for a currency.
#: A ratio beyond this bound is a bad print or a wrong contract, so the roll fails and is named.
MAX_ROLL_RATIO_DISTANCE = 0.05


class ImportRefused(RuntimeError):
    """`apply` did not buy anything, and why."""


class NoStoredSeries(RuntimeError):
    """The adjusted Databento series has nothing to serve for a root, and why: the store's own reason (no
    store, no stored day, a stale store). A typed refusal as `tickstream_daily.NoDailySeries` is: a reader
    degrades it, the breaker does not count it (a local store is not a provider in trouble), and its
    message is the reader's note."""
    kind = "no_daily_series"
    counts_toward_breaker = False
    user_facing = True

    def __init__(self, root: str, reason: str) -> None:
        super().__init__(f"Databento daily series, {root}: {reason}")
        self.root = root
        self.reason = reason


def root_of(symbol: str) -> str:
    """`GC=F` or `GC` → `GC`."""
    raw = (symbol or "").strip().upper()
    return raw[:-2] if raw.endswith("=F") else raw


def client() -> Any:
    """The Databento client of the import (`DATABENTO_API_KEY`). Raises `RuntimeError` without the key."""
    return fh.historical_client()


def default_path() -> Path:
    from config import get_settings
    return Path(get_settings().db_path).parent / "futures_daily.db"


def _connect(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(
        """CREATE TABLE IF NOT EXISTS futures_daily (
               root TEXT NOT NULL, day TEXT NOT NULL, contract TEXT NOT NULL, instrument_id INTEGER NOT NULL,
               open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
               volume REAL NOT NULL, hours INTEGER NOT NULL, provider TEXT NOT NULL, run_id TEXT NOT NULL,
               PRIMARY KEY (root, day)) WITHOUT ROWID""")
    # A planned day that got no hourly bar (a holiday, or no trade). Recorded so a later plan does not buy
    # the same empty day again.
    conn.execute(
        """CREATE TABLE IF NOT EXISTS futures_daily_empty (
               root TEXT NOT NULL, day TEXT NOT NULL, run_id TEXT NOT NULL,
               PRIMARY KEY (root, day)) WITHOUT ROWID""")
    conn.execute(
        """CREATE TABLE IF NOT EXISTS futures_daily_runs (
               run_id TEXT PRIMARY KEY, at TEXT NOT NULL, roots TEXT NOT NULL, days INTEGER NOT NULL,
               cost_usd REAL NOT NULL)""")
    # One row a change of contract in the stored series. `day` is the first day of the new contract,
    # `overlap_day` the last stored day of the old one. The closes are those of `hour_ts`, the last hour of
    # `overlap_day` in which both contracts traded; all three are NULL when no such hour exists (the roll
    # was read and cannot be measured, so it is not bought again).
    conn.execute(
        """CREATE TABLE IF NOT EXISTS futures_daily_rolls (
               root TEXT NOT NULL, day TEXT NOT NULL, from_contract TEXT NOT NULL, to_contract TEXT NOT NULL,
               overlap_day TEXT NOT NULL, hour_ts INTEGER, from_close REAL, to_close REAL, run_id TEXT NOT NULL,
               PRIMARY KEY (root, day)) WITHOUT ROWID""")
    # The vendor's condition of one UTC date of the dataset (`metadata.get_dataset_condition`), as last read.
    conn.execute(
        """CREATE TABLE IF NOT EXISTS futures_daily_condition (
               day TEXT PRIMARY KEY, condition TEXT NOT NULL, last_modified TEXT, read_at TEXT NOT NULL)
               WITHOUT ROWID""")
    # One row a day and a contract: the whole curve of the root, not only the front month (MAR-171).
    conn.execute(
        """CREATE TABLE IF NOT EXISTS futures_curve_daily (
               root TEXT NOT NULL, day TEXT NOT NULL, contract TEXT NOT NULL, instrument_id INTEGER NOT NULL,
               expiry TEXT NOT NULL, open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
               close REAL NOT NULL, volume REAL NOT NULL, run_id TEXT NOT NULL,
               PRIMARY KEY (root, day, contract)) WITHOUT ROWID""")
    return conn


def _connect_ro(path: Path) -> sqlite3.Connection:
    """A read-only connection for a request path: no table is made and nothing is written, so a read never
    changes the file that the operator CLI owns."""
    return sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)


def _expiry_on(parsed: Any, day: date) -> str | None:
    """The contract month `YYYY-MM` of a contract that has a bar on `day`, or None when it is before `day`.

    A contract with a bar has not expired, so its month is `day`'s month or later. A one-digit year takes
    the first year that ends in that digit and is not before `day`'s year. The parser picks the nearest
    year, which is wrong for a contract more than five years out. A month before `day`'s month in that
    year gives None. A two-digit year keeps the parser's month."""
    month = int(parsed.contract_month[5:7])
    if parsed.year_digits == 1:
        digit = int(parsed.contract_month[3])
        year = day.year + (digit - day.year) % 10
        if (year, month) < (day.year, day.month):
            return None
        return f"{year:04d}-{month:02d}"
    if (int(parsed.contract_month[:4]), month) < (day.year, day.month):
        return None
    return parsed.contract_month


def curve_rows(root: str, bars: list[dict], codes: dict[int, list[dict]]) -> tuple[list[dict], dict[str, int]]:
    """Map daily bars of a `.FUT` parent answer to curve rows. Pure.

    A bar is kept when its raw symbol is one outright contract of `root`. A spread or another root is
    rejected. The second value counts the rejected bars by reason."""
    rows: list[dict] = []
    rejected: dict[str, int] = {}

    def reject(reason: str) -> None:
        rejected[reason] = rejected.get(reason, 0) + 1

    for bar in bars:
        day = datetime.fromtimestamp(int(bar["ts_s"]), UTC).strftime("%Y-%m-%d")
        iid = int(bar["instrument_id"])
        try:
            code = fh.code_in(codes.get(iid, []), day, day)
        except ValueError:
            reject("no_raw_symbol")
            continue
        parsed = parse_contract_code(code, reference=date.fromisoformat(day))
        if parsed is None or parsed.root != root:
            reject("not_an_outright_of_root")
            continue
        expiry = _expiry_on(parsed, date.fromisoformat(day))
        if expiry is None:
            reject("expiry_before_bar")
            continue
        values = [bar[k] for k in ("open", "high", "low", "close", "volume")]
        if not all(isinstance(v, (int, float)) and math.isfinite(v) for v in values):
            reject("not_finite")
            continue
        rows.append({"day": day, "contract": code, "instrument_id": iid, "expiry": expiry,
                     "open": float(values[0]), "high": float(values[1]), "low": float(values[2]),
                     "close": float(values[3]), "volume": float(values[4])})
    return rows, rejected


def read_curve(root: str, path: Path | None = None) -> dict:
    """The stored daily curve of `root`, oldest day first. Read only: it never creates the file.

    It answers `ok: False` when the file, the table or the rows are absent, or when the read fails (the
    reason names the error type only)."""
    none = {"ok": False, "reason": f"no curve stored for {root}"}
    p = Path(path) if path is not None else default_path()
    if not p.exists():
        return none
    try:
        with closing(_connect_ro(p)) as conn:
            found = conn.execute(
                "SELECT day, contract, expiry, close, volume FROM futures_curve_daily WHERE root=? "
                "ORDER BY day, contract", (root,)).fetchall()
    except sqlite3.Error as exc:
        if isinstance(exc, sqlite3.OperationalError) and "no such table" in str(exc):
            return none
        return {"ok": False, "reason": f"the curve store of {root} could not be read ({type(exc).__name__})"}
    if not found:
        return none
    return {"ok": True, "root": root, "provider": PROVIDER, "close_basis": CLOSE_BASIS,
            "rows": [{"day": d, "contract": c, "expiry": e, "close": cl, "volume": v}
                     for d, c, e, cl, v in found]}


def read_curve_day(root: str, on_or_before: str | None = None, path: Path | None = None) -> dict:
    """The stored curve of `root` on one day: the newest stored day, or the newest day not after
    `on_or_before` (`YYYY-MM-DD`). Read only: it never creates the file (MAR-256).

    It answers `ok: False` when the file, the table or the rows are absent, or when the read fails (the
    reason names the error type only). The day is the vendor's UTC date of the daily bars."""
    none = {"ok": False, "reason": f"no curve stored for {root}"
            + (f" on or before {on_or_before}" if on_or_before else "")}
    p = Path(path) if path is not None else default_path()
    if not p.exists():
        return none
    try:
        with closing(_connect_ro(p)) as conn:
            if on_or_before:
                row = conn.execute("SELECT MAX(day) FROM futures_curve_daily WHERE root=? AND day<=?",
                                   (root, on_or_before)).fetchone()
            else:
                row = conn.execute("SELECT MAX(day) FROM futures_curve_daily WHERE root=?", (root,)).fetchone()
            day = row[0] if row and row[0] else None
            found = [] if day is None else conn.execute(
                "SELECT contract, expiry, close, volume FROM futures_curve_daily WHERE root=? AND day=? "
                "ORDER BY expiry, contract", (root, day)).fetchall()
    except sqlite3.Error as exc:
        if isinstance(exc, sqlite3.OperationalError) and "no such table" in str(exc):
            return none
        return {"ok": False, "reason": f"the curve store of {root} could not be read ({type(exc).__name__})"}
    if not found:
        return none
    return {"ok": True, "root": root, "day": day, "provider": PROVIDER, "dataset": fh.DATASET,
            "schema": fh.CURVE_SCHEMA, "close_basis": CLOSE_BASIS,
            "rows": [{"contract": c, "expiry": e, "close": cl, "volume": v} for c, e, cl, v in found]}


def newest_contract(root: str, path: Path | None = None) -> dict | None:
    """The contract of the newest stored day of `root`, as `{"day", "contract"}`, or None. FREE: the store only.

    MAR-256 choice 4 (owner decision 2026-11-24): the entry plan compares it with the contract of its own
    bars and labels a difference. A missing store, a store fault or no stored day answers None, so a caller
    labels nothing that it did not read."""
    p = Path(path) if path is not None else default_path()
    if not p.exists():
        return None
    try:
        with closing(_connect_ro(p)) as conn:
            row = conn.execute("SELECT day, contract FROM futures_daily WHERE root=? ORDER BY day DESC LIMIT 1",
                               (root,)).fetchone()
    except sqlite3.Error:
        return None
    return {"day": row[0], "contract": row[1]} if row else None


def stored_coverage(path: Path | None = None) -> list[dict] | None:
    """Per root: the first and last stored day and the count of stored days, by root name. None when the
    store file does not exist. Read-only (Settings → Data Sources, MAR-146)."""
    p = Path(path) if path is not None else default_path()
    if not p.exists():
        return None
    with closing(_connect_ro(p)) as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='futures_daily'").fetchone():
            return []
        rows = conn.execute("SELECT root, MIN(day), MAX(day), COUNT(*) FROM futures_daily GROUP BY root "
                            "ORDER BY root").fetchall()
    return [{"root": r[0], "first": r[1], "last": r[2], "days": r[3]} for r in rows]


def stored_days(root: str, path: Path | None = None) -> set[str]:
    """The days of `root` already decided: stored with a bar, or recorded as empty by an earlier import."""
    p = Path(path) if path is not None else default_path()
    if not p.exists():
        return set()
    with closing(_connect(p)) as conn:
        return {r[0] for r in conn.execute(
            "SELECT day FROM futures_daily WHERE root=? UNION SELECT day FROM futures_daily_empty WHERE root=?",
            (root, root))}


def _iso(ts_s: int) -> str:
    return datetime.fromtimestamp(ts_s, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _years_back(day: date, years: int) -> date:
    """The same calendar date `years` back (28 February for a 29 February)."""
    try:
        return day.replace(year=day.year - years)
    except ValueError:
        return day.replace(year=day.year - years, day=28)


def _closed_days(first: date, last: date, now_s: int) -> list[date]:
    out, d = [], first
    while d <= last:
        w = candles.cme_day_window(d)
        if w is not None and w[1] <= now_s:
            out.append(d)
        d += timedelta(days=1)
    return out


def _instrument_on(intervals: list[dict], day: date) -> int | None:
    key = day.isoformat()
    for iv in intervals:
        if iv["d0"] <= key < iv["d1"]:
            return iv["instrument_id"]
    return None


def _segments(days: list[date], closed: list[date], intervals: list[dict]) -> tuple[list[dict], list[str]]:
    """Runs of planned days mapped to one instrument, and the days that no interval maps. A run holds
    adjacent closed days only: a stored or unmapped day between two planned days ends the run, so a
    request never buys the hours of a day that is not planned."""
    position = {d: i for i, d in enumerate(closed)}
    segments: list[dict] = []
    unmapped: list[str] = []
    current: dict | None = None
    for d in days:
        iid = _instrument_on(intervals, d)
        if iid is None:
            unmapped.append(d.isoformat())
            current = None
            continue
        if (current is not None and current["instrument_id"] == iid
                and position[current["days"][-1]] + 1 == position[d]):
            current["days"].append(d)
        else:
            current = {"instrument_id": iid, "days": [d]}
            segments.append(current)
    return segments, unmapped


_CASE = re.compile(r"[a-z0-9_]{1,64}")


def _failure(exc: Exception) -> dict:
    """What a plan records of a failed root. It is the type, the HTTP status when the vendor gave one, and
    the vendor's error case (for example `data_end_after_available_end`). The case is recorded only when it
    is a plain identifier, so the cause of a 422 is readable from the plan. The vendor's message is never
    recorded: no key, no free text. This function never raises."""
    out: dict = {"error": type(exc).__name__}
    try:
        status = getattr(exc, "http_status", None)
        if isinstance(status, int):
            out["error_status"] = status
        body = getattr(exc, "json_body", None)
        detail = body.get("detail") if isinstance(body, dict) else None
        case = detail.get("case") if isinstance(detail, dict) else None
        if isinstance(case, str) and _CASE.fullmatch(case):
            out["error_case"] = case
    except Exception:  # noqa: BLE001 — a record of a failure is never a new failure
        pass
    return out


def _tell(progress: Callable[[str], None] | None, line: str) -> None:
    """One progress line. A closed output never ends the plan."""
    if progress is not None:
        try:
            progress(line)
        except OSError:
            pass


def _iso_date(value: Any) -> str | None:
    """The `YYYY-MM-DD` start of a vendor date or of a stored run time, or None when it is not one."""
    text = str(value or "")[:10]
    try:
        date.fromisoformat(text)
    except ValueError:
        return None
    return text


def _changed_after(modified: dict[str, Any], day: str, bought: str | None, today: str) -> str | None:
    """The first UTC date of the CME day `day` that the vendor changed on or after the purchase date
    `bought`, or None. A date with no vendor change date decides nothing. `bought` None is a purchase with
    no recorded time: it is older than every change. A change on the purchase date counts only from the
    next date (`today` after `bought`), so one run never buys the same day twice. A change date after `today`
    decides nothing until that date."""
    for d in utc_dates(day):
        changed = _iso_date(modified.get(d))
        if changed is None or changed > today:
            continue
        if bought is None or changed > bought or (changed == bought and today > bought):
            return d
    return None


def _modified(conn: sqlite3.Connection) -> dict[str, Any]:
    return dict(conn.execute("SELECT day, last_modified FROM futures_daily_condition"))


def restated_days(root: str, *, now_s: int | None = None, path: Path | None = None) -> list[str]:
    """The decided days of `root` that the vendor changed on or after their purchase date (`_changed_after`),
    oldest first: a day stored with a bar, and a day recorded as empty (the vendor can fill it later). The
    change dates are those of the last `refresh_conditions`. A store that does not exist has none."""
    p = Path(path) if path is not None else default_path()
    if not p.exists():
        return []
    now = int(datetime.now(UTC).timestamp()) if now_s is None else now_s
    today = datetime.fromtimestamp(now, UTC).date().isoformat()
    with closing(_connect(p)) as conn:
        modified = _modified(conn)
        bought = _decided(conn, root)
    return [day for day, at in bought if _changed_after(modified, day, _iso_date(at), today) is not None]


def _decided(conn: sqlite3.Connection, root: str) -> list[tuple[str, Any]]:
    """`(day, time of the run that decided it)` for each stored or empty day of `root`, oldest first."""
    return conn.execute(
        "SELECT d.day, u.at FROM (SELECT day, run_id FROM futures_daily WHERE root=? UNION ALL "
        "SELECT day, run_id FROM futures_daily_empty WHERE root=?) d "
        "LEFT JOIN futures_daily_runs u ON u.run_id = d.run_id ORDER BY d.day", (root, root)).fetchall()


def change_date_unknown(root: str, *, path: Path | None = None) -> int:
    """The count of decided days of `root` with a UTC date that has no usable vendor change date. Such a
    day is never named by `restated_days`: no evidence of a change is not evidence of none, so the plan
    names the count."""
    p = Path(path) if path is not None else default_path()
    if not p.exists():
        return 0
    with closing(_connect(p)) as conn:
        modified = _modified(conn)
        days = [day for day, _at in _decided(conn, root)]
    return sum(1 for day in days if any(_iso_date(modified.get(d)) is None for d in utc_dates(day)))


#: The age below which the vendor prices a day about 71 times higher (owner decision 2026-11-11: the import
#: buys a day after this age). MEASURED on the box 2026-11-11 08:42Z, same contract, same window length:
#: the CME day 2026-11-09 (closed 34.7 h before) cost 0.000228 USD and the day 2026-11-10 (closed 10.7 h
#: before) cost 0.016251 USD. The limit of 24 h is the vendor's documented one ("within the last 24
#: hours"); it is DECLARED, not measured.
MIN_AGE_HOURS = 24.0


def plan(client: Any, roots: tuple[str, ...] = ROOTS, *, years: int = 5, now_s: int | None = None,
         path: Path | None = None, progress: Callable[[str], None] | None = None,
         min_age_s: int = 0) -> dict:
    """Every request to buy for `roots` over `years` back, with its price. FREE: symbology and metadata
    only, nothing billable. A stored day that the vendor changed after its purchase (`restated_days`) is
    planned again and named in `restated`. A root that fails is recorded with the failure type (and the HTTP status when
    the vendor gave one) and none of its requests enters the plan. `progress` gets one line a root.
    A day whose window ended less than `min_age_s` before now is not planned, and a later plan takes the day.
    The root names the count of such NEW days in `too_new`. A restated stored day of that age is not counted
    there, and not in `restated`: it is bought again on the next run."""
    now = int(datetime.now(UTC).timestamp()) if now_s is None else now_s
    today = datetime.fromtimestamp(now, UTC).date()
    first = _years_back(today, years)
    out: dict = {"roll": fh.continuous_symbol("ROOT"), "schema": fh.SCHEMA, "dataset": fh.DATASET,
                 "years": years, "from": first.isoformat(), "to": today.isoformat(),
                 "roots": [], "requests": [], "total_usd": 0.0}
    if min_age_s:
        out["min_age_hours"] = round(min_age_s / 3600, 2)
    try:
        # A day is planned only when its window ended before the vendor's data end: a day the vendor has not
        # published yet would read as empty and be recorded as a day without a trade.
        data_end = fh.data_end_s(client)
    except Exception as exc:  # noqa: BLE001 — recorded by type only
        out["error"] = type(exc).__name__
        return out
    out["data_end"] = _iso(data_end)
    for root in roots:
        entry: dict = {"root": root}
        out["roots"].append(entry)
        try:
            have = stored_days(root, path)
            published = _closed_days(first, today, min(now, data_end))
            closed = _closed_days(first, today, min(now - min_age_s, data_end))
            again = set(restated_days(root, now_s=now, path=path))
            days = [d for d in closed if d.isoformat() not in have or d.isoformat() in again]
            entry.update({"already_stored": len(have), "to_import": len(days)})
            too_new = [d for d in published[len(closed):] if d.isoformat() not in have]
            if too_new:
                entry["too_new"] = len(too_new)
            if again:
                entry["restated"] = [d.isoformat() for d in days if d.isoformat() in again]
            unknown = change_date_unknown(root, path=path)
            if unknown:
                entry["change_date_unknown"] = unknown
            if not days:
                _tell(progress, f"{root}: nothing to import, {len(have)} day(s) already decided")
                continue
            intervals = fh.front_month_map(client, root, days[0].isoformat(),
                                           (days[-1] + timedelta(days=1)).isoformat())
            segments, unmapped = _segments(days, closed, intervals)
            entry["unmapped_days"] = unmapped
            codes = fh.contract_codes(client, [seg["instrument_id"] for seg in segments], days[0].isoformat(),
                                      (days[-1] + timedelta(days=1)).isoformat())
            planned: list[dict] = []
            for seg in segments:
                lo = candles.cme_day_window(seg["days"][0])[0]
                hi = candles.cme_day_window(seg["days"][-1])[1]
                contract = fh.code_in(codes[seg["instrument_id"]], seg["days"][0].isoformat(),
                                      seg["days"][-1].isoformat())
                req = fh.hourly_request(seg["instrument_id"], _iso(lo), _iso(hi))
                cost = fh.cost_usd(client, req)
                if not math.isfinite(cost) or cost < 0:
                    raise ValueError("the vendor price is not a finite amount")
                planned.append({"root": root, "contract": contract, "instrument_id": seg["instrument_id"],
                                "days": [d.isoformat() for d in seg["days"]],
                                "restated": [d.isoformat() for d in seg["days"] if d.isoformat() in again],
                                "request": req, "cost_usd": round(cost, 6)})
            # Only a root that planned in full enters the plan: a part of a root is never priced or bought.
            out["requests"] += planned
            entry["cost_usd"] = round(sum(r["cost_usd"] for r in planned), 6)
            out["total_usd"] = round(out["total_usd"] + entry["cost_usd"], 6)
        except Exception as exc:  # noqa: BLE001 — type, status and case only: no key, no vendor text
            entry.update(_failure(exc))
        _tell(progress, f"{root}: " + (f"failed ({entry['error']})" if entry.get("error") else
                                       f"{entry.get('to_import', 0)} day(s) to import, "
                                       f"{entry.get('cost_usd', 0.0)} USD"))
    return out


def aggregate(hours: list[dict], days: list[str], instrument_id: int) -> tuple[list[dict], list[dict]]:
    """CME day bars from the hourly bars of one instrument, for the planned `days` only, and the planned
    days that got none. Raises `ValueError` when a bar names another instrument."""
    by_day: dict[str, list[dict]] = {}
    for h in hours:
        if h["instrument_id"] != instrument_id:
            raise ValueError(f"an hourly bar of instrument {h['instrument_id']} in the request for {instrument_id}")
        d = candles.cme_trading_day(h["ts_s"])
        if d is not None and d.isoformat() in days:
            by_day.setdefault(d.isoformat(), []).append(h)
    rows, missing = [], []
    for day in days:
        hs = sorted(by_day.get(day, []), key=lambda h: h["ts_s"])
        if not hs:
            missing.append({"day": day, "reason": "no hourly bar in the CME day"})
            continue
        rows.append({"day": day, "open": hs[0]["open"], "high": max(h["high"] for h in hs),
                     "low": min(h["low"] for h in hs), "close": hs[-1]["close"],
                     "volume": sum(h["volume"] for h in hs), "hours": len(hs)})
    return rows, missing


def apply(client: Any, planned: dict, *, max_usd: float, path: Path | None = None) -> dict:
    """Buy the planned requests and store their CME day bars. Refuses before any purchase when the summed
    price of the requests is not a finite amount at or below `max_usd`. Each request is written in its own
    transaction, so a failure keeps what was stored before it, and a rerun of `plan` plans only what is
    still missing. A request that returns no hourly bar at all is a failure, never a run of empty days. The
    one exception is a request that holds only days bought again (`restated`): the vendor's answer of today
    has no hour of them, so each keeps no bar of the older copy and is recorded as empty. The time of the run
    is stored before the first purchase, so a vendor change during the run is never older than it."""
    requests = list(planned.get("requests", []))
    costs = [float(r.get("cost_usd", math.nan)) for r in requests]
    if any(not math.isfinite(c) or c < 0 for c in costs):
        raise ImportRefused("a planned request has no finite price of 0 or more")
    total = sum(costs)
    if not (math.isfinite(max_usd) and max_usd >= 0):
        raise ImportRefused("max_usd is not a finite amount of 0 or more")
    if not (math.isfinite(total) and total <= max_usd):
        raise ImportRefused(f"the plan costs {round(total, 6)} USD, not at or below max_usd {max_usd}")
    p = Path(path) if path is not None else default_path()
    run_id = f"dbf_{uuid.uuid4().hex[:16]}"
    report: dict = {"run_id": run_id, "stored": 0, "missing": [], "failed": [], "cost_usd": 0.0}
    roots = ",".join(sorted({i["root"] for i in requests}))
    with closing(_connect(p)) as conn:
        with conn:
            conn.execute("INSERT INTO futures_daily_runs VALUES (?,?,?,?,?)",
                         (run_id, datetime.now(UTC).isoformat(), roots, 0, 0.0))
        for item in requests:
            # Billed when the vendor answers, whatever happens after: counted before the parse.
            failure = {"root": item["root"], "contract": item["contract"], "days": len(item["days"]),
                       "planned_cost_usd": item["cost_usd"]}
            try:
                frame = fh.hourly_answer(client, item["request"])
            except Exception as exc:  # noqa: BLE001 — recorded by type only
                report["failed"].append({**failure, "error": type(exc).__name__})
                continue
            report["cost_usd"] = round(report["cost_usd"] + float(item["cost_usd"]), 6)
            try:
                hours = fh.hourly_rows(frame)
                if not hours and set(item["days"]) != set(item.get("restated") or []):
                    raise LookupError("the request returned no hourly bar")
                rows, missing = aggregate(hours, item["days"], item["instrument_id"])
                with conn:
                    conn.executemany(
                        "INSERT OR REPLACE INTO futures_daily VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                        [(item["root"], r["day"], item["contract"], item["instrument_id"], r["open"], r["high"],
                          r["low"], r["close"], r["volume"], r["hours"], PROVIDER, run_id) for r in rows])
                    conn.executemany("INSERT OR REPLACE INTO futures_daily_empty VALUES (?,?,?)",
                                     [(item["root"], m["day"], run_id) for m in missing])
                    # A day bought again that now has no hourly bar keeps no bar of the older copy.
                    conn.executemany("DELETE FROM futures_daily WHERE root=? AND day=?",
                                     [(item["root"], m["day"]) for m in missing])
                    conn.executemany("DELETE FROM futures_daily_empty WHERE root=? AND day=?",
                                     [(item["root"], r["day"]) for r in rows])
            except Exception as exc:  # noqa: BLE001 — billed, nothing stored; a rerun buys it again
                report["failed"].append({**failure, "error": type(exc).__name__, "billed": True})
                continue
            report["stored"] += len(rows)
            report["missing"] += [{"root": item["root"], **m} for m in missing]
        with conn:
            conn.execute("UPDATE futures_daily_runs SET days=?, cost_usd=? WHERE run_id=?",
                         (report["stored"], report["cost_usd"], run_id))
    return report


def _newest_curve_day(root: str, path: Path | None) -> str | None:
    """The newest day of `root` in the curve table. Read only: it never creates the file. None only when the
    file or the table is absent or the root has no row. Any other read error is raised, so a plan never
    buys the whole history again because of a locked or damaged file."""
    p = Path(path) if path is not None else default_path()
    if not p.exists():
        return None
    try:
        with closing(_connect_ro(p)) as conn:
            row = conn.execute("SELECT MAX(day) FROM futures_curve_daily WHERE root=?", (root,)).fetchone()
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc):
            return None
        raise
    return row[0] if row and row[0] else None


def plan_curve(client: Any, roots: tuple[str, ...] = CURVE_ROOTS, *, now_s: int | None = None,
               path: Path | None = None) -> dict:
    """One `ohlcv-1d` parent request a root, with its price. FREE: metadata only, nothing billable.

    A request starts the day after the newest stored curve day, or at `CURVE_START`. It ends before the
    earlier of today (UTC) and the UTC date of the vendor data end of `ohlcv-1d`. A root with no day to buy
    gets no request. A root that fails gets the failure type and no request."""
    now = int(datetime.now(UTC).timestamp()) if now_s is None else now_s
    today = datetime.fromtimestamp(now, UTC).date()
    out: dict = {"schema": fh.CURVE_SCHEMA, "dataset": fh.DATASET, "roots": [], "requests": [], "total_usd": 0.0}
    try:
        data_end = fh.data_end_s(client, schema=fh.CURVE_SCHEMA)
    except Exception as exc:  # noqa: BLE001 — recorded by type only
        out["error"] = type(exc).__name__
        return out
    out["data_end"] = _iso(data_end)
    to = min(today, datetime.fromtimestamp(data_end, UTC).date()).isoformat()
    for root in roots:
        entry: dict = {"root": root}
        out["roots"].append(entry)
        try:
            newest = _newest_curve_day(root, path)
            first = (date.fromisoformat(newest) + timedelta(days=1)).isoformat() if newest else CURVE_START
            entry.update({"newest_stored": newest, "from": first, "to": to})
            if first >= to:
                entry["cost_usd"] = 0.0
                continue
            req = fh.curve_request(root, first, to)
            cost = fh.cost_usd(client, req)
            if not math.isfinite(cost) or cost < 0:
                raise ValueError("the vendor price is not a finite amount")
            entry["cost_usd"] = round(cost, 6)
            out["requests"].append({"root": root, "from": first, "to": to, "request": req,
                                    "cost_usd": round(cost, 6)})
            out["total_usd"] = round(out["total_usd"] + round(cost, 6), 6)
        except Exception as exc:  # noqa: BLE001 — type, status and case only: no key, no vendor text
            entry.update(_failure(exc))
    return out


def _curve_codes(client: Any, instrument_ids: list[int], start: str, end: str) -> dict[int, list[dict]]:
    """The raw symbols of `instrument_ids`, asked in chunks of at most `_CODE_CHUNK` ids. An id with no code
    is left out: its bars are counted as `no_raw_symbol`, and the bought answer is not thrown away."""
    ids = list(dict.fromkeys(instrument_ids))
    codes: dict[int, list[dict]] = {}
    for i in range(0, len(ids), _CODE_CHUNK):
        codes.update(fh.contract_codes(client, ids[i:i + _CODE_CHUNK], start, end, require_all=False))
    return codes


def _unique_contract_days(rows: list[dict], rejected: dict[str, int]) -> list[dict]:
    """The rows with one bar for each (day, contract). A pair with two bars is dropped whole and counted
    as `duplicate_contract_day`, because the vendor data does not say which bar is right."""
    seen: dict[tuple[str, str], int] = {}
    for r in rows:
        key = (r["day"], r["contract"])
        seen[key] = seen.get(key, 0) + 1
    dropped = sum(n for n in seen.values() if n > 1)
    if dropped:
        rejected["duplicate_contract_day"] = rejected.get("duplicate_contract_day", 0) + dropped
    return [r for r in rows if seen[(r["day"], r["contract"])] == 1]


def apply_curve(client: Any, planned: dict, *, max_usd: float, path: Path | None = None) -> dict:
    """Buy the planned curve requests and store their daily bars. Refuses before any purchase when the
    summed price is not a finite amount at or below `max_usd`. Each root is one transaction, so a failure
    keeps what was stored before it. A request that returns no bar is a billed failure and stores nothing.
    The vendor bills when it answers, so a failure after the answer is recorded with `billed`."""
    requests = list(planned.get("requests", []))
    costs = [float(r.get("cost_usd", math.nan)) for r in requests]
    if any(not math.isfinite(c) or c < 0 for c in costs):
        raise ImportRefused("a planned request has no finite price of 0 or more")
    total = sum(costs)
    if not (math.isfinite(max_usd) and max_usd >= 0):
        raise ImportRefused("max_usd is not a finite amount of 0 or more")
    if not (math.isfinite(total) and total <= max_usd):
        raise ImportRefused(f"the plan costs {round(total, 6)} USD, not at or below max_usd {max_usd}")
    p = Path(path) if path is not None else default_path()
    run_id = f"dbf_{uuid.uuid4().hex[:16]}"
    report: dict = {"run_id": run_id, "stored": 0, "days": 0, "rejected": {}, "failed": [], "cost_usd": 0.0}
    if not requests:
        # MAR-207: a plan with nothing to buy writes no run row.
        report["run_id"] = None
        return report
    roots = ",".join("curve:" + r for r in sorted({i["root"] for i in requests}))
    #: (root, day) pairs stored: `futures_daily_runs.days` counts days, not contract-days (MAR-207).
    days: set[tuple[str, str]] = set()
    with closing(_connect(p)) as conn:
        with conn:
            conn.execute("INSERT INTO futures_daily_runs VALUES (?,?,?,?,?)",
                         (run_id, datetime.now(UTC).isoformat(), roots, 0, 0.0))
        for item in requests:
            failure = {"root": item["root"], "planned_cost_usd": item["cost_usd"]}
            try:
                frame = fh.hourly_answer(client, item["request"])
            except Exception as exc:  # noqa: BLE001 — recorded by type only
                report["failed"].append({**failure, "error": type(exc).__name__})
                continue
            # Billed when the vendor answers, whatever happens after: counted before the parse.
            report["cost_usd"] = round(report["cost_usd"] + float(item["cost_usd"]), 6)
            try:
                bars = fh.hourly_rows(frame)
                if not bars:
                    raise LookupError("the request returned no bar")
                codes = _curve_codes(client, [b["instrument_id"] for b in bars], item["from"], item["to"])
                rows, rejected = curve_rows(item["root"], bars, codes)
                rows = _unique_contract_days(rows, rejected)
                with conn:
                    conn.executemany(
                        "INSERT OR REPLACE INTO futures_curve_daily VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        [(item["root"], r["day"], r["contract"], r["instrument_id"], r["expiry"], r["open"],
                          r["high"], r["low"], r["close"], r["volume"], run_id) for r in rows])
            except Exception as exc:  # noqa: BLE001 — billed, nothing stored; a rerun buys it again
                report["failed"].append({**failure, "error": type(exc).__name__, "billed": True})
                continue
            report["stored"] += len(rows)
            days.update((item["root"], r["day"]) for r in rows)
            for reason, n in rejected.items():
                report["rejected"][reason] = report["rejected"].get(reason, 0) + n
        report["days"] = len(days)
        with conn:
            conn.execute("UPDATE futures_daily_runs SET days=?, cost_usd=? WHERE run_id=?",
                         (report["days"], report["cost_usd"], run_id))
    return report


def read_daily(root: str, first: date, last: date, path: Path | None = None) -> dict:
    """The stored bars of `root` for `first..last`, oldest first. The first bar of a new contract carries
    `_roll_before: True`: a return across it mixes two contracts and is not a price move."""
    base = {"root": root, "rows": [], "series": SERIES, "close_basis": CLOSE_BASIS, "provider": PROVIDER}
    p = Path(path) if path is not None else default_path()
    if not p.exists():
        return {**base, "ok": False, "reason": "the Databento futures store does not exist on this box"}
    try:
        with closing(_connect_ro(p)) as conn:
            cur = conn.execute(
                "SELECT day, contract, open, high, low, close, volume, hours FROM futures_daily "
                "WHERE root=? AND day>=? AND day<=? ORDER BY day", (root, first.isoformat(), last.isoformat()))
            rows, previous = [], None
            for day, contract, o, h, lo, c, v, n in cur:
                row = {"date": day, "open": o, "high": h, "low": lo, "close": c, "volume": v,
                       "contract": contract, "hours": n, "_provider": PROVIDER, "_series": SERIES,
                       "_close_basis": CLOSE_BASIS}
                if previous is not None and contract != previous:
                    row["_roll_before"] = True
                rows.append(row)
                previous = contract
    except sqlite3.Error as exc:      # a store fault: its type only, never a path
        return {**base, "ok": False, "reason": f"the Databento futures store read failed ({type(exc).__name__})"}
    if not rows:
        return {**base, "ok": False, "reason": f"no stored Databento day of {root} in the range"}
    return {**base, "ok": True, "rows": rows}


# --- the roll ratios and the adjusted series ----------------------------------------------------------- #

def utc_dates(day: str) -> list[str]:
    """The UTC dates that the CME trading-day window of `day` touches."""
    window = candles.cme_day_window(date.fromisoformat(day))
    if window is None:
        return []
    d, last = datetime.fromtimestamp(window[0], UTC).date(), datetime.fromtimestamp(window[1] - 1, UTC).date()
    out = []
    while d <= last:
        out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def day_start_s(day: str) -> int | None:
    """The UTC start (epoch seconds) of the stored CME day `day`, or None when it is not a CME trading day.
    The stored series keeps the CME day rule (`cme_day`), so a reader of its days asks here, not the old
    CME-day reader in `marketdata/candles.py` (MAR-302 design 6.2)."""
    window = candles.cme_day_window(date.fromisoformat(day))
    return None if window is None else window[0]


def contract_ranges(root: str, *, path: Path | None = None) -> list[dict]:
    """Each front contract of `root` in `futures_daily`, oldest first, with its first and last stored day and
    a UTC request window of whole UTC dates: from 00:00Z of the day before the first CME day (the evening on
    which it opens) to 00:00Z of the day after the last one. A UTC-day row then has all its hours (design
    6.2, C2). Empty without a store."""
    p = Path(path) if path is not None else default_path()
    if not p.exists():
        return []
    with closing(_connect_ro(p)) as conn:
        rows = conn.execute("SELECT contract, instrument_id, MIN(day), MAX(day) FROM futures_daily WHERE root=? "
                            "GROUP BY contract, instrument_id ORDER BY MIN(day)", (root,)).fetchall()
    out = []
    for contract, iid, first, last in rows:
        start = date.fromisoformat(first) - timedelta(days=1)
        end = date.fromisoformat(last) + timedelta(days=1)
        out.append({"root": root, "contract": contract, "instrument_id": int(iid), "first": first, "last": last,
                    "start": f"{start.isoformat()}T00:00:00Z", "end": f"{end.isoformat()}T00:00:00Z"})
    return out


def day_fault(conditions: dict[str, str], day: str) -> str | None:
    """None when the vendor names every UTC date of the CME day `day` `available`. Else the reason the day
    is not served: the first date with another condition, or with no recorded condition (unverified is not
    available)."""
    dates = utc_dates(day)
    if not dates:
        return f"{day} is not a CME trading day"
    for d in dates:
        condition = conditions.get(d)
        if condition is None:
            return f"the vendor condition of {d} is not recorded"
        if condition != CONDITION_OK:
            return f"the vendor names {d} {condition}"
    return None


def _conditions(conn: sqlite3.Connection) -> dict[str, str]:
    return dict(conn.execute("SELECT day, condition FROM futures_daily_condition"))


def refresh_conditions(client: Any, *, path: Path | None = None) -> dict:
    """Read the vendor's condition of each UTC date from 3 days before the first stored day to the end of
    the dataset, and store it. FREE: metadata only. Every date in the answer is written again, so a
    condition that the vendor changed is the new one. Returns the count, the dates that are not
    `available`, and `unrecorded`: the UTC dates of stored days that still have no record (such a day is
    not served). Raises `ValueError` for an empty answer: no answer is not a clean answer. A store that does
    not exist or holds no day is left as it is."""
    p = Path(path) if path is not None else default_path()
    if not p.exists():
        return {"dates": 0, "not_available": [], "unrecorded": []}
    with closing(_connect(p)) as conn:
        first = conn.execute("SELECT min(day) FROM futures_daily").fetchone()[0]
        if first is None:
            return {"dates": 0, "not_available": [], "unrecorded": []}
        start = (date.fromisoformat(first) - timedelta(days=3)).isoformat()
        rows = fh.dataset_conditions(client, start)
        if not rows:
            raise ValueError("the vendor named no day condition")
        read_at = _iso(int(datetime.now(UTC).timestamp()))
        with conn:
            conn.executemany("INSERT OR REPLACE INTO futures_daily_condition VALUES (?,?,?,?)",
                             [(r["date"], r["condition"], r["last_modified"], read_at) for r in rows])
        recorded = set(_conditions(conn))
        needed = {d for (day,) in conn.execute("SELECT DISTINCT day FROM futures_daily") for d in utc_dates(day)}
    return {"dates": len(rows), "from": start, "to": max(r["date"] for r in rows),
            "not_available": [{"date": r["date"], "condition": r["condition"]} for r in rows
                              if r["condition"] != CONDITION_OK],
            "unrecorded": sorted(needed - recorded)}


def roll_overlaps(days: list[tuple[str, str]], conditions: dict[str, str]) -> dict[str, tuple[str, str, str | None]]:
    """For `(day, contract)` pairs in day order: each roll day → `(from_contract, to_contract, overlap_day)`.
    The overlap day is the last stored day of the old contract that the vendor names `available`, or None
    when the old contract has no such day. The planner and the reader both take the day from here, so a
    ratio holds only for the day it must be measured on."""
    out: dict[str, tuple[str, str, str | None]] = {}
    previous, last_ok = None, None
    for day, contract in days:
        if previous is not None and contract != previous:
            out[day] = (previous, contract, last_ok)
            last_ok = None
        if day_fault(conditions, day) is None:
            last_ok = day
        previous = contract
    return out


def _stored_rolls(conn: sqlite3.Connection, root: str) -> list[dict]:
    """Every change of contract in the stored series of `root`, oldest first. `overlap_day` is None for a
    roll whose old contract has no `available` stored day."""
    stored = conn.execute("SELECT day, contract, instrument_id FROM futures_daily WHERE root=? ORDER BY day",
                          (root,)).fetchall()
    ids = {(day, contract): int(iid) for day, contract, iid in stored}
    first_id: dict[str, int] = {}
    for _day, contract, iid in stored:
        first_id.setdefault(contract, int(iid))
    out = []
    for day, (old, new, overlap) in roll_overlaps([(d, c) for d, c, _ in stored], _conditions(conn)).items():
        out.append({"root": root, "day": day, "overlap_day": overlap, "from_contract": old, "to_contract": new,
                    "instrument_ids": (ids[(overlap, old)] if overlap else first_id[old], ids[(day, new)])})
    return out


def plan_rolls(client: Any, roots: tuple[str, ...] = ROOTS, *, now_s: int | None = None,
               path: Path | None = None, progress: Callable[[str], None] | None = None) -> dict:
    """Every request to buy so that each roll in the stored series has a measured ratio, with its price.
    FREE: metadata only. A roll already decided is not planned again, but for a ratio whose overlap day
    the vendor changed on or after the date of its measurement (`_changed_after`): it is measured again
    and named in `restated`. A ratio with no recorded time of measurement is older than every change. A
    root that fails is recorded by type and none of its requests enters the plan."""
    now = int(datetime.now(UTC).timestamp()) if now_s is None else now_s
    today = datetime.fromtimestamp(now, UTC).date().isoformat()
    out: dict = {"schema": fh.SCHEMA, "dataset": fh.DATASET, "roots": [], "requests": [], "total_usd": 0.0}
    p = Path(path) if path is not None else default_path()
    for root in roots:
        entry: dict = {"root": root}
        out["roots"].append(entry)
        try:
            restated: list[str] = []
            if not p.exists():
                rolls, decided = [], set()
            else:
                with closing(_connect(p)) as conn:
                    rolls = _stored_rolls(conn, root)
                    modified = _modified(conn)
                    decided = set()
                    for day, old, new, overlap, at in conn.execute(
                            "SELECT r.day, r.from_contract, r.to_contract, r.overlap_day, u.at "
                            "FROM futures_daily_rolls r LEFT JOIN futures_daily_runs u ON u.run_id = r.run_id "
                            "WHERE r.root=? ORDER BY r.day", (root,)):
                        if _changed_after(modified, overlap, _iso_date(at), today) is None:
                            decided.add((day, old, new, overlap))
                        else:
                            restated.append(day)
            # A stored ratio decides a roll only for the same two contracts and the same overlap day: a roll
            # whose contracts changed after a later import, or whose overlap day the vendor no longer names
            # `available`, is measured again.
            blocked = [r for r in rolls if r["overlap_day"] is None]
            todo = [r for r in rolls if r["overlap_day"] is not None and
                    (r["day"], r["from_contract"], r["to_contract"], r["overlap_day"]) not in decided]
            entry.update({"rolls": len(rolls), "already_decided": len(rolls) - len(todo) - len(blocked),
                          "to_measure": len(todo)})
            if blocked:
                entry["no_available_overlap_day"] = [r["day"] for r in blocked]
            measured_again = [r["day"] for r in todo if r["day"] in restated]
            if measured_again:
                entry["restated"] = measured_again
            planned: list[dict] = []
            for roll in todo:
                window = candles.cme_day_window(date.fromisoformat(roll["overlap_day"]))
                if window is None:
                    raise ValueError(f"{roll['overlap_day']} is not a CME trading day")
                req = fh.overlap_request(roll["instrument_ids"], _iso(window[0]), _iso(window[1]))
                cost = fh.cost_usd(client, req)
                if not math.isfinite(cost) or cost < 0:
                    raise ValueError("the vendor price is not a finite amount")
                planned.append({**roll, "instrument_ids": list(roll["instrument_ids"]), "request": req,
                                "cost_usd": round(cost, 6)})
            out["requests"] += planned
            entry["cost_usd"] = round(sum(r["cost_usd"] for r in planned), 6)
            out["total_usd"] = round(out["total_usd"] + entry["cost_usd"], 6)
        except Exception as exc:  # noqa: BLE001 — type, status and case only: no key, no vendor text
            entry.update(_failure(exc))
        _tell(progress, f"{root}: " + (f"failed ({entry['error']})" if entry.get("error") else
                                       f"{entry.get('to_measure', 0)} roll(s) to measure, "
                                       f"{entry.get('cost_usd', 0.0)} USD"))
    return out


def overlap_closes(hours: list[dict], instrument_ids: tuple[int, int]) -> tuple[int, float, float] | None:
    """`(hour_ts, from_close, to_close)` of the last hour in which both contracts have a bar, or None when
    no hour holds a trade of both. Raises `ValueError` for a bar of a third instrument, a close that is not a
    positive finite price, or a ratio more than `MAX_ROLL_RATIO_DISTANCE` from 1: a ratio is never built
    from it, and the roll fails where the operator sees it."""
    old, new = instrument_ids
    closes: dict[int, dict[int, float]] = {old: {}, new: {}}
    for h in hours:
        if h["instrument_id"] not in closes:
            raise ValueError(f"an hourly bar of instrument {h['instrument_id']} in the request for {old} and {new}")
        if h["volume"] > 0:           # an hour counts only when the contract traded in it
            closes[h["instrument_id"]][h["ts_s"]] = h["close"]
    common = sorted(set(closes[old]) & set(closes[new]))
    if not common:
        return None
    ts = common[-1]
    a, b = closes[old][ts], closes[new][ts]
    if not (math.isfinite(a) and math.isfinite(b) and a > 0 and b > 0):
        raise ValueError("a close of the overlap hour is not a positive finite price")
    if abs(b / a - 1) > MAX_ROLL_RATIO_DISTANCE:
        raise ValueError(f"the roll ratio {b / a:.6f} is more than {MAX_ROLL_RATIO_DISTANCE} from 1")
    return ts, a, b


def apply_rolls(client: Any, planned: dict, *, max_usd: float, path: Path | None = None) -> dict:
    """Buy the planned overlap requests and store the two closes of each roll. The same refusals as `apply`
    before any purchase. A request that returns no hourly bar at all is a failure and is not recorded; a
    request whose two contracts share no hour is recorded as a roll that cannot be measured."""
    requests = list(planned.get("requests", []))
    costs = [float(r.get("cost_usd", math.nan)) for r in requests]
    if any(not math.isfinite(c) or c < 0 for c in costs):
        raise ImportRefused("a planned request has no finite price of 0 or more")
    total = sum(costs)
    if not (math.isfinite(max_usd) and max_usd >= 0):
        raise ImportRefused("max_usd is not a finite amount of 0 or more")
    if not (math.isfinite(total) and total <= max_usd):
        raise ImportRefused(f"the plan costs {round(total, 6)} USD, not at or below max_usd {max_usd}")
    p = Path(path) if path is not None else default_path()
    run_id = f"dbr_{uuid.uuid4().hex[:16]}"
    report: dict = {"run_id": run_id, "measured": 0, "unmeasured": [], "failed": [], "cost_usd": 0.0}
    with closing(_connect(p)) as conn:
        # The time of the run, stored before the first purchase: `plan_rolls` compares it with the vendor's
        # change date of the overlap day, and a change during the run is never older than it.
        with conn:
            conn.execute("INSERT INTO futures_daily_runs VALUES (?,?,?,?,?)",
                         (run_id, datetime.now(UTC).isoformat(),
                          ",".join(sorted({i["root"] for i in requests})), 0, 0.0))
        for item in requests:
            name = {"root": item["root"], "day": item["day"], "from_contract": item["from_contract"],
                    "to_contract": item["to_contract"]}
            try:
                frame = fh.hourly_answer(client, item["request"])
            except Exception as exc:  # noqa: BLE001 — recorded by type only
                report["failed"].append({**name, "error": type(exc).__name__})
                continue
            report["cost_usd"] = round(report["cost_usd"] + float(item["cost_usd"]), 6)
            try:
                hours = fh.hourly_rows(frame)
                if not hours:
                    raise LookupError("the request returned no hourly bar")
                found = overlap_closes(hours, (item["instrument_ids"][0], item["instrument_ids"][1]))
                ts, a, b = found if found is not None else (None, None, None)
                with conn:
                    conn.execute("INSERT OR REPLACE INTO futures_daily_rolls VALUES (?,?,?,?,?,?,?,?,?)",
                                 (item["root"], item["day"], item["from_contract"], item["to_contract"],
                                  item["overlap_day"], ts, a, b, run_id))
            except Exception as exc:  # noqa: BLE001 — billed, nothing stored; a rerun buys it again
                report["failed"].append({**name, "error": type(exc).__name__, "billed": True})
                continue
            if found is None:
                report["unmeasured"].append({**name, "reason": "no hour in which both contracts traded"})
            else:
                report["measured"] += 1
        with conn:
            conn.execute("UPDATE futures_daily_runs SET days=?, cost_usd=? WHERE run_id=?",
                         (report["measured"], report["cost_usd"], run_id))
    return report


def _newest_closed_days(now_s: int, count: int) -> list[str]:
    """The `count` newest CME trading days whose window ended at or before `now_s`, newest first."""
    out: list[str] = []
    d = datetime.fromtimestamp(now_s, UTC).date() + timedelta(days=1)
    for _ in range(count * 7 + 14):
        w = candles.cme_day_window(d)
        if w is not None and w[1] <= now_s:
            out.append(d.isoformat())
            if len(out) == count:
                break
        d -= timedelta(days=1)
    return out


def store_health(root: str, *, now_s: int | None = None, path: Path | None = None) -> dict:
    """How near the adjusted series of `root` is to the staleness limit of `read_adjusted`. FREE: the store only.

    `state` is `ok`, `at_limit` (the newest served day is the oldest that the read still serves: one more
    missing day makes it stale) or `refused` (the read refuses the store, with its `reason`). `margin_days` is
    the count of newest closed CME days that can still be absent before the store is stale. A truncated series
    names its `unmeasured_roll`. Owner decision 2026-11-11: the daily import alerts on each state but `ok`."""
    now = int(datetime.now(UTC).timestamp()) if now_s is None else now_s
    out = read_adjusted(root, date.min, date.max, now_s=now, path=path)
    if not out["ok"]:
        return {"root": root, "state": "refused", "reason": out.get("reason") or "no served day"}
    newest = out["rows"][-1]["date"]
    closed = _newest_closed_days(now, MAX_LAG_TRADING_DAYS)
    margin = MAX_LAG_TRADING_DAYS - 1 - sum(1 for d in closed if d > newest)
    health = {"root": root, "state": "ok" if margin > 0 else "at_limit", "newest_served": newest,
              "margin_days": margin}
    if out.get("unmeasured_roll"):
        health["unmeasured_roll"] = out["unmeasured_roll"]
    return health


def read_adjusted(root: str, first: date, last: date, *, now_s: int | None = None,
                  path: Path | None = None, stale_check: bool = True) -> dict:
    """The ratio back-adjusted bars of `root` for `first..last`, oldest first.

    - A CME day is served only when the vendor names every UTC date of its window `available`
      (`day_fault`). Every other stored day in the range is in `omitted_days` with its reason.
    - The newest stored contract keeps its prices as traded (`_adjustment` 1.0). Each older contract's open,
      high, low and close are multiplied by the product of the measured roll ratios after it; volume is as
      traded. The factors come from the whole stored series, so they do not depend on `first` or `last`.
    - The first served bar of each new contract carries `_roll_seam`. A bar that follows omitted stored days
      carries `_gap_before`, their count.
    - A roll with no ratio measured for its two contracts on its overlap day (`roll_overlaps`) ends the
      series: `rows` starts at that roll, and `unmeasured_roll` and `coverage` (served bars over servable
      bars in the range) say so.
    - `ok: False` with a `reason` and no rows when the store is absent, cannot be read, serves no day, or its
      newest served day is older than the `MAX_LAG_TRADING_DAYS` newest closed CME days (a stale store is
      never served)."""
    base = {"root": root, "rows": [], "series": SERIES_ADJUSTED, "close_basis": CLOSE_BASIS, "provider": PROVIDER}
    raw = read_daily(root, date.min, date.max, path)
    if not raw["ok"]:
        return {**base, "ok": False, "reason": raw["reason"]}
    rows = raw["rows"]
    p = Path(path) if path is not None else default_path()
    conditions: dict[str, str] = {}
    ratios: dict[tuple, tuple] = {}
    try:
        with closing(_connect_ro(p)) as conn:
            # A table is made by the first `--rolls` run, so a store from before it has none: that is "no
            # record", not a fault. Every other store error is a fault and is answered as one.
            tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if "futures_daily_condition" in tables:
                conditions = _conditions(conn)
            if "futures_daily_rolls" in tables:
                ratios = {(day, old, new, overlap): (a, b) for day, old, new, overlap, a, b in conn.execute(
                    "SELECT day, from_contract, to_contract, overlap_day, from_close, to_close "
                    "FROM futures_daily_rolls WHERE root=?", (root,))}
    except sqlite3.Error as exc:
        return {**base, "ok": False, "reason": f"the Databento futures store read failed ({type(exc).__name__})"}
    faults = {r["date"]: day_fault(conditions, r["date"]) for r in rows}
    good = [r["date"] for r in rows if faults[r["date"]] is None]
    if not good:
        return {**base, "ok": False, "reason": ("no stored day has a recorded vendor condition of `available`: "
                                                "run the import with --rolls")}
    now = int(datetime.now(UTC).timestamp()) if now_s is None else now_s
    newest = _newest_closed_days(now, MAX_LAG_TRADING_DAYS)
    # `stale_check=False` is for the joined series only (`futures_daily_joined.read_joined`, MAR-292): it
    # applies the same staleness limit to the newest day of the WHOLE joined series instead.
    if stale_check and (len(newest) < MAX_LAG_TRADING_DAYS or good[-1] < newest[-1]):
        return {**base, "ok": False,
                "reason": (f"the store's newest served day is {good[-1]}, older than the {MAX_LAG_TRADING_DAYS} "
                           "newest closed CME trading days: the store is stale, run the import")}
    overlaps = roll_overlaps([(r["date"], r["contract"]) for r in rows], conditions)
    out: list[dict] = []
    factor, unmeasured = 1.0, None
    for row in reversed(rows):
        if faults[row["date"]] is None:
            adjusted = {k: v for k, v in row.items() if k != "_roll_before"}
            adjusted.update({k: row[k] * factor for k in ("open", "high", "low", "close")})
            adjusted.update({"_series": SERIES_ADJUSTED, "_adjustment": factor})
            out.append(adjusted)
        if row.get("_roll_before"):
            a, b = ratios.get((row["date"], *overlaps[row["date"]]), (None, None))
            if not (a and b and math.isfinite(a) and math.isfinite(b) and a > 0 and b > 0):
                unmeasured = row["date"]
                break
            factor *= b / a
    out.reverse()
    for i, row in enumerate(out):
        if i and row["contract"] != out[i - 1]["contract"]:
            row["_roll_seam"] = True
    # A bar that follows one or more omitted stored days says so: its change from the bar before it spans
    # more than one trading day.
    position = {r["date"]: n for n, r in enumerate(rows)}
    for i, row in enumerate(out):
        skipped = position[row["date"]] - position[out[i - 1]["date"]] - 1 if i else 0
        if skipped:
            row["_gap_before"] = skipped
    lo, hi = max(first.isoformat(), unmeasured or ""), last.isoformat()
    served = [r for r in out if lo <= r["date"] <= hi]
    answer = {**base, "ok": bool(served), "rows": served,
              "omitted_days": [{"date": r["date"], "reason": faults[r["date"]]} for r in rows
                               if lo <= r["date"] <= hi and faults[r["date"]] is not None]}
    if unmeasured:
        servable = sum(1 for d in good if first.isoformat() <= d <= hi)
        answer.update({"unmeasured_roll": unmeasured,
                       "coverage": round(len(served) / servable, 4) if servable else 0.0})
    if not served:
        answer["reason"] = (f"no served Databento day of {root} in the range" if not unmeasured else
                            f"the roll of {unmeasured} has no measured ratio and no later day is in the range")
    return answer
