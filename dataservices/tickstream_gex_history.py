"""The daily GEX history of NQ, ES, GC, SI and CL from TickStream, for the point-in-time backtest (MAR-228).

The owner approved the plan on 2026-11-20. One snapshot each session, at 15:59 ET (`date=`), is stored in
`gex_daily.db`. The operator CLI `scripts/tickstream_gex_import.py` writes the store. The measurement
`services/gex_scorecard.py` reads it with `read_rows`. The context read `services/gex.py` serves that
score for NQ and ES (owner decision 2026-11-23). No verdict, factor or scanner reads this module.

Vendor facts (`/docs/gex`, `/docs/limits`, read in full 2026-11-20):
  * `date` is "resolved to 15:59 ET of that session". "asOf is the sample actually served — the nearest
    at or before your instant". History is "Open interest only".
  * "historical GEX are queued: each key has one in flight". A wait of 60 s answers 503 `history_busy`.
    An assembly past 75 s answers 503 `history_assembling` with "Retry-After: 30".
  * "past 15 minutes the request is refused with stale_futures_price".

Box-measured 2026-11-19: NQ `date=` reads answered 200 for one day in each year from 2019-11-19 to
2026-11-18. GC answered 200 for 2022-11-17 and 2024-11-19. ES and SI are not measured. Each `asOf` was
15:59 ET, and `spotAgeSecs` was 1. A cold read took 7.8 to 54.3 s, a cached one under 1 s.
`date=2016-11-17` answered 503 `no_futures_price`. `updated` is the request time, so it is not stored.
The docs do not say whether `spotAgeSecs` is measured from `asOf` or from the request time.

🔑 Point-in-time: a row is stored only for an open-interest, all-expiry answer whose `asOf` is not after
15:59 ET and not more than `MAX_SPOT_AGE_S` before it, with `spotAgeSecs` at most `MAX_SPOT_AGE_S`.
Any other answer is a typed miss, never a row. Only the codes in `_PERMANENT_MISS` and our own checks are
stored as a miss. A plan or key refusal stops the run. Every other failure is not stored: the next run
asks again. To ask a stored miss again, delete its row from `gex_daily_miss`.

Layering: the standard library, `providers/` and `config`.
"""
from __future__ import annotations

import json
import sqlite3
import time
from collections.abc import Callable, Iterable
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from providers.tickstream import gex as gex_parse
from providers.tickstream import sdk_archive

PROVIDER = "tickstream"
#: CL joined on 2026-11-23 (owner approval, MAR-228). Box 2026-11-23: CL `date=` reads for 2021-11-10 and
#: 2024-11-19 answered `ok`, `asOf` 15:59 ET.
ROOTS = ("NQ", "ES", "GC", "SI", "CL")
#: The single names, for the `options_gex` scorecard. Imported by name only (`--roots AAPL ...`).
STOCK_ROOTS = sdk_archive.GEX_STOCKS
#: The first session the box measured with data (2026-11-19).
FIRST_DAY = date(2019, 11, 19)
#: A cold read took up to 54.3 s, and the vendor answers 503 after 75 s.
REQUEST_TIMEOUT_S = 120.0
#: `/docs/gex` documents "Retry-After: 30" for `history_assembling`. The SDK does not pass the header on.
RETRY_WAIT_S = 30.0
MAX_RETRIES = 3
#: The vendor refuses past 15 minutes. A stored row is stricter.
MAX_SPOT_AGE_S = 300
_NY = ZoneInfo("America/New_York")
#: The only vendor codes stored as a permanent miss: the vendor has nothing for that instant
#: (`no_futures_price` box-measured 2026-11-19, `no_data` and `stale_futures_price` from the docs).
#: Every other code is asked again on a later run, and is never stored.
_PERMANENT_MISS = frozenset({"no_futures_price", "no_data", "stale_futures_price"})
#: Stop the whole run: no later request can pass.
_STOP = frozenset({"gex_plan_required", "plan_required", "data_plan_required", "account_suspended",
                   "unauthorized", "sdk_absent", "sdk_version_mismatch", "not_configured", "key_prefix_unknown"})
_STOP_STATUS = frozenset({401, 402, 403, 429})
#: Only these documented queue answers wait `RETRY_WAIT_S` and ask again in the same run. Any other
#: failure gets one request. It is not stored, so the next run asks again.
_WAIT_AND_RETRY = frozenset({"history_assembling", "history_busy", "chain_loading"})
#: A run stops after this many sessions in a row on which no root could be read (an outage). "In a row"
#: means adjacent weekdays: a stored session between two failed ones breaks the run of failures.
#: A holiday is one such session: the box measured `history_unavailable` in 1.7 s for NQ on 2025-12-25.
#: This repository has no exchange holiday calendar (`marketdata/cme_hours.py`).
MAX_FAILED_DAYS = 3
#: The stored numbers, beside root, day, as_of_s, spot_age_s and regime.
_NUMBERS = ("spot", "net_gex_m", "flip_level", "call_wall", "put_wall", "hvl", "max_pain", "dex_m",
            "atm_iv", "pc_ratio", "gex_ratio", "em_pct")


def default_path() -> Path:
    from config import get_settings
    return Path(get_settings().db_path).parent / "gex_daily.db"


def connect(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    conn.execute("PRAGMA journal_mode=WAL")
    numbers = ", ".join(f"{n} REAL" for n in _NUMBERS)
    conn.execute(
        f"""CREATE TABLE IF NOT EXISTS gex_daily (
               root TEXT NOT NULL, day TEXT NOT NULL, as_of_s INTEGER NOT NULL, spot_age_s REAL NOT NULL,
               regime TEXT, {numbers}, levels_n INTEGER NOT NULL, flags TEXT NOT NULL,
               provider TEXT NOT NULL, fetched_at_s INTEGER NOT NULL,
               PRIMARY KEY (root, day)) WITHOUT ROWID""")
    conn.execute(
        """CREATE TABLE IF NOT EXISTS gex_daily_miss (
               root TEXT NOT NULL, day TEXT NOT NULL, kind TEXT NOT NULL, fetched_at_s INTEGER NOT NULL,
               PRIMARY KEY (root, day)) WITHOUT ROWID""")
    return conn


def read_rows(root: str, path: Path | None = None) -> dict[str, Any]:
    """The stored rows of `root`, oldest day first, read-only. The import may write at the same time.
    A missing or unreadable store is `ok: False` with a short reason, never an empty success."""
    p = Path(path) if path is not None else default_path()
    base: dict[str, Any] = {"root": root, "rows": [], "provider": PROVIDER}
    if not p.exists():
        return {**base, "ok": False, "reason": "the GEX history store does not exist on this box"}
    cols = ("day", "regime", "spot", "flip_level", "spot_age_s")
    try:
        conn = sqlite3.connect(f"{p.resolve().as_uri()}?mode=ro", uri=True)
        try:
            cur = conn.execute(f"SELECT {', '.join(cols)} FROM gex_daily WHERE root=? ORDER BY day", (root,))
            rows = [dict(zip(cols, r, strict=True)) for r in cur]
        finally:
            conn.close()
    except sqlite3.Error as exc:      # a store fault: its type only, never a path
        return {**base, "ok": False, "reason": f"the GEX history store read failed ({type(exc).__name__})"}
    if not rows:
        return {**base, "ok": False, "reason": f"no stored GEX day of {root}"}
    return {**base, "ok": True, "rows": rows}


def snapshot_instant_s(day: date) -> int:
    """15:59 New York time on `day`, in unix seconds."""
    return int(datetime(day.year, day.month, day.day, 15, 59, tzinfo=_NY).timestamp())


def sessions(first: date, last: date) -> list[date]:
    """Every weekday from `first` to `last`. A holiday is asked once and stored as the vendor's miss."""
    out, day = [], first
    while day <= last:
        if day.weekday() < 5:
            out.append(day)
        day += timedelta(days=1)
    return out


def plan(conn: sqlite3.Connection, roots: Iterable[str], first: date, last: date) -> list[tuple[str, date]]:
    """The (root, day) pairs with no stored row and no stored miss, oldest day first."""
    held = set(conn.execute("SELECT root, day FROM gex_daily UNION SELECT root, day FROM gex_daily_miss"))
    days = sessions(first, last)
    return [(root, day) for day in days for root in roots if (root, day.isoformat()) not in held]


def check(parsed: dict[str, Any], day: date) -> str | None:
    """Why a parsed answer is not a point-in-time row for `day`, or None."""
    if parsed.get("weight") != "oi" or parsed.get("dte") != "all":
        return "not_oi_all_expiries"
    as_of = parsed.get("as_of_s")
    if as_of is None:
        return "as_of_missing"
    instant = snapshot_instant_s(day)
    # Not after 15:59 ET (no lookahead), and not more than MAX_SPOT_AGE_S before it (an early close or a
    # sparse sample is not stored under the 15:59 label).
    if not instant - MAX_SPOT_AGE_S <= as_of <= instant:
        return "as_of_outside_session"
    age = parsed.get("spot_age_s")
    if age is None:
        return "spot_age_missing"
    if age > MAX_SPOT_AGE_S:
        return "spot_age_too_old"
    return None


def read_day(sdk_client: Any, root: str, day: date) -> dict[str, Any]:
    """One request → `{"status": "ok", "row": ...}`, `{"status": "miss" | "retry" | "stop", "kind": ...}`."""
    try:
        body = sdk_archive.gex_history(sdk_client, root, day.isoformat())
    except sdk_archive.ArchiveError as exc:
        if exc.code in _STOP or exc.code.endswith("_required") or exc.status in _STOP_STATUS:
            return {"status": "stop", "kind": exc.code}
        if exc.code in _PERMANENT_MISS:
            return {"status": "miss", "kind": exc.code}
        return {"status": "retry", "kind": exc.code}
    parsed = gex_parse.parse(body, root)
    if parsed["kind"] != "gex":
        # A malformed body is not "the vendor has nothing": it is asked again, never stored.
        return {"status": "retry", "kind": "gex_unusable"}
    why = check(parsed, day)
    if why:
        return {"status": "miss", "kind": why}
    row = {"root": root, "day": day.isoformat(), "as_of_s": parsed["as_of_s"], "spot_age_s": parsed["spot_age_s"],
           "regime": parsed["regime"], **{n: parsed[n] for n in _NUMBERS}, "levels_n": len(parsed["levels"]),
           "flags": json.dumps(parsed["flags"] + (["omitted"] if parsed["omitted"] else [])),
           "provider": PROVIDER}
    return {"status": "ok", "row": row}


def _store(conn: sqlite3.Connection, answer: dict[str, Any], root: str, day: date, now_s: int) -> None:
    if answer["status"] == "ok":
        row = {**answer["row"], "fetched_at_s": now_s}
        cols = ", ".join(row)
        conn.execute(f"INSERT OR REPLACE INTO gex_daily ({cols}) VALUES ({', '.join('?' * len(row))})",
                     tuple(row.values()))
    else:
        conn.execute("INSERT OR REPLACE INTO gex_daily_miss VALUES (?, ?, ?, ?)",
                     (root, day.isoformat(), answer["kind"], now_s))
    conn.commit()


def run(conn: sqlite3.Connection, todo: list[tuple[str, date]], *, make_client: Callable[[], Any] | None = None,
        max_requests: int | None = None, sleep: Callable[[float], None] = time.sleep,
        clock_s: Callable[[], float] = time.time, log: Callable[[str], None] = print) -> dict[str, Any]:
    """Read `todo` one request at a time and store each answer. Stops on a plan or key refusal, and at
    `max_requests`, and after `MAX_FAILED_DAYS` sessions in a row on which every planned root failed.
    Returns the counts. One run at a time: the vendor allows one history request in flight for each key."""
    counts: dict[str, Any] = {"ok": 0, "miss": 0, "retry_given_up": 0, "requests": 0, "stopped": None}
    if not todo:
        return counts
    try:
        client = make_client() if make_client else sdk_archive.client(timeout_s=REQUEST_TIMEOUT_S)
    except sdk_archive.ArchiveError as exc:
        log(f"STOP ({exc.code}): {exc.reason}")
        counts["stopped"] = exc.code
        return counts
    failed_days, day_now, day_all_failed = 0, None, True
    for root, day in todo:
        if day != day_now:
            if day_now is not None:
                failed_days = failed_days + 1 if day_all_failed else 0
                if failed_days >= MAX_FAILED_DAYS:
                    log(f"STOP: {failed_days} sessions in a row with no root read")
                    counts["stopped"] = "vendor_unavailable"
                    return counts
                if sessions(day_now + timedelta(days=1), day - timedelta(days=1)):
                    # A session between the two is not in the plan, so it is stored: the failed sessions
                    # are not in a row. Holidays far apart are no outage (box 2026-11-20).
                    failed_days = 0
            day_now, day_all_failed = day, True
        for attempt in range(MAX_RETRIES + 1):
            if max_requests is not None and counts["requests"] >= max_requests:
                counts["stopped"] = "max_requests"
                return counts
            started = clock_s()
            answer = read_day(client, root, day)
            counts["requests"] += 1
            took = round(clock_s() - started, 1)
            if answer["status"] != "retry" or answer["kind"] not in _WAIT_AND_RETRY:
                break
            log(f"{root} {day} retry {attempt + 1} ({answer['kind']}, {took} s)")
            if attempt < MAX_RETRIES:
                sleep(RETRY_WAIT_S)
        if answer["status"] == "stop":
            log(f"{root} {day} STOP ({answer['kind']}): the key or the package refuses the history")
            counts["stopped"] = answer["kind"]
            return counts
        if answer["status"] == "retry":
            counts["retry_given_up"] += 1
            log(f"{root} {day} not stored ({answer['kind']}, {took} s): the next run asks again")
            continue
        day_all_failed = False
        _store(conn, answer, root, day, int(clock_s()))
        counts[answer["status"]] += 1
        detail = answer["row"]["regime"] if answer["status"] == "ok" else answer["kind"]
        log(f"{root} {day} {answer['status']} {detail} ({took} s)")
    return counts
