"""Bounded intraday history for the 8 crypto USD series (MAR-216 removed ETH, LTC and XRP). OFFLINE CLI only, never a request path.

Owner order 2026-11-01: "remove the old crypto data as well and get the new one". This tool gets a
window that the owner chooses. It is not a replacement for the removed minute archive, and it never
downloads without a bound. Every series is on the pinned venue `twelvedata.CRYPTO_USD_VENUE`. USD is
not USDT, and no other venue or pair fills a hole.

  discover  per symbol and interval: listed venues, earliest bar, plan limits. Budgeted.
  plan      symbols, interval, start and end are required. Prints pages and requests. Sends nothing.
  stage     bounded pages into one staging file, one file for each operation. Resumable. Stops at the
            budget and at the first HTTP 429. Writes a report for each series.
  promote   moves only passing series into `validated_bars` and `bar_series_provenance`.

`discover`, `stage` and `promote` need `--execute`. Without it, they report what they would do.

Pages. A page is `[start, end]` and the next page starts at that `end`, so two pages share one bar
time. No document says if `end_date` is inclusive. This design stores the same series for an inclusive
or an exclusive `end_date`. A shared bar that changes between two pages is a refusal. Each report
states how many pages returned the bar at their `end_date`: that is the measurement. When the staged
series holds no shared bar time at all, it is refused as `page_bounds_unresolved`.

What is not verified gets a typed refusal, never a guess: `docs/data-upgrade/crypto-intraday-history.md`.
"""
from __future__ import annotations

import argparse
import contextlib
import hashlib
import heapq
import json
import math
import sqlite3
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from dataservices import twelvedata_reads as td
from marketdata import daily_bars
from services import bar_history_ingest as bhi
from services import barstore

PROVIDER = bhi.PROVIDER
VENUE = td.CRYPTO_USD_VENUE
#: Every page asks for UTC. The docs say the `timezone` default is "Exchange" and that the parameter
#: is "only applicable for intraday intervals".
TIMEZONE = "UTC"
#: Twelve Data's intraday intervals (`/time_series`, read 2026-11-01), in minutes. All divide one day,
#: so each has one grid from UTC midnight. The label is what `validated_bars.interval` stores. It is
#: also the label `services/killzone.py` (`15min`) and `app/routers/data.py` (`5min`) ask for.
INTERVAL_MINUTES = {"1min": 1, "5min": 5, "15min": 15, "30min": 30, "45min": 45,
                    "1h": 60, "2h": 120, "4h": 240, "8h": 480}
#: A page of N bars can hold N + 1 rows, because its `end_date` may be inclusive. The largest N keeps
#: a correct answer under the cap, so a full page can only mean a cut answer.
MAX_PAGE_BARS = td.MAX_OUTPUT - 2
#: Support article, read 2026-11-01: "the 1-minute OHLC data is available only from February 10, 2020".
ONE_MINUTE_FLOOR = datetime(2020, 2, 10)
#: The answers that may mean "no bars on this page". No document names this case, so each one is a
#: refusal until the operator names it with `--no-bars-status` after a measurement.
NO_BARS_ANSWERS = (200, 400, 404)
#: A stored bar and a new bar are the same within this relative difference (the daily ingest's rule).
TOLERANCE = bhi.REVISION_TOLERANCE
STAGING_KIND = "crypto-intraday-staging/1"
PROVENANCE_KIND = "crypto-intraday-provenance/1"
SCOPE = "A bounded window chosen by the owner. It is not a replacement for the removed minute archive."
TIMESTAMPS = "UTC, the time the bar opened, YYYY-MM-DD HH:MM:SS"
#: Names no operation may use: the store itself and the nightly refresh's working file.
RESERVED_NAMES = frozenset({"bars.db", "bars_staging.db"})
_STORED = "%Y-%m-%d %H:%M:%S"
_REQUEST = "%Y-%m-%dT%H:%M:%S"
_LOCATED = 10            # located gaps kept in one report
_OHLCV = ("open", "high", "low", "close", "volume")


class Refusal(ValueError):
    """A typed refusal of a whole command. `code` is stable. `detail` is a short note for the operator."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(f"{code}: {detail}")
        self.code = code
        self.detail = detail


def _now() -> datetime:
    """The clock, as naive UTC, like every bar time here."""
    return datetime.now(UTC).replace(tzinfo=None)


#: The crypto bases of this operator CLI. It kept them when crypto left the nightly daily ingest
#: (MAR-216). ETH, LTC and XRP were removed earlier the same day.
CRYPTO_BASES = ("ADA", "AVAX", "BNB", "BTC", "DOGE", "DOT", "LINK", "SOL")


def universe() -> tuple[str, ...]:
    """The 8 crypto USD series. FX and metals are not intraday series here."""
    return tuple(f"{b}-USD" for b in CRYPTO_BASES)


@dataclass(frozen=True)
class Spec:
    """One operation: what a staging file holds. Budget, pace and limits may change on a resume."""
    symbols: tuple[str, ...]
    interval: str
    start: datetime
    end: datetime
    page_bars: int

    @property
    def step(self) -> timedelta:
        return timedelta(minutes=INTERVAL_MINUTES[self.interval])

    def identity(self) -> dict:
        return {"provider": PROVIDER, "venue": VENUE, "timezone": TIMEZONE,
                "symbols": list(self.symbols), "interval": self.interval,
                "start": self.start.strftime(_STORED), "end": self.end.strftime(_STORED),
                "page_bars": self.page_bars}

    def expected_bars(self) -> int:
        return (self.end - self.start) // self.step

    def pages(self) -> list[tuple[int, datetime, datetime]]:
        """`(page_no, start, end)`. Consecutive pages share one bar time. The last `end` is the window's."""
        out: list[tuple[int, datetime, datetime]] = []
        at = self.start
        width = self.step * self.page_bars
        while at < self.end:
            stop = min(at + width, self.end)
            out.append((len(out), at, stop))
            at = stop
        return out


def _moment(text: str, name: str) -> datetime:
    """A UTC time from `YYYY-MM-DD` or `YYYY-MM-DDTHH:MM:SS`. An offset is a refusal: the window is UTC."""
    for form in ("%Y-%m-%d", _REQUEST, _STORED):
        try:
            return datetime.strptime(str(text), form)
        except ValueError:
            continue
    raise Refusal("bad_time", f"{name} {text!r} is not YYYY-MM-DD or YYYY-MM-DDTHH:MM:SS in UTC")


def _on_grid(moment: datetime, minutes: int) -> bool:
    return not moment.second and not moment.microsecond and (moment.hour * 60 + moment.minute) % minutes == 0


def _closed_boundary(now: datetime, minutes: int) -> datetime:
    """The newest grid time at or before `now`. Every bar that ends by then is closed."""
    midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return midnight + timedelta(minutes=(now.hour * 60 + now.minute) // minutes * minutes)


def _symbols(symbols: list[str] | tuple[str, ...]) -> tuple[str, ...]:
    chosen = tuple(str(s).upper().strip() for s in symbols or ())
    if not chosen:
        raise Refusal("symbols_required", "name the symbols. There is no default set")
    if len(set(chosen)) != len(chosen):
        raise Refusal("symbols_repeated", "a symbol is named twice")
    outside = sorted(set(chosen) - set(universe()))
    if outside:
        raise Refusal("not_in_universe", f"{outside} are not crypto USD series of this ingest. USD is not USDT")
    return chosen


def _interval(interval: str) -> str:
    if interval not in INTERVAL_MINUTES:
        raise Refusal("interval_not_intraday",
                      f"{interval!r} is not one of {sorted(INTERVAL_MINUTES, key=INTERVAL_MINUTES.get)}")
    return interval


def make_spec(symbols: list[str], interval: str, start: str, end: str, *, page_bars: int = MAX_PAGE_BARS,
              now: datetime | None = None) -> Spec:
    """One validated operation, or a typed `Refusal`. It sends no request and has no default window."""
    chosen, iv = _symbols(symbols), _interval(interval)
    first, last = _moment(start, "start"), _moment(end, "end")
    minutes = INTERVAL_MINUTES[iv]
    if not 1 <= page_bars <= MAX_PAGE_BARS:
        raise Refusal("page_bars_out_of_range", f"page_bars must be 1 to {MAX_PAGE_BARS}")
    if first >= last:
        raise Refusal("empty_window", "start must be before end")
    if not _on_grid(first, minutes) or not _on_grid(last, minutes):
        raise Refusal("window_off_grid", f"start and end must be on the {iv} grid from UTC midnight")
    if iv == "1min" and first < ONE_MINUTE_FLOOR:
        raise Refusal("start_before_documented_floor",
                      f"the docs give 1min data from {ONE_MINUTE_FLOOR.date()} only")
    closed = _closed_boundary(now or _now(), minutes)
    if last > closed:
        raise Refusal("window_end_not_closed",
                      f"end must be at or before {closed.strftime(_STORED)}, the last closed {iv} boundary")
    return Spec(chosen, iv, first, last, page_bars)


def _limits(max_gap_bars: int, max_missing_share: float) -> dict:
    """The gap limits. Both are required: how the provider treats a minute with no trade is not verified."""
    if max_gap_bars < 0:
        raise Refusal("bad_limit", "max_gap_bars must be 0 or more")
    if not 0.0 <= max_missing_share <= 1.0:
        raise Refusal("bad_limit", "max_missing_share must be 0.0 to 1.0")
    return {"max_gap_bars": max_gap_bars, "max_missing_share": max_missing_share}


def _no_bars(statuses: list[int] | tuple[int, ...] | None) -> tuple[int, ...]:
    chosen = tuple(sorted(set(statuses or ())))
    if set(chosen) - set(NO_BARS_ANSWERS):
        raise Refusal("bad_no_bars_status", f"no_bars_status takes only {list(NO_BARS_ANSWERS)}")
    return chosen


def _budget_args(budget: int, pace_seconds: float) -> None:
    if budget < 0 or pace_seconds < 0:
        raise Refusal("bad_budget", "budget and pace_seconds must be 0 or more")


def _stored_coverage(symbol: str, interval: str) -> dict | None:
    """What the store holds for one series. It is read from the provenance row, never from the bars."""
    prov = next((p for p in barstore.validated_series(symbol) if p.get("interval") == interval), None)
    if prov is None:
        return None
    return {"first": prov.get("first_ts"), "last": prov.get("last_ts"), "rows": prov.get("rows"),
            "exchange": prov.get("exchange")}


# --------------------------------------------------------------------------------------------- #
# discover
# --------------------------------------------------------------------------------------------- #

def _budget_left(state: dict) -> bool:
    if state["requests"] < state["budget"]:
        return True
    state["stopped"] = state["stopped"] or {"code": "budget",
                                            "detail": f"request budget {state['budget']} reached"}
    return False


def _meta_call(state: dict, sleep, read) -> tuple[object, dict | None]:
    """One budgeted metadata read: `(answer, None)` or `(None, typed failure)`. It stops on a 429, a 401 or a 403."""
    if state["stopped"] or not _budget_left(state):
        return None, {"state": "not_requested", "reason": state["stopped"]["code"]}
    if state["requests"] and state["pace"]:
        sleep(state["pace"])
    try:
        answer = read()
    except td.TwelveDataDisabled:
        state["stopped"] = {"code": "no_key", "detail": "no Twelve Data key: nothing requested"}
        return None, {"state": "not_requested", "reason": "no_key"}
    except td.TwelveDataError as exc:
        state["requests"] += 1
        if exc.status == 429:
            state["stopped"] = {"code": "rate_limited", "detail": "HTTP 429: stopped, nothing more requested"}
        elif exc.status in (401, 403):
            state["stopped"] = {"code": "not_authorized", "status": exc.status,
                                "detail": "the key cannot read this: stopped"}
        kind = "malformed" if exc.transport == "malformed" else "refused"
        return None, {"state": kind, "status": exc.status, "transport": exc.transport}
    state["requests"] += 1
    return answer, None


def _listing_view(pair: str, entries: list[dict]) -> dict:
    """The exact pair's listing. A near match is not used. A venue name is compared exactly."""
    entry = next((e for e in entries if e.get("symbol") == pair), None)
    if entry is None:
        return {"state": "pair_not_listed", "venue_listed": False,
                "symbols_returned": sorted(str(e.get("symbol")) for e in entries)}
    venues = entry.get("available_exchanges")
    venues = [str(v) for v in venues] if isinstance(venues, list) else []
    quote = str(entry.get("currency_quote") or "")
    return {"state": "listed" if VENUE in venues else "venue_not_listed", "venue_listed": VENUE in venues,
            "available_exchanges": venues, "currency_base": entry.get("currency_base"),
            "currency_quote": entry.get("currency_quote"),
            "quote_is_usd": quote.strip().lower() == td.QUOTE_NAMES["USD"].lower()}


def _earliest_view(interval: str, answer: dict) -> dict:
    """The `/earliest_timestamp` answer, typed. `unix_time` measures the timezone of `datetime`. The
    documented answer names no venue, so `venue_echoed` is false: it does not prove the venue was applied."""
    view = {"state": "answered", "datetime": answer.get("datetime"), "unix_time": answer.get("unix_time"),
            "venue_echoed": False}
    moment = _bar_time(answer.get("datetime"))
    if moment is None:
        return {**view, "state": "unparsed_datetime"}
    try:
        same = int(answer["unix_time"]) == int(moment.replace(tzinfo=UTC).timestamp())
    except (TypeError, ValueError, KeyError):
        same = False
    view["datetime_is_utc"] = same
    if not same:
        view["state"] = "datetime_not_utc"
    if interval == "1min":
        view["documented_floor"] = ONE_MINUTE_FLOOR.date().isoformat()
    return view


def discover(symbols: list[str], intervals: list[str], *, budget: int, pace_seconds: float,
             execute: bool = False, sleep=time.sleep) -> dict:
    """Per symbol and interval: listed venues and the earliest bar. Also the plan limits, once. Every
    entry has a typed state, and an entry the budget did not reach says `not_requested`."""
    chosen, ivs = _symbols(symbols), [_interval(i) for i in intervals or []]
    if not ivs:
        raise Refusal("intervals_required", "name the intervals. There is no default set")
    _budget_args(budget, pace_seconds)
    out: dict = {"command": "discover", "execute": execute, "venue": VENUE, "timezone": TIMEZONE,
                 "budget": budget, "requests_planned": 1 + len(chosen) * (1 + len(ivs)), "requests": 0,
                 "stopped": None, "plan_limits": {"state": "not_requested", "reason": "no_execute"},
                 "series": []}
    if not execute:
        return out
    state = {"requests": 0, "budget": budget, "pace": pace_seconds, "stopped": None}
    usage, failed = _meta_call(state, sleep, td.api_usage)
    out["plan_limits"] = failed or {
        "state": "answered", "current_usage": usage.get("current_usage"), "plan_limit": usage.get("plan_limit"),
        "plan_category": usage.get("plan_category"),
        # "Returned only when the plan has a daily limit." Absent stays absent, never a zero.
        "daily_usage": usage.get("daily_usage"), "plan_daily_limit": usage.get("plan_daily_limit"),
        "plan_has_daily_limit": "plan_daily_limit" in usage}
    for sym in chosen:
        pair = bhi.expected_pair(sym)
        entries, failed = _meta_call(state, sleep, lambda s=sym: td.crypto_listing(s))
        listing = failed or _listing_view(pair, entries)
        earliest: dict = {}
        for iv in ivs:
            answer, failed = _meta_call(state, sleep, lambda s=sym, i=iv: td.earliest_timestamp(
                s, interval=i, exchange=VENUE, timezone=TIMEZONE))
            earliest[iv] = failed or _earliest_view(iv, answer)
        out["series"].append({"symbol": sym, "pair": pair, "listing": listing, "earliest": earliest,
                              "stored": {iv: _stored_coverage(sym, iv) for iv in ivs}})
    out["requests"], out["stopped"] = state["requests"], state["stopped"]
    return out


# --------------------------------------------------------------------------------------------- #
# plan
# --------------------------------------------------------------------------------------------- #

def plan(symbols: list[str], interval: str, start: str, end: str, *, page_bars: int = MAX_PAGE_BARS,
         now: datetime | None = None) -> dict:
    """Pages and requests for one operation. It sends no request and needs no key."""
    spec = make_spec(symbols, interval, start, end, page_bars=page_bars, now=now)
    pages = spec.pages()
    return {"command": "plan", "operation": spec.identity(), "scope": SCOPE,
            "expected_bars_per_series": spec.expected_bars(), "pages_per_series": len(pages),
            "requests": len(pages) * len(spec.symbols),
            "documented_cost": "/time_series: 1 per symbol. The account's limits are not verified. Run discover.",
            "series": [{"symbol": s, "pages": len(pages), "stored": _stored_coverage(s, spec.interval)}
                       for s in spec.symbols]}


# --------------------------------------------------------------------------------------------- #
# One page (pure)
# --------------------------------------------------------------------------------------------- #

def _bar_time(value: object) -> datetime | None:
    """A provider bar time in the exact stored form, or None. A date alone or an offset is not one."""
    text = str(value)
    try:
        moment = datetime.strptime(text, _STORED)
    except ValueError:
        return None
    return moment if moment.strftime(_STORED) == text else None


def _impossible(row: dict) -> bool:
    """The daily rule for one bar (`marketdata/daily_bars.check`): non-finite, non-positive or outside its body."""
    if not daily_bars.finite_ohlc(row):
        return True
    o, h, lo, c = (float(row[k]) for k in daily_bars.OHLC)
    return min(o, h, lo, c) <= 0 or lo > min(o, c) or h < max(o, c)


def check_page(symbol: str, interval: str, rows: list[dict], meta: dict, *, page_start: datetime,
               page_end: datetime, window_end: datetime, now: datetime) -> dict:
    """One page's answer. Pure. A page with any refusal stores nothing.

    `refusals` are located and typed. `rows` are the closed bars inside the window. A forming bar is
    left out and located, never stored. A bar at or after the window's end is left out and counted."""
    refusals: list[dict] = []
    if reasons := td.identity_reasons(symbol, meta, interval=interval, exchange=VENUE):
        refusals.append({"code": "identity_mismatch", "detail": reasons})
    if len(rows) >= td.MAX_OUTPUT:
        refusals.append({"code": "page_at_cap", "rows": len(rows),
                         "detail": "a full page may be a cut answer. Plan again with fewer page_bars"})
    minutes = INTERVAL_MINUTES[interval]
    step = timedelta(minutes=minutes)
    defects: dict[str, list[str]] = {}
    kept: list[dict] = []
    forming: list[str] = []
    beyond = 0
    seen_start = seen_end = False
    previous = None
    for row in rows:
        text = str(row.get("date"))
        moment = _bar_time(text)
        volume = float(row.get("volume") or 0.0)
        code = None
        if moment is None:
            code = "bad_timestamp"
        elif not _on_grid(moment, minutes):
            code = "off_grid"
        elif moment < page_start or moment > page_end:
            code = "out_of_page"
        elif moment > now:
            code = "future_bar"
        elif text == previous:
            code = "duplicate"
        elif _impossible(row):
            code = "impossible_bar"
        elif not math.isfinite(volume) or volume < 0:
            code = "bad_volume"
        previous = text
        if code:
            defects.setdefault(code, []).append(text)
            continue
        seen_start = seen_start or moment == page_start
        seen_end = seen_end or moment == page_end
        if moment + step > now:
            forming.append(text)
        elif moment >= window_end:
            beyond += 1
        else:
            kept.append(row)
    for code, where in sorted(defects.items()):
        refusals.append({"code": code, "count": len(where), "first": where[0], "last": where[-1]})
    return {"refusals": refusals, "rows": kept, "forming": forming, "beyond_window": beyond,
            "start_bar_returned": seen_start, "end_bar_returned": seen_end, "identity": _identity(meta)}


def _identity(meta: dict) -> dict:
    """What the answer says it is, for the report and provenance. `exchange_timezone` is recorded only."""
    meta = meta if isinstance(meta, dict) else {}
    return {k: meta.get(k) for k in ("symbol", "interval", "exchange", "currency_base", "currency_quote",
                                     "type", "exchange_timezone", "mic_code")}


def _differs(a: tuple, b: tuple) -> bool:
    """Do two OHLCV tuples differ beyond the tolerance? Volume counts, because a revised bar is revised."""
    return any(abs(float(x) - float(y)) > TOLERANCE * max(abs(float(x)), abs(float(y)), 1e-12)
               for x, y in zip(a, b, strict=True))


# --------------------------------------------------------------------------------------------- #
# The staging file
# --------------------------------------------------------------------------------------------- #

_SCHEMA = (
    """CREATE TABLE operation (kind TEXT NOT NULL, operation_id TEXT NOT NULL, identity TEXT NOT NULL,
                               created_at TEXT NOT NULL)""",
    """CREATE TABLE pages (symbol TEXT NOT NULL, page_no INTEGER NOT NULL, start TEXT NOT NULL, end TEXT NOT NULL,
                           state TEXT NOT NULL, attempts INTEGER NOT NULL, status INTEGER, transport TEXT,
                           refusals TEXT, bars INTEGER, forming TEXT, beyond_window INTEGER,
                           start_bar_returned INTEGER, end_bar_returned INTEGER, fetched_at TEXT,
                           PRIMARY KEY (symbol, page_no))""",
    """CREATE TABLE series_identity (symbol TEXT PRIMARY KEY, identity TEXT NOT NULL)""",
    """CREATE TABLE staged_bars (symbol TEXT NOT NULL, ts TEXT NOT NULL, open REAL NOT NULL, high REAL NOT NULL,
                                 low REAL NOT NULL, close REAL NOT NULL, volume REAL NOT NULL,
                                 PRIMARY KEY (symbol, ts)) WITHOUT ROWID""",
    """CREATE TABLE staged_reports (symbol TEXT PRIMARY KEY, ok INTEGER NOT NULL, report TEXT NOT NULL,
                                    validated_at TEXT NOT NULL)""",
)


def _reserved(path: Path) -> None:
    if path.name in RESERVED_NAMES:
        raise Refusal("staging_reserved", f"{path.name} is not a staging file of this ingest. Use a unique file")


def _read_operation(path: Path) -> dict:
    """An existing staging file's operation, through a read-only connection. A file of any other kind
    is a refusal, and this read does not change it."""
    other = Refusal("staging_other_operation", "the file is not a staging file of this ingest")
    try:
        conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=0)
        try:
            row = conn.execute("SELECT kind, operation_id, identity FROM operation").fetchone()
        finally:
            conn.close()
    except sqlite3.OperationalError as exc:
        if exc.sqlite_errorcode & 0xFF in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            raise Refusal("staging_in_use", "another process holds this staging file") from exc
        raise other from exc
    except sqlite3.Error as exc:
        raise other from exc
    if row is None or row[0] != STAGING_KIND:
        raise other
    return {"operation_id": row[1], "identity": json.loads(row[2])}


def _held_operation(path: Path) -> dict | None:
    """The file's operation, or None when there is no file or a database with no tables. A failed
    creation leaves that empty database, and the next run uses it. Any other content is judged."""
    if not path.exists():
        return None
    try:
        conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=0)
        try:
            tables = conn.execute("SELECT COUNT(*) FROM sqlite_master").fetchone()[0]
        finally:
            conn.close()
    except sqlite3.Error:
        tables = None        # `_read_operation` names the reason
    return None if tables == 0 else _read_operation(path)


def _lock(conn: sqlite3.Connection) -> None:
    """Hold the file for this process until it closes, so a second stage or promote cannot share it."""
    try:
        conn.execute("PRAGMA locking_mode=EXCLUSIVE")
        conn.execute("BEGIN EXCLUSIVE")
        conn.commit()
    except sqlite3.OperationalError as exc:
        raise Refusal("staging_in_use", "another process holds this staging file") from exc


@contextlib.contextmanager
def _open_stage(path: Path, spec: Spec):
    """The operation's file, created on the first run in one transaction. A file from another operation
    is a refusal."""
    operation_id = None
    held = _held_operation(path)
    if held:
        if held["identity"] != spec.identity():
            raise Refusal("staging_other_operation", f"the file holds another operation: {held['identity']}")
        operation_id = held["operation_id"]
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=0)
    try:
        _lock(conn)
        if operation_id is None:
            conn.execute("BEGIN IMMEDIATE")
            for statement in _SCHEMA:
                conn.execute(statement)
            operation_id = hashlib.sha256(f"{path.name}|{json.dumps(spec.identity(), sort_keys=True)}|"
                                          f"{_now().isoformat()}".encode()).hexdigest()[:16]
            conn.execute("INSERT INTO operation VALUES (?,?,?,?)",
                         (STAGING_KIND, operation_id, json.dumps(spec.identity()), _now().isoformat()))
            conn.executemany(
                "INSERT INTO pages (symbol, page_no, start, end, state, attempts) VALUES (?,?,?,?,'pending',0)",
                [(s, no, a.strftime(_STORED), b.strftime(_STORED))
                 for s in spec.symbols for no, a, b in spec.pages()])
            conn.commit()
        yield conn, operation_id
        conn.commit()
    finally:
        conn.close()


# --------------------------------------------------------------------------------------------- #
# stage
# --------------------------------------------------------------------------------------------- #

def _page_fail(conn, symbol: str, page_no: int, *, refusals: list[dict], at: str, status=None,
               transport=None) -> None:
    conn.execute("UPDATE pages SET state='failed', attempts=attempts+1, status=?, transport=?, refusals=?, "
                 "fetched_at=? WHERE symbol=? AND page_no=?",
                 (status, transport, json.dumps(refusals), at, symbol, page_no))
    conn.commit()


def _page_store(conn, symbol: str, page_no: int, checked: dict, at: str) -> dict | None:
    """Store one checked page in one transaction, or return the refusal for a changed overlap."""
    rows = checked["rows"]
    if rows:
        held = {r[0]: tuple(r[1:]) for r in conn.execute(
            "SELECT ts, open, high, low, close, volume FROM staged_bars WHERE symbol=? AND ts>=? AND ts<=?",
            (symbol, rows[0]["date"], rows[-1]["date"]))}
        changed = [r["date"] for r in rows if r["date"] in held
                   and _differs(held[r["date"]], tuple(float(r.get(k) or 0.0) for k in _OHLCV))]
        if changed:
            return {"code": "overlap_changed", "count": len(changed), "first": changed[0],
                    "detail": "a bar changed between two pages. It is not overwritten"}
    identity = json.dumps(checked["identity"], sort_keys=True)
    prior = conn.execute("SELECT identity FROM series_identity WHERE symbol=?", (symbol,)).fetchone()
    if rows and prior and prior[0] != identity:
        return {"code": "identity_changed", "detail": "this page names another instrument than the earlier pages"}
    if rows and not prior:
        conn.execute("INSERT INTO series_identity VALUES (?,?)", (symbol, identity))
    conn.executemany("INSERT OR IGNORE INTO staged_bars VALUES (?,?,?,?,?,?,?)",
                     [(symbol, r["date"], *(float(r.get(k) or 0.0) for k in _OHLCV)) for r in rows])
    conn.execute("UPDATE pages SET state='done', attempts=attempts+1, status=NULL, transport=NULL, refusals=NULL, "
                 "bars=?, forming=?, beyond_window=?, start_bar_returned=?, end_bar_returned=?, fetched_at=? "
                 "WHERE symbol=? AND page_no=?",
                 (len(rows), json.dumps(checked["forming"]), checked["beyond_window"],
                  int(checked["start_bar_returned"]), int(checked["end_bar_returned"]), at, symbol, page_no))
    conn.commit()
    return None


def _no_bars_page(conn, symbol: str, page_no: int, status: int, at: str) -> None:
    """A page the operator's measured `--no-bars-status` names. The gap limits then judge the hole."""
    conn.execute("UPDATE pages SET state='no_bars', attempts=attempts+1, status=?, transport=NULL, refusals=NULL, "
                 "bars=0, forming='[]', beyond_window=0, start_bar_returned=0, end_bar_returned=0, fetched_at=? "
                 "WHERE symbol=? AND page_no=?", (status, at, symbol, page_no))
    conn.commit()


def _fetch_series(conn, symbol: str, spec: Spec, state: dict, no_bars: tuple[int, ...], sleep) -> None:
    """Fetch this series' pages that are not done, in order. Its first failed page ends the series, and
    the next run asks for that page again. A 429, a 401, a 403 or the budget stops the whole run."""
    todo = conn.execute("SELECT page_no, start, end FROM pages WHERE symbol=? AND state NOT IN ('done', 'no_bars') "
                        "ORDER BY page_no", (symbol,)).fetchall()
    for page_no, start_text, end_text in todo:
        if not _budget_left(state):
            return
        if state["requests"] and state["pace"]:
            sleep(state["pace"])
        page_start, page_end = datetime.strptime(start_text, _STORED), datetime.strptime(end_text, _STORED)
        where = {"page_start": start_text, "page_end": end_text}
        try:
            rows, meta = td.series(symbol, interval=spec.interval, start_date=page_start.strftime(_REQUEST),
                                   end_date=page_end.strftime(_REQUEST), exchange=VENUE, timezone=TIMEZONE)
        except td.TwelveDataDisabled:
            state["stopped"] = {"code": "no_key", "detail": "no Twelve Data key: nothing requested"}
            return
        except td.TwelveDataError as exc:
            state["requests"] += 1
            at = _now().isoformat()
            if exc.status in no_bars and exc.status != 200:
                _no_bars_page(conn, symbol, page_no, exc.status, at)
                continue
            # Typed fields only. The exception's text can carry a provider message.
            code = ("rate_limited" if exc.status == 429
                    else "page_no_bars_unverified" if exc.status in NO_BARS_ANSWERS
                    else "page_refused")
            _page_fail(conn, symbol, page_no, status=exc.status, transport=exc.transport, at=at,
                       refusals=[{"code": code, "status": exc.status, "transport": exc.transport, **where}])
            if exc.status == 429:
                state["stopped"] = {"code": "rate_limited", "symbol": symbol, "page": page_no,
                                    "detail": "HTTP 429: stopped, nothing more requested"}
            elif exc.status in (401, 403):
                state["stopped"] = {"code": "not_authorized", "symbol": symbol, "page": page_no,
                                    "status": exc.status, "detail": "the key cannot read this: stopped"}
            return
        state["requests"] += 1
        at = _now().isoformat()
        if not rows:
            if 200 in no_bars:
                _no_bars_page(conn, symbol, page_no, 200, at)
                continue
            _page_fail(conn, symbol, page_no, status=200, at=at,
                       refusals=[{"code": "page_no_bars_unverified", "status": 200, **where}])
            return
        checked = check_page(symbol, spec.interval, rows, meta, page_start=page_start, page_end=page_end,
                             window_end=spec.end, now=_now())
        if checked["refusals"]:
            _page_fail(conn, symbol, page_no, at=at, refusals=[{**r, **where} for r in checked["refusals"]])
            return
        if refused := _page_store(conn, symbol, page_no, checked, at):
            _page_fail(conn, symbol, page_no, at=at, refusals=[{**refused, **where}])
            return


def _staged(conn, symbol: str):
    """A cursor over one series' staged bars in time order. Nothing here holds the series in memory."""
    return conn.execute("SELECT ts, open, high, low, close, volume FROM staged_bars WHERE symbol=? ORDER BY ts",
                        (symbol,))


def rows_digest(conn, symbol: str) -> dict:
    """Rows, span and SHA-256 of one staged series."""
    h = hashlib.sha256()
    n, first, last = 0, None, None
    for row in _staged(conn, symbol):
        h.update(json.dumps(list(row)).encode())
        n += 1
        first = first or row[0]
        last = row[0]
    return {"rows": n, "first": first, "last": last, "sha256": h.hexdigest()}


def measure(conn, symbol: str, spec: Spec) -> dict:
    """The measured coverage of one staged series. The report states the missing share and the largest
    gap, located. Of two equal gaps, the earlier one comes first. Flat bars are counted because how the
    provider treats a minute with no trade is not verified. A volume of 0 means absent or zero: the
    client stores an absent volume as 0."""
    step = spec.step
    expected = spec.expected_bars()
    h = hashlib.sha256()
    bars = flat = zero_volume = gap_count = 0
    first = last = None
    largest: list[tuple[int, int, str, str]] = []     # a heap of the largest gaps: (bars, -order, after, before)

    def note(size: int, after: str | None, before: str | None) -> None:
        nonlocal gap_count
        gap_count += 1
        entry = (size, -gap_count, after or "", before or "")
        if len(largest) < _LOCATED:
            heapq.heappush(largest, entry)
        elif entry > largest[0]:
            heapq.heapreplace(largest, entry)

    previous: datetime | None = None
    for row in _staged(conn, symbol):
        h.update(json.dumps(list(row)).encode())
        moment = datetime.fromisoformat(row[0])
        bars += 1
        first = first or row[0]
        last = row[0]
        if row[5] == 0:
            zero_volume += 1
            if row[1] == row[2] == row[3] == row[4]:
                flat += 1
        if previous is None and moment > spec.start:
            note((moment - spec.start) // step, None, row[0])
        elif previous is not None and moment - previous > step:
            note((moment - previous) // step - 1, previous.strftime(_STORED), row[0])
        previous = moment
    head = (datetime.fromisoformat(first) - spec.start) // step if first else expected
    tail = (spec.end - datetime.fromisoformat(last)) // step - 1 if last else 0
    if not first:
        note(expected, None, None)
    if tail:
        note(tail, last, None)
    located = [{"bars": size, "after": after or None, "before": before or None}
               for size, _, after, before in sorted(largest, reverse=True)]
    missing = expected - bars
    return {"bars": bars, "first": first, "last": last, "expected_bars": expected, "missing_bars": missing,
            "missing_share": missing / expected if expected else 0.0,   # never rounded: a limit judges it
            "gaps": gap_count, "largest_gap": located[0] if located else None, "largest_gaps": located,
            "head_gap_bars": head, "tail_gap_bars": tail, "zero_volume_bars": zero_volume,
            "flat_zero_volume_bars": flat, "rows_sha256": h.hexdigest()}


def _boundaries(conn, symbol: str, pages: int) -> dict:
    """What the pages returned at their bounds: the measurement of the `end_date` answer."""
    done = conn.execute("SELECT COUNT(*), COALESCE(SUM(start_bar_returned),0), COALESCE(SUM(end_bar_returned),0) "
                        "FROM pages WHERE symbol=? AND state='done'", (symbol,)).fetchone()
    interior = max(pages - 1, 0)
    held = conn.execute("SELECT COUNT(*) FROM pages p JOIN staged_bars s ON s.symbol=p.symbol AND s.ts=p.end "
                        "WHERE p.symbol=? AND p.page_no<?", (symbol, interior)).fetchone()[0]
    return {"pages_answered": done[0], "pages_with_start_date_bar": done[1], "pages_with_end_date_bar": done[2],
            "end_date_inclusive": "observed" if done[2] else "not_observed",
            "shared_bar_times": interior, "shared_bar_times_held": held}


def build_report(conn, operation_id: str, symbol: str, spec: Spec, limits: dict, no_bars: tuple[int, ...]) -> dict:
    """One series' report. `ok` is true only when every page answered and every limit holds."""
    states = dict(conn.execute("SELECT state, COUNT(*) FROM pages WHERE symbol=? GROUP BY state", (symbol,)).fetchall())
    pages = sum(states.values())
    coverage = measure(conn, symbol, spec)
    boundary = _boundaries(conn, symbol, pages)
    reasons: list[dict] = []
    for page_no, text in conn.execute("SELECT page_no, refusals FROM pages WHERE symbol=? AND state='failed' "
                                      "ORDER BY page_no", (symbol,)).fetchall():
        reasons += [{**r, "page": page_no} for r in json.loads(text or "[]")]
    unfinished = states.get("pending", 0) + states.get("failed", 0)
    if unfinished:
        reasons.append({"code": "incomplete", "pages": pages, "pages_not_answered": unfinished,
                        "detail": "this series is not fetched in full. Run stage again to resume"})
    else:
        if not coverage["bars"]:
            reasons.append({"code": "no_bars", "detail": "no page returned a bar"})
        largest = coverage["largest_gap"]
        if largest and largest["bars"] > limits["max_gap_bars"]:
            reasons.append({"code": "gap_above_limit", "limit": limits["max_gap_bars"], **largest})
        if coverage["missing_share"] > limits["max_missing_share"]:
            reasons.append({"code": "missing_share_above_limit", "limit": limits["max_missing_share"],
                            "measured": coverage["missing_share"]})
        if boundary["shared_bar_times"] and not boundary["shared_bar_times_held"]:
            reasons.append({"code": "page_bounds_unresolved", "shared_bar_times": boundary["shared_bar_times"],
                            "detail": "the staged series holds no shared bar time. Both bounds may be exclusive"})
    identity = conn.execute("SELECT identity FROM series_identity WHERE symbol=?", (symbol,)).fetchone()
    forming: list[str] = []
    beyond = 0
    for text, out in conn.execute("SELECT forming, beyond_window FROM pages WHERE symbol=? ORDER BY page_no",
                                  (symbol,)).fetchall():
        forming += json.loads(text or "[]")
        beyond += out or 0
    return {"symbol": symbol, "interval": spec.interval, "ok": not reasons, "reasons": reasons, "scope": SCOPE,
            "operation_id": operation_id, "window": {"start": spec.start.strftime(_STORED),
                                                     "end": spec.end.strftime(_STORED), "end_is": "exclusive"},
            "timestamps": TIMESTAMPS, "identity": json.loads(identity[0]) if identity else None,
            "pages": {"total": pages, "done": states.get("done", 0), "no_bars": states.get("no_bars", 0),
                      "failed": states.get("failed", 0), "pending": states.get("pending", 0)},
            "page_bars": spec.page_bars, "boundary": boundary, "limits": limits,
            "no_bars_status": list(no_bars), "forming_bars_left_out": forming, "bars_beyond_window": beyond,
            "requests_total": conn.execute("SELECT COALESCE(SUM(attempts),0) FROM pages WHERE symbol=?",
                                           (symbol,)).fetchone()[0],
            **coverage}


def stage(staging: Path, symbols: list[str], interval: str, start: str, end: str, *, budget: int,
          pace_seconds: float, max_gap_bars: int, max_missing_share: float, page_bars: int = MAX_PAGE_BARS,
          no_bars_status: list[int] | None = None, execute: bool = False, sleep=time.sleep) -> dict:
    """Fetch bounded pages into the operation's staging file and report each series. It resumes on the
    same arguments and asks only for pages that are not done. It stops at `budget` and at the first
    HTTP 429. A later run with other limits validates again with no request."""
    path = Path(staging)
    spec = make_spec(symbols, interval, start, end, page_bars=page_bars)
    limits = _limits(max_gap_bars, max_missing_share)
    no_bars = _no_bars(no_bars_status)
    _budget_args(budget, pace_seconds)
    _reserved(path)
    out: dict = {"command": "stage", "execute": execute, "staging": str(path), "operation": spec.identity(),
                 "budget": budget, "requests_planned": len(spec.pages()) * len(spec.symbols), "requests": 0,
                 "stopped": None, "series": []}
    if not execute:
        held = _held_operation(path)
        if held and held["identity"] != spec.identity():
            raise Refusal("staging_other_operation", "the file holds another operation")
        return out
    state = {"requests": 0, "budget": budget, "pace": pace_seconds, "stopped": None}
    with _open_stage(path, spec) as (conn, operation_id):
        out["operation_id"] = operation_id
        for symbol in spec.symbols:
            _fetch_series(conn, symbol, spec, state, no_bars, sleep)
            if state["stopped"]:
                break
        for symbol in spec.symbols:
            report = build_report(conn, operation_id, symbol, spec, limits, no_bars)
            conn.execute("INSERT OR REPLACE INTO staged_reports VALUES (?,?,?,?)",
                         (symbol, int(report["ok"]), json.dumps(report), _now().isoformat()))
            conn.commit()
            out["series"].append(report)
    out["requests"], out["stopped"] = state["requests"], state["stopped"]
    return out


# --------------------------------------------------------------------------------------------- #
# promote
# --------------------------------------------------------------------------------------------- #

def _same_instrument(prior: dict, identity: dict) -> bool:
    pairs = (("provider", PROVIDER), ("provider_symbol", identity.get("symbol")),
             ("exchange", identity.get("exchange")), ("currency_quote", identity.get("currency_quote")))
    return all(str(prior.get(k) or "").strip().casefold() == str(v or "").strip().casefold() for k, v in pairs)


def _compare_with_store(conn, symbol: str, interval: str, report: dict) -> dict:
    """A merge walk over the staged bars and the stored bars of the batch's span, both in time order.
    Only the new rows are held in memory, and a batch that adds nothing holds none."""
    stored = barstore.iter_validated(symbol, interval, report["first"], report["last"])
    held = next(stored, None)
    new_rows: list[dict] = []
    revised = absent = seen = 0
    first_revised = None
    for row in _staged(conn, symbol):
        while held is not None and held[0] < row[0]:
            absent += 1
            held = next(stored, None)
        if held is not None and held[0] == row[0]:
            seen += 1
            if _differs(tuple(held[1:]), tuple(row[1:])):
                revised += 1
                first_revised = first_revised or row[0]
            held = next(stored, None)
        else:
            new_rows.append({"date": row[0], "open": row[1], "high": row[2], "low": row[3], "close": row[4],
                             "volume": row[5]})
    while held is not None:
        absent += 1
        held = next(stored, None)
    return {"new_rows": new_rows, "revised": revised, "first_revised": first_revised, "absent": absent, "seen": seen}


def _promote_one(conn, symbol: str, report: dict, *, execute: bool) -> dict:
    """One passing series: `{"reasons": [...]}` or what it adds to the store. Stored rows are never
    deleted (`replace=False`), so a promote cannot shorten a series. A stored bar that the batch
    changes or lacks is a refusal, and nothing is written for this series."""
    interval = report["interval"]
    step = timedelta(minutes=INTERVAL_MINUTES[interval])
    identity = report.get("identity") or {}
    if symbol not in universe():
        return {"reasons": [{"code": "not_in_universe"}]}
    if identity.get("exchange") != VENUE:
        return {"reasons": [{"code": "identity_mismatch", "detail": f"staged venue {identity.get('exchange')!r}"}]}
    digest = rows_digest(conn, symbol)
    if (digest["rows"], digest["first"], digest["last"], digest["sha256"]) != (
            report["bars"], report["first"], report["last"], report["rows_sha256"]):
        return {"reasons": [{"code": "staged_rows_differ_from_report",
                             "detail": "the staged rows are not the rows this report judged. Run stage again"}]}
    prior = next((p for p in barstore.validated_series(symbol) if p.get("interval") == interval), None)
    earlier: list = []
    if prior:
        if not _same_instrument(prior, identity):
            return {"reasons": [{"code": "identity_differs_from_stored",
                                 "detail": f"stored {prior.get('provider_symbol')!r} on {prior.get('exchange')!r}"}]}
        try:
            earlier = json.loads(prior.get("report") or "{}")["batches"]
        except (ValueError, KeyError, TypeError):
            return {"reasons": [{"code": "provenance_unreadable", "detail": "the stored provenance report is not ours"}]}
        batch_first, batch_last = datetime.fromisoformat(report["first"]), datetime.fromisoformat(report["last"])
        if (batch_first - datetime.fromisoformat(prior["last_ts"]) > step
                or datetime.fromisoformat(prior["first_ts"]) - batch_last > step):
            return {"reasons": [{"code": "would_open_hole", "stored_first": prior["first_ts"],
                                 "stored_last": prior["last_ts"], "batch_first": report["first"],
                                 "batch_last": report["last"]}]}
    compared = _compare_with_store(conn, symbol, interval, report)
    if compared["revised"]:
        return {"reasons": [{"code": "revised_bar", "count": compared["revised"], "first": compared["first_revised"],
                             "detail": "the provider changed a stored bar. It is not overwritten"}]}
    if compared["absent"]:
        return {"reasons": [{"code": "stored_bar_absent", "count": compared["absent"],
                             "detail": "the store holds a bar in this span that the batch lacks"}]}
    new_rows = compared["new_rows"]
    item = {"symbol": symbol, "interval": interval, "bars_new": len(new_rows), "bars_already_stored": compared["seen"],
            "first": report["first"], "last": report["last"], "missing_share": report["missing_share"],
            "largest_gap": report["largest_gap"], "stored_before": _stored_coverage(symbol, interval)}
    if execute and new_rows:
        barstore.save_validated_series(symbol, interval, new_rows, {
            "provider": PROVIDER, "provider_symbol": identity.get("symbol"), "exchange": identity.get("exchange"),
            "currency_base": identity.get("currency_base"), "currency_quote": identity.get("currency_quote"),
            "instrument_type": identity.get("type"), "validated_at": _now().isoformat(),
            "report": json.dumps({"kind": PROVENANCE_KIND, "scope": SCOPE, "timestamps": TIMESTAMPS,
                                  "batches": [*earlier, report]})}, replace=False)
        item["stored_after"] = _stored_coverage(symbol, interval)
    return item


def promote(staging: Path, *, execute: bool = False) -> dict:
    """Move each passing series from the staging file into the validated store, under its own interval.
    A rejected series stays unavailable. The staging file stays on disk, and a repeat adds nothing."""
    path = Path(staging)
    _reserved(path)
    if not path.exists():
        raise Refusal("staging_missing", f"no staging file at {path}")
    held = _read_operation(path)
    out: dict = {"command": "promote", "execute": execute, "staging": str(path), "scope": SCOPE,
                 "operation_id": held["operation_id"], "operation": held["identity"],
                 "promoted": [], "rejected": []}
    conn = (sqlite3.connect(str(path), timeout=0) if execute
            else sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=0))
    try:
        if execute:
            _lock(conn)
        reports = {r[0]: (r[1], json.loads(r[2]))
                   for r in conn.execute("SELECT symbol, ok, report FROM staged_reports").fetchall()}
        for symbol in held["identity"]["symbols"]:
            if symbol not in reports:
                out["rejected"].append({"symbol": symbol, "reasons": [{"code": "not_staged"}]})
                continue
            ok, report = reports[symbol]
            if not ok:
                out["rejected"].append({"symbol": symbol, "reasons": report.get("reasons")})
                continue
            result = _promote_one(conn, symbol, report, execute=execute)
            if "reasons" in result:
                out["rejected"].append({"symbol": symbol, **result})
            else:
                out["promoted"].append(result)
    finally:
        conn.close()
    return out


# --------------------------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------------------------- #

def exit_code(result: dict) -> int:
    """0 only when the command did everything it was asked to do. 2 is a refusal of the whole command."""
    if result.get("refusal"):
        return 2
    if result.get("rejected"):
        return 1
    if not result.get("execute", True):
        return 0
    if result.get("stopped"):
        return 1
    if result.get("command") == "stage" and any(not s["ok"] for s in result["series"]):
        return 1
    if result.get("command") == "discover":
        limits = result["plan_limits"]["state"] != "answered"
        series = any(s["listing"]["state"] != "listed"
                     or any(e["state"] != "answered" for e in s["earliest"].values()) for s in result["series"])
        return int(limits or series)
    return 0


def _parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Bounded intraday crypto USD history. Offline only")
    sub = ap.add_subparsers(dest="cmd", required=True)
    intervals = sorted(INTERVAL_MINUTES, key=INTERVAL_MINUTES.get)

    disc = sub.add_parser("discover", help="listed venues, earliest bar and plan limits. Budgeted")
    disc.add_argument("--symbols", nargs="+", required=True)
    disc.add_argument("--intervals", nargs="+", required=True, choices=intervals)
    disc.add_argument("--budget", type=int, required=True, help="the most requests this run may send")
    disc.add_argument("--pace-seconds", type=float, required=True, help="the wait between two requests")

    for name, text in (("plan", "pages and requests. Sends nothing"), ("stage", "bounded pages into a staging file")):
        cmd = sub.add_parser(name, help=text)
        cmd.add_argument("--symbols", nargs="+", required=True)
        cmd.add_argument("--interval", required=True, choices=intervals)
        cmd.add_argument("--start", required=True, help="UTC. YYYY-MM-DD or YYYY-MM-DDTHH:MM:SS")
        cmd.add_argument("--end", required=True, help="UTC. Not included in the window")
        cmd.add_argument("--page-bars", type=int, default=MAX_PAGE_BARS,
                         help=f"bars in one page, at most {MAX_PAGE_BARS}")
        if name == "stage":
            cmd.add_argument("--staging", type=Path, required=True, help="one file for each operation")
            cmd.add_argument("--budget", type=int, required=True, help="the most requests this run may send")
            cmd.add_argument("--pace-seconds", type=float, required=True, help="the wait between two requests")
            cmd.add_argument("--max-gap-bars", type=int, required=True, help="the largest gap a series may hold")
            cmd.add_argument("--max-missing-share", type=float, required=True, help="0.0 to 1.0 of the window")
            cmd.add_argument("--no-bars-status", nargs="*", type=int, default=[],
                             help="answers measured to mean no bars on a page: 200, 400 or 404")

    prom = sub.add_parser("promote", help="move passing series into the validated store")
    prom.add_argument("--staging", type=Path, required=True)
    for cmd in (disc, sub.choices["stage"], prom):
        cmd.add_argument("--execute", action="store_true", help="without it: report only")
    return ap


def run(args: argparse.Namespace) -> dict:
    """One command's result. A `Refusal` is the result, typed, and never a traceback."""
    try:
        if args.cmd == "discover":
            return discover(args.symbols, args.intervals, budget=args.budget, pace_seconds=args.pace_seconds,
                            execute=args.execute)
        if args.cmd == "plan":
            return plan(args.symbols, args.interval, args.start, args.end, page_bars=args.page_bars)
        if args.cmd == "stage":
            return stage(args.staging, args.symbols, args.interval, args.start, args.end, budget=args.budget,
                         pace_seconds=args.pace_seconds, max_gap_bars=args.max_gap_bars,
                         max_missing_share=args.max_missing_share, page_bars=args.page_bars,
                         no_bars_status=args.no_bars_status, execute=args.execute)
        return promote(args.staging, execute=args.execute)
    except Refusal as exc:
        return {"command": args.cmd, "refusal": {"code": exc.code, "detail": exc.detail}}
    except sqlite3.Error as exc:
        # One series is one transaction, so a series promoted before this call stays whole.
        return {"command": args.cmd, "refusal": {
            "code": "database_error", "detail": f"a database call failed ({type(exc).__name__}). Run the command again"}}


def main(argv: list[str] | None = None) -> None:
    args = _parser().parse_args(argv)
    from app.log_redaction import configure_cli  # noqa: PLC0415 — CLI-only
    configure_cli()
    result = run(args)
    print(json.dumps(result, indent=1, default=str))
    raise SystemExit(exit_code(result))


if __name__ == "__main__":
    main()
