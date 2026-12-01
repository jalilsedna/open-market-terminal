"""Daily bars of the TickStream ETF and index levels, recorded from the live feed (MAR-230 item 2).

Why: the owner decided (2026-11-20) that the daily history of these symbols stays on Twelve Data
until our own recording of the TickStream feed holds 200 days. The TickStream docs name no ETF or
index history (`/docs/historical`, read 2026-11-20). So this module records the days.

What a day is (owner decision 2026-11-20, "with a short gap allowed"):
  * **The US cash session**, 09:30 to 16:00 New York time, Monday to Friday. There is no holiday
    calendar. A holiday has no level, so it is `no_level` and does not count.
  * **Open, high, low, close** are of the levels the feed received inside the session. The vendor
    polls a level about every 2 s and publishes it on change (`/docs/symbols`). So the high and the
    low are of these samples, not the exchange's own high and low (`hl_basis`). The close is the last
    level received, not the official close (`close_basis`). There is no volume: a level frame has
    size 0.
  * **Coverage.** A level is `realtime` after a run of in-window frames on one connection (the
    runtime's delay evidence). Coverage starts at the first frame of that run, and the run's levels
    enter the bar. A run that breaks before it is complete is dropped. A flagged frame, or the
    `WARM_MAX` bound, starts the held frames again, so coverage can only start later. Before this
    rule, each reconnect lost about 100 s of SPY (box, 2026-11-20). Coverage stops at a disconnect,
    at the end of the feed, or at a frame whose delay class is not `realtime`. A flat level sends
    no frame. So coverage continues between frames while the connection is up. A dead
    socket counts as covered until the runtime sees it end. The gap allowance bounds that error.
  * **The open.** When one covering connection runs across 09:30, the last level before 09:30 is
    the open and enters the high and the low, but only when it is at most `CARRY_MAX_S` older than
    09:30. Otherwise the open is the first level in the session. A carried level alone never makes
    a day: a holiday or a quiet symbol with no level inside the session is `no_level`.
  * **Status** after the session ends (plus `SETTLE_S`):
      complete    at least one level received inside the session, and at most `GAP_MAX_S` (1,200 s)
                  of the session not covered;
      incomplete  more than `GAP_MAX_S` not covered, `reason` names the seconds;
      no_level    no level received inside the session.
    Before that the day is `forming`. Only a `complete` day is served and counted. A complete day
    names its gap (`gap_s`). An extreme inside that gap is not in the bar.
  * **A restart.** The recorder writes each changed day every `FLUSH_S`. A new process reads the
    stored day again and adds new coverage. The time between the two processes is not covered.

Storage: SQLite `marketdata/tickstream_level_days.sqlite` beside the app DB. Days only, never raw
levels. Nothing reads these days for a verdict yet. Layering: `dataservices/`, `config` and the
standard library.
"""
from __future__ import annotations

import json
import sqlite3
import threading
from contextlib import closing
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

SOURCE = "tickstream-levels"
NY = ZoneInfo("America/New_York")
SESSION_OPEN = time(9, 30)
SESSION_CLOSE = time(16, 0)
#: Owner decisions 2026-11-20 (300 s) and 2026-11-25 (1,200 s, MAR-230): a day may miss at most this
#: much coverage and still be complete. A complete day names its gap.
GAP_MAX_S = 1200
FLUSH_S = 60
SETTLE_S = 60
#: The oldest level, before 09:30, that may become the open. It stays 300 s: the owner decision of
#: 2026-11-25 changed only the gap allowance.
CARRY_MAX_S = 300
#: The most frames held for one symbol while its realtime evidence builds. Past it the oldest go,
#: so coverage can only shrink.
WARM_MAX = 200
OPEN_BASIS = ("the level carried into the session open on a covering connection (at most 300 s "
              "before 09:30), else the first level received in the session")
HL_BASIS = "the levels received (the vendor polls about every 2 s and publishes on change)"
CLOSE_BASIS = "the last level received in the session, not the official close"
_NEW = {"open": None, "high": None, "low": None, "close": None, "first_ts_s": None, "last_ts_s": None,
        "levels": 0, "status": "forming", "reason": None, "gap_s": None, "updated_s": 0}


def session(day: date) -> tuple[int, int] | None:
    """The session of `day` as UTC seconds `[open, close)`, or None on a weekend."""
    if day.weekday() >= 5:
        return None
    start = datetime.combine(day, SESSION_OPEN, NY)
    end = datetime.combine(day, SESSION_CLOSE, NY)
    return int(start.timestamp()), int(end.timestamp())


def ny_day(ts_s: int) -> date:
    return datetime.fromtimestamp(ts_s, tz=UTC).astimezone(NY).date()


def merge(spans: list[list[int]]) -> list[list[int]]:
    """Sorted, joined `[start, end)` spans. An empty span is dropped. Pure."""
    out: list[list[int]] = []
    for s, e in sorted(spans):
        if e <= s:
            continue
        if out and s <= out[-1][1]:
            out[-1][1] = max(out[-1][1], e)
        else:
            out.append([s, e])
    return out


def covered_s(spans: list[list[int]], s: int, e: int) -> int:
    """The seconds of `[s, e)` that `spans` cover. Pure."""
    return sum(max(0, min(b, e) - max(a, s)) for a, b in merge(spans))


def decide(day: dict[str, Any], *, now_s: int) -> tuple[str, str | None, int | None]:
    """`(status, reason, gap_s)` of one day (module docstring). Pure."""
    win = session(date.fromisoformat(day["day"]))
    if win is None:
        return "no_level", "not a weekday", None
    s, e = win
    if now_s < e + SETTLE_S:
        return "forming", "the session has not ended", None
    gap = (e - s) - covered_s(day["covered"], s, e)
    if day["levels"] == 0:
        return "no_level", "no level received in the session", gap
    if gap > GAP_MAX_S:
        return "incomplete", f"{gap} s of the session not covered (at most {GAP_MAX_S} s allowed)", gap
    return "complete", None, gap


class LevelDayStore:
    """One row per (symbol, New York day). Thread-safe, one connection per call."""

    def __init__(self, path: Path | str) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        with closing(self._connect()) as conn, conn as c:
            c.execute("""CREATE TABLE IF NOT EXISTS level_days (
                symbol TEXT NOT NULL, day TEXT NOT NULL, open TEXT, high TEXT, low TEXT, close TEXT,
                first_ts_s INTEGER, last_ts_s INTEGER, levels INTEGER NOT NULL, covered TEXT NOT NULL,
                status TEXT NOT NULL, reason TEXT, gap_s INTEGER, updated_s INTEGER NOT NULL,
                PRIMARY KEY (symbol, day))""")

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.path, timeout=10)

    def write(self, rows: list[dict[str, Any]]) -> None:
        with self._lock, closing(self._connect()) as conn, conn as c:
            c.executemany(
                "INSERT OR REPLACE INTO level_days VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                [(r["symbol"], r["day"], r["open"], r["high"], r["low"], r["close"], r["first_ts_s"],
                  r["last_ts_s"], r["levels"], json.dumps(r["covered"]), r["status"], r["reason"],
                  r["gap_s"], r["updated_s"]) for r in rows])

    def read(self, symbol: str, start: str | None = None, end: str | None = None) -> list[dict[str, Any]]:
        q, args = "SELECT * FROM level_days WHERE symbol = ?", [symbol]
        if start:
            q, args = q + " AND day >= ?", [*args, start]
        if end:
            q, args = q + " AND day <= ?", [*args, end]
        with closing(self._connect()) as c:
            c.row_factory = sqlite3.Row
            rows = [dict(r) for r in c.execute(q + " ORDER BY day", args)]
        for r in rows:
            r["covered"] = json.loads(r["covered"])
        return rows

    def forming(self) -> list[dict[str, Any]]:
        """Every stored day that is still `forming`."""
        with closing(self._connect()) as c:
            c.row_factory = sqlite3.Row
            rows = [dict(r) for r in c.execute("SELECT * FROM level_days WHERE status = 'forming'")]
        for r in rows:
            r["covered"] = json.loads(r["covered"])
        return rows

    def counts(self) -> dict[str, dict[str, int]]:
        out: dict[str, dict[str, int]] = {}
        with closing(self._connect()) as c:
            for sym, status, n in c.execute(
                    "SELECT symbol, status, COUNT(*) FROM level_days GROUP BY symbol, status"):
                out.setdefault(sym, {})[status] = n
        return out


class Recorder:
    """The days the feed runtime feeds. The runtime calls `on_level` and `on_disconnect` (memory only,
    except the first read of a stored day) and `flush` (the SQLite write) from its pump thread. No
    method raises: a store fault is counted in `errors`. A day whose stored row could not be read is
    not recorded (`_unreadable`), so a write never replaces a stored day with a partial one."""

    def __init__(self, store: LevelDayStore, symbols: tuple[str, ...] | list[str]) -> None:
        self.store = store
        self.symbols = tuple(symbols)
        self._lock = threading.Lock()
        self._days: dict[tuple[str, str], dict[str, Any]] = {}
        self._covering: dict[str, int] = {}          # symbol -> start of the open coverage
        #: symbol -> (price, vendor second) of the last realtime level of that coverage
        self._carried: dict[str, tuple[Decimal, int]] = {}
        #: symbol -> (price, vendor second, receipt second) of the frames that build the evidence
        self._warm: dict[str, list[tuple[Decimal, int, int]]] = {}
        self._dirty: set[tuple[str, str]] = set()
        self._unreadable: set[tuple[str, str]] = set()
        self._next_flush_s = 0
        self.errors = 0
        try:                                         # the days a stopped process left forming
            for row in store.forming():
                self._days[(row["symbol"], row["day"])] = row
        except Exception:  # noqa: BLE001 — counted, the recorder still runs
            self.errors += 1

    def _day(self, symbol: str, day: str) -> dict[str, Any] | None:
        key = (symbol, day)
        if key in self._unreadable:
            return None
        if key not in self._days:
            try:
                stored = self.store.read(symbol, day, day)
            except Exception:  # noqa: BLE001 — the day is not recorded, never overwritten
                self.errors += 1
                self._unreadable.add(key)
                return None
            self._days[key] = stored[0] if stored else {"symbol": symbol, "day": day, "covered": [], **_NEW}
        return self._days[key]

    @staticmethod
    def _set(row: dict[str, Any], p: Decimal, ts_s: int) -> None:
        f = format(p, "f")
        if row["open"] is None:
            row.update(open=f, high=f, low=f, first_ts_s=ts_s)
        if p > Decimal(row["high"]):
            row["high"] = f
        if p < Decimal(row["low"]):
            row["low"] = f
        if row["last_ts_s"] is None or ts_s >= row["last_ts_s"]:
            row["close"], row["last_ts_s"] = f, ts_s

    def _cover(self, symbol: str, until_s: int) -> None:
        """Add the open coverage of `symbol` up to `until_s` to each session it touches. When the
        coverage reaches a session open, the level carried from before the open starts the bar."""
        since = self._covering.get(symbol)
        if since is None or until_s <= since:
            return
        d = ny_day(since)
        while d <= ny_day(until_s):
            win = session(d)
            if win is not None and min(until_s, win[1]) > max(since, win[0]):
                row = self._day(symbol, d.isoformat())
                if row is not None and row["status"] == "forming":
                    row["covered"] = merge([*row["covered"], [max(since, win[0]), min(until_s, win[1])]])
                    carried = self._carried.get(symbol)
                    if (since <= win[0] and row["open"] is None and carried is not None
                            and 0 < win[0] - carried[1] <= CARRY_MAX_S):
                        self._set(row, carried[0], win[0])
                    self._dirty.add((symbol, row["day"]))
            d += timedelta(days=1)
        self._covering[symbol] = until_s

    def on_level(self, symbol: str, *, price: Decimal, ts_s: int, recv_s: int, realtime: bool,
                 warming: bool = False) -> None:
        """One level frame. A frame that is not `realtime` ends the symbol's coverage. A `warming`
        frame is in the window but the evidence is not complete yet: it is held. When the evidence
        becomes complete, the held frames are taken first. Any other frame drops them."""
        if symbol not in self.symbols:
            return
        try:
            with self._lock:
                self._cover(symbol, recv_s)
                if not realtime:
                    self._covering.pop(symbol, None)
                    self._carried.pop(symbol, None)
                    if warming:
                        held = self._warm.setdefault(symbol, [])
                        held.append((Decimal(price), ts_s, recv_s))
                        del held[:-WARM_MAX]
                    else:
                        self._warm.pop(symbol, None)
                    return
                for p, ts, recv in self._warm.pop(symbol, ()):
                    self._take(symbol, p, ts, recv)
                self._take(symbol, Decimal(price), ts_s, recv_s)
        except Exception:  # noqa: BLE001 — never raises into the feed pump
            self.errors += 1

    def _take(self, symbol: str, p: Decimal, ts_s: int, recv_s: int) -> None:
        """One level that counts: it extends the coverage and enters its day. The caller holds the lock."""
        self._cover(symbol, recv_s)
        self._covering.setdefault(symbol, recv_s)
        self._carried[symbol] = (p, ts_s)
        day = ny_day(ts_s)
        win = session(day)
        if win is None or not win[0] <= ts_s < win[1]:
            return
        row = self._day(symbol, day.isoformat())
        if row is None or row["status"] != "forming":
            return                                       # unreadable, or decided: never changes
        self._set(row, p, ts_s)
        row["levels"] += 1
        self._dirty.add((symbol, row["day"]))

    def on_disconnect(self, now_s: int) -> None:
        """The connection ended: every open coverage ends at `now_s`."""
        with self._lock:
            try:
                for symbol in list(self._covering):
                    self._cover(symbol, now_s)
            except Exception:  # noqa: BLE001 — never raises into the feed pump
                self.errors += 1
            finally:
                self._covering.clear()
                self._carried.clear()
                self._warm.clear()

    def flush(self, now_s: int, *, force: bool = False) -> None:
        """Decide each held day, then write every changed one. A day leaves memory only after its
        decided row is written. Never raises."""
        if not force and now_s < self._next_flush_s:
            return
        self._next_flush_s = now_s + FLUSH_S
        try:
            with self._lock:
                for symbol in list(self._covering):
                    self._cover(symbol, now_s)
                for key, row in self._days.items():
                    if row["status"] != "forming":
                        continue
                    status, reason, gap = decide(row, now_s=now_s)
                    if (status, reason, gap) != (row["status"], row["reason"], row["gap_s"]):
                        row.update(status=status, reason=reason, gap_s=gap)
                        self._dirty.add(key)
                snap = {k: dict(self._days[k], covered=list(self._days[k]["covered"])) for k in self._dirty}
            if snap:
                self.store.write([dict(r, updated_s=now_s) for _k, r in sorted(snap.items())])
            with self._lock:
                for key, row in snap.items():
                    if self._days.get(key) == row:       # unchanged since the snapshot
                        self._dirty.discard(key)
                        if row["status"] != "forming":
                            del self._days[key]
        except Exception:  # noqa: BLE001 — a failed write is counted, kept dirty, tried again
            self.errors += 1

    def status(self) -> dict[str, Any]:
        try:
            counts = self.store.counts()
        except Exception:  # noqa: BLE001 — an unreadable store is shown, never raised
            return {"ok": False, "reason": "the level-day store could not be read", "write_errors": self.errors}
        return {"ok": True, "source": SOURCE, "gap_max_s": GAP_MAX_S, "write_errors": self.errors,
                "days": {s: counts.get(s, {}) for s in self.symbols}}


def default_path() -> Path:
    from config import get_settings
    return Path(get_settings().db_path).parent / "marketdata" / "tickstream_level_days.sqlite"


def daily(store: LevelDayStore, symbol: str, start: str | None = None,
          end: str | None = None) -> dict[str, Any]:
    """The `complete` days of `symbol` as rows, and every other stored day in `omitted`."""
    rows, omitted = [], []
    for r in store.read(symbol, start, end):
        if r["status"] == "complete":
            rows.append({"date": r["day"], "open": float(r["open"]), "high": float(r["high"]),
                         "low": float(r["low"]), "close": float(r["close"]), "gap_s": r["gap_s"],
                         "_provider": SOURCE})
        else:
            omitted.append({"date": r["day"], "status": r["status"], "reason": r["reason"]})
    return {"ok": True, "symbol": symbol, "source": SOURCE, "rows": rows, "omitted": omitted,
            "complete_days": len(rows), "open_basis": OPEN_BASIS, "hl_basis": HL_BASIS,
            "close_basis": CLOSE_BASIS}
