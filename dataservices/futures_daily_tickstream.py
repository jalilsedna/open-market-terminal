"""The daily futures bars that TickStream builds after the stored Databento history (MAR-292).

Owner decisions 2026-11-26 (MAR-292):
  * The daily futures series is the bought Databento history, and each new CME day is built from our
    TickStream bars. The Databento daily purchase stops after the point-in-time check of the verdict on
    the switched series. Until then nothing reads these rows for a verdict.
  * A day is a served day of `tickstream_daily.read_daily`: `closed` or `closed_rest_only`, one declared
    contract, and an edge gap of `tickstream_daily.EDGE_GAP_MAX_MIN` minutes or less (marked). A day with a
    span that the archive refilled after a vendor loss event keeps the count in `upstream_gap_spans`. A day
    with 1 to `tickstream_daily.UNPROVEN_SPANS_MAX` undecided spans keeps the count in `unproven_spans`. A day
    with spans that a Databento `trades` read repaired keeps the count in `repaired_spans` (MAR-297).
  * The roll is the TickStream declared roll. Its ratio is the close of the first new-contract minute
    over the close of the last old-contract minute at the declared roll.

Why a table of its own in `futures_daily.db`: the TickStream minute store prunes after
`tickstream_bars.KEEP_DAYS`, and the box backup copies `futures_daily.db` (`scripts/backup_stores.py`).

What it keeps:
  * `futures_daily_tickstream`: one row per root and CME day. First write wins (`INSERT OR IGNORE`): a
    served day is final, and a later read never changes a stored price.
  * `futures_daily_tickstream_rolls`: one measured ratio per root and declared roll.

Layering: `dataservices/` → `marketdata/`, `dataservices/` and the standard library. No vendor request.
"""
from __future__ import annotations

import sqlite3
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from typing import Any

from dataservices import databento_futures as dbf

SOURCE = "tickstream"
#: The longest time between the last old-contract minute and the first new-contract minute that a
#: measured roll ratio may span (owner decision 2026-11-26, MAR-292: 15 minutes; box: GC, HG and SI rolled
#: with 360 s between the two minutes). A longer pause leaves the roll unmeasured. The two minute times are
#: stored with the ratio.
ROLL_MAX_GAP_S = 900

_DDL = (
    """CREATE TABLE IF NOT EXISTS futures_daily_tickstream (
        root TEXT NOT NULL, day TEXT NOT NULL, contract TEXT NOT NULL,
        open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL,
        volume REAL NOT NULL, trades INTEGER NOT NULL, status TEXT NOT NULL,
        edge_open_min INTEGER NOT NULL, edge_close_min INTEGER NOT NULL,
        upstream_gap_spans INTEGER NOT NULL DEFAULT 0,
        unproven_spans INTEGER NOT NULL DEFAULT 0,
        repaired_spans INTEGER NOT NULL DEFAULT 0,
        no_trade_spans INTEGER NOT NULL DEFAULT 0,
        recorded_at_s INTEGER NOT NULL, PRIMARY KEY (root, day))""",
    """CREATE TABLE IF NOT EXISTS futures_daily_tickstream_rolls (
        root TEXT NOT NULL, roll_s INTEGER NOT NULL, old_contract TEXT NOT NULL,
        new_contract TEXT NOT NULL, old_close TEXT NOT NULL, new_close TEXT NOT NULL,
        old_minute_s INTEGER NOT NULL, new_minute_s INTEGER NOT NULL, ratio REAL NOT NULL,
        recorded_at_s INTEGER NOT NULL, PRIMARY KEY (root, roll_s))""",
)
_DAY_COLS = ("root", "day", "contract", "open", "high", "low", "close", "volume", "trades", "status",
             "edge_open_min", "edge_close_min", "upstream_gap_spans", "unproven_spans",
             "repaired_spans", "no_trade_spans", "recorded_at_s")
#: The mark columns that a migration adds to an older table. Each has the DEFAULT 0.
_MARK_COLS = ("upstream_gap_spans", "unproven_spans", "repaired_spans", "no_trade_spans")
_ROLL_COLS = ("root", "roll_s", "old_contract", "new_contract", "old_close", "new_close", "old_minute_s",
              "new_minute_s", "ratio", "recorded_at_s")


def _connect(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    for ddl in _DDL:
        conn.execute(ddl)
    # A table made before a mark column (MAR-292) gets it, with 0 for its stored days.
    cols = {r[1] for r in conn.execute("PRAGMA table_info(futures_daily_tickstream)")}
    for mark in _MARK_COLS:
        if mark not in cols:
            conn.execute(f"ALTER TABLE futures_daily_tickstream ADD COLUMN {mark} INTEGER NOT NULL DEFAULT 0")
    return conn


def _path(path: Path | None) -> Path:
    return Path(path) if path is not None else dbf.default_path()


def record_days(root: str, rows: list[dict[str, Any]], *, now_s: int, path: Path | None = None) -> dict[str, Any]:
    """Store the served rows of `tickstream_daily.read_daily` for `root`. A row of a day already stored is
    kept as it was. Returns the days written and the days already stored."""
    values = []
    for r in rows:
        gap = r.get("_edge_gap") or {}
        values.append((root, r["date"], r["contract"], r["open"], r["high"], r["low"], r["close"], r["volume"],
                       r["trades"], r["_status"], int(gap.get("open_min", 0)), int(gap.get("close_min", 0)),
                       int((r.get("_upstream_gap") or {}).get("spans", 0)),
                       int((r.get("_unproven_spans") or {}).get("spans", 0)),
                       int((r.get("_repaired") or {}).get("spans", 0)),
                       int((r.get("_no_trade_spans") or {}).get("spans", 0)), now_s))
    written: list[str] = []
    with closing(_connect(_path(path))) as conn, conn:
        for v in values:
            cur = conn.execute(f"INSERT OR IGNORE INTO futures_daily_tickstream ({', '.join(_DAY_COLS)}) "
                               f"VALUES ({', '.join('?' * len(_DAY_COLS))})", v)
            if cur.rowcount:
                written.append(v[1])
    return {"written": written, "kept": [v[1] for v in values if v[1] not in written]}


def measure_rolls(runs: list[dict[str, Any]], minutes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The ratio of each declared roll in `runs` (`BarStore.declared_runs`, oldest first) from the stored
    1-minute bars `minutes` (`BarStore.bars`, oldest first). Pure.

    A roll is a run whose contract differs from the run before it. Its ratio is the close of the first
    new-contract minute at or after the new run's `contract_since_s`, over the close of the last
    old-contract minute before it. A roll with no such minute on either side, a pause longer than
    `ROLL_MAX_GAP_S`, or a ratio farther than `dbf.MAX_ROLL_RATIO_DISTANCE` from 1 is reported with
    `ratio` None and a `reason`. It is never stored."""
    out: list[dict[str, Any]] = []
    for before, after in zip(runs, runs[1:], strict=False):
        if before["contract"] == after["contract"]:
            continue
        roll_s = after["contract_since_s"]
        base = {"roll_s": roll_s, "old_contract": before["contract"], "new_contract": after["contract"],
                "ratio": None}
        old = next((m for m in reversed(minutes) if m["contract"] == before["contract"] and m["start_s"] < roll_s),
                   None)
        new = next((m for m in minutes if m["contract"] == after["contract"] and m["start_s"] >= roll_s), None)
        if old is None or new is None:
            out.append({**base, "reason": "no stored minute of the old or the new contract at the roll"})
            continue
        if new["start_s"] - old["start_s"] > ROLL_MAX_GAP_S:
            out.append({**base, "reason": f"the old and the new contract minutes are "
                                          f"{new['start_s'] - old['start_s']} s apart, more than {ROLL_MAX_GAP_S} s"})
            continue
        old_close, new_close = Decimal(str(old["close"])), Decimal(str(new["close"]))
        if old_close <= 0 or new_close <= 0:
            out.append({**base, "reason": "a roll minute close is not a positive price"})
            continue
        ratio = float(new_close / old_close)
        if abs(ratio - 1) > dbf.MAX_ROLL_RATIO_DISTANCE:
            out.append({**base, "reason": f"the ratio {ratio:.6f} is farther than "
                                          f"{dbf.MAX_ROLL_RATIO_DISTANCE} from 1"})
            continue
        out.append({**base, "ratio": ratio, "old_close": str(old_close), "new_close": str(new_close),
                    "old_minute_s": old["start_s"], "new_minute_s": new["start_s"]})
    return out


def record_rolls(root: str, rolls: list[dict[str, Any]], *, now_s: int, path: Path | None = None) -> list[int]:
    """Store each measured roll (`ratio` not None) of `measure_rolls`. First write wins. Returns the
    `roll_s` values written."""
    written: list[int] = []
    with closing(_connect(_path(path))) as conn, conn:
        for r in rolls:
            if r["ratio"] is None:
                continue
            cur = conn.execute(
                f"INSERT OR IGNORE INTO futures_daily_tickstream_rolls ({', '.join(_ROLL_COLS)}) "
                f"VALUES ({', '.join('?' * len(_ROLL_COLS))})",
                (root, r["roll_s"], r["old_contract"], r["new_contract"], r["old_close"], r["new_close"],
                 r["old_minute_s"], r["new_minute_s"], r["ratio"], now_s))
            if cur.rowcount:
                written.append(r["roll_s"])
    return written


def read_days(root: str, *, path: Path | None = None) -> list[dict[str, Any]]:
    """The stored TickStream days of `root`, oldest first. An absent store or table answers no row. The read
    is read-only, so it cannot migrate. A mark column that an older table does not have yet answers its
    DEFAULT 0 in each row."""
    p = _path(path)
    if not p.is_file():
        return []
    with closing(sqlite3.connect(f"file:{p}?mode=ro", uri=True)) as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='futures_daily_tickstream'").fetchone():
            return []
        have = {r[1] for r in conn.execute("PRAGMA table_info(futures_daily_tickstream)")}
        cols = [c for c in _DAY_COLS if c in have or c not in _MARK_COLS]
        rows = conn.execute(f"SELECT {', '.join(cols)} FROM futures_daily_tickstream WHERE root=? "
                            "ORDER BY day", (root,)).fetchall()
    absent = {c: 0 for c in _MARK_COLS if c not in have}
    return [{**absent, **dict(zip(cols, r, strict=True))} for r in rows]


def read_rolls(root: str, *, path: Path | None = None) -> list[dict[str, Any]]:
    """The stored measured rolls of `root`, oldest first. An absent store or table answers no row."""
    p = _path(path)
    if not p.is_file():
        return []
    with closing(sqlite3.connect(f"file:{p}?mode=ro", uri=True)) as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='futures_daily_tickstream_rolls'").fetchone():
            return []
        rows = conn.execute(f"SELECT {', '.join(_ROLL_COLS)} FROM futures_daily_tickstream_rolls WHERE root=? "
                            "ORDER BY roll_s", (root,)).fetchall()
    return [dict(zip(_ROLL_COLS, r, strict=True)) for r in rows]
