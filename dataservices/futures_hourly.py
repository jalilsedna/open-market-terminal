"""Raw hourly bars and UTC-day rows per contract (MAR-302 phase 4 task 2, design 6.2, 6.3 and C7).

* `futures_hourly` keeps every bar of the bought `ohlcv-1h` files (`providers/databento/hourly.py`), one row
  per root, contract and hour start. A load is idempotent: a bar already stored is kept.
* `futures_daily_contract` keeps one row per root, contract, UTC day and day rule. A UTC day is midnight to
  midnight UTC (`marketdata.sessions.trade_date`, D1). A day with a roll has one row per contract. A day
  without an hourly bar has no row: missing is not zero.
* A read gives each row the vendor condition of its UTC date from `futures_daily_condition`, read at read
  time, so a date the vendor marks later shows its new condition. A date with no recorded condition is
  `None`: it is not presented as `available`.
* Rows are written next to the old CME-day rows of `futures_daily`, never over them, and never over an
  earlier row of this table (C7, first write wins).

Both tables live in `futures_daily.db`, which the box backup copies. No vendor request.
"""
from __future__ import annotations

import re
import sqlite3
from collections.abc import Callable, Iterable
from contextlib import closing
from pathlib import Path
from typing import Any

from dataservices import databento_futures as dbf
from marketdata.sessions import trade_date

DAY_RULE = "utc_day"
_NAME = re.compile(r"^databento-ohlcv-1h-GLBX-([A-Z0-9]+)-\d{4}-\d{2}-\d{2}-\d{4}-\d{2}-\d{2}\.dbn\.zst$")
_DDL = (
    """CREATE TABLE IF NOT EXISTS futures_hourly (
        root TEXT NOT NULL, contract TEXT NOT NULL, ts_s INTEGER NOT NULL, instrument_id INTEGER NOT NULL,
        open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL, volume REAL NOT NULL,
        source_file TEXT NOT NULL, PRIMARY KEY (root, contract, ts_s)) WITHOUT ROWID""",
    """CREATE TABLE IF NOT EXISTS futures_daily_contract (
        root TEXT NOT NULL, contract TEXT NOT NULL, day TEXT NOT NULL, day_rule TEXT NOT NULL,
        open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL, close REAL NOT NULL, volume REAL NOT NULL,
        hours INTEGER NOT NULL, run_id TEXT NOT NULL,
        PRIMARY KEY (root, contract, day, day_rule)) WITHOUT ROWID""",
)
_DAY_COLS = ("root", "contract", "day", "day_rule", "open", "high", "low", "close", "volume", "hours", "run_id")
#: What a read returns: the stored columns and the vendor condition of the day, read at read time.
_READ_COLS = (*_DAY_COLS, "condition")


def _connect(path: Path) -> sqlite3.Connection:
    conn = dbf._connect(path)  # the store's own tables, then ours
    for ddl in _DDL:
        conn.execute(ddl)
    return conn


def contract_of(name: str) -> str | None:
    """The contract of a raw hourly file name, or None for another file."""
    m = _NAME.match(name)
    return m.group(1) if m else None


def root_of_contract(contract: str) -> str:
    """`NQZ5` → `NQ`, `6EH6` → `6E`: a contract is its root, a month code and one year digit."""
    return contract[:-2]


def default_rows_of(path: Path) -> list[dict]:
    """The bars of one raw file through the vendor SDK (a box dependency, loaded lazily)."""
    from dataservices import (
        databento_hourly as dh,  # noqa: PLC0415 — lazy: the SDK is a box dependency
    )
    from providers.databento import futures_history as fh  # noqa: PLC0415
    return fh.hourly_rows(dh.read_store(path))


def load(files: Iterable[Path], *, path: Path | None = None,
         rows_of: Callable[[Path], list[dict]] = default_rows_of) -> dict[str, Any]:
    """Store every bar of the raw files. A file whose bars name more than one instrument is refused whole
    (`two_instruments`). Returns `written` (new bars), `files` and `refused` by file name."""
    target = Path(path) if path is not None else dbf.default_path()
    report: dict[str, Any] = {"written": 0, "files": 0, "refused": {}}
    with closing(_connect(target)) as conn:
        for f in files:
            contract = contract_of(Path(f).name)
            if contract is None:
                report["refused"][Path(f).name] = "not_an_hourly_file"
                continue
            bars = rows_of(Path(f))
            if len({b["instrument_id"] for b in bars}) > 1:
                report["refused"][Path(f).name] = "two_instruments"
                continue
            root = root_of_contract(contract)
            with conn:
                for b in bars:
                    cur = conn.execute(
                        "INSERT OR IGNORE INTO futures_hourly VALUES (?,?,?,?,?,?,?,?,?,?)",
                        (root, contract, int(b["ts_s"]), int(b["instrument_id"]), b["open"], b["high"], b["low"],
                         b["close"], b["volume"], Path(f).name))
                    report["written"] += cur.rowcount
            report["files"] += 1
    return report


def build_utc_days(root: str, *, path: Path | None = None, run_id: str) -> dict[str, Any]:
    """Write the UTC-day rows of every contract of `root` from its stored hourly bars. First write wins.
    Returns `written` and `kept`."""
    target = Path(path) if path is not None else dbf.default_path()
    with closing(_connect(target)) as conn:
        bars = conn.execute("SELECT contract, ts_s, open, high, low, close, volume FROM futures_hourly "
                            "WHERE root=? ORDER BY contract, ts_s", (root,)).fetchall()
        days: dict[tuple[str, str], list[tuple]] = {}
        for bar in bars:
            days.setdefault((bar[0], trade_date(bar[1]).isoformat()), []).append(bar)
        written = 0
        with conn:
            for (contract, day), hs in days.items():
                values = (root, contract, day, DAY_RULE, hs[0][2], max(h[3] for h in hs), min(h[4] for h in hs),
                          hs[-1][5], sum(h[6] for h in hs), len(hs), run_id)
                cur = conn.execute(f"INSERT OR IGNORE INTO futures_daily_contract VALUES "
                                   f"({', '.join('?' * len(_DAY_COLS))})", values)
                written += cur.rowcount
    return {"written": written, "kept": len(days) - written}


def read_contract_days(root: str, *, day_rule: str = DAY_RULE, path: Path | None = None) -> list[dict]:
    """The per-contract daily rows of `root` under `day_rule`, by day then contract. Empty without a store."""
    target = Path(path) if path is not None else dbf.default_path()
    if not target.exists():
        return []
    with closing(dbf._connect_ro(target)) as conn:
        try:
            cols = ", ".join(f"d.{c}" for c in _DAY_COLS)
            rows = conn.execute(f"SELECT {cols}, c.condition FROM futures_daily_contract d "
                                "LEFT JOIN futures_daily_condition c ON c.day = d.day "
                                "WHERE d.root=? AND d.day_rule=? ORDER BY d.day, d.contract", (root, day_rule)).fetchall()
        except sqlite3.OperationalError:
            return []
    return [dict(zip(_READ_COLS, r, strict=True)) for r in rows]
