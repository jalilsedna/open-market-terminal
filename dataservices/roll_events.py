"""One roll table per source, and the cross-check view (MAR-302 design section 6.3, D3).

`roll_event` holds one row per change of contract, per root, per source:

* `databento`, rule `v.0`: a change of contract in the stored daily series (`futures_daily`). That series
  takes its contract from the Databento `<ROOT>.v.0` mapping (`symbology.resolve`), so the change is the
  vendor's roll. `effective_at` is the start of the first CME day of the new contract (the stored day
  rule, `cme_day`).
* `tickstream`, rule `vendor_declared`: a change between two declared runs that the live verifier
  confirmed (`BarStore.declared_runs`). `effective_at` is the new run's `contract_since_s`.

Each source keeps its own roll (D3). `crosscheck` puts the two side by side per new contract with the
difference in hours. It never picks one.

The table lives in `instruments.db` (`dataservices.instruments.store_path`), next to the instrument master.
The source stores are read only. `futures_daily_rolls` and `futures_daily_tickstream_rolls` stay the ratio
source of `read_adjusted` (design section 9: old stores are frozen). First write wins (`INSERT OR IGNORE`), so a
later `RULE_VERSION` never rewrites a stored row: a new rule version needs its own migration.
No vendor request.

The TickStream archive is one vendor-stitched series with no contract field (design section 9a C1).
`archive_contract` gives an archive bar the Databento `v.0` contract in force, with
`contract_status = derived_from_other_source`. In the roll window (the roll day R and the five weekdays
before R, `marketdata.rolls`), the bar stays `undeclared`, because the TickStream tape can move to the
new contract up to four weekdays before R (owner decision 2026-11-29). An archive bar is never `declared`.
"""
from __future__ import annotations

import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from dataservices import databento_futures as dbf
from dataservices import instruments
from marketdata import rolls as roll_window
from marketdata import sessions
from marketdata.instruments import Refusal

__all__ = ["DERIVED", "RULE_VERSION", "UNDECLARED", "Refusal", "archive_contract", "build", "crosscheck", "events",
           "store"]

RULE_VERSION = "1"
DERIVED = "derived_from_other_source"
UNDECLARED = "undeclared"

_COLS = ("root", "source", "rule", "rule_version", "from_contract", "to_contract", "effective_at",
         "evidence", "run_id", "read_at")
_SCHEMA = """
create table if not exists roll_event (
    root TEXT NOT NULL, source TEXT NOT NULL, rule TEXT NOT NULL, rule_version TEXT NOT NULL,
    from_contract TEXT NOT NULL, to_contract TEXT NOT NULL, effective_at TEXT NOT NULL,
    evidence TEXT NOT NULL, run_id TEXT NOT NULL, read_at TEXT NOT NULL,
    PRIMARY KEY (root, source, effective_at)
);
"""


def _iso(ts_s: int) -> str:
    return datetime.fromtimestamp(ts_s, UTC).isoformat()


def _ro(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True)


def _databento(root: str, futures_path: Path) -> list[dict[str, Any]] | str:
    """The `v.0` changes of contract of `root` in `futures_daily`, or the reason there are none."""
    if not futures_path.exists():
        return "store_missing"
    with closing(_ro(futures_path)) as conn:
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "futures_daily" not in tables:
            return "store_missing"
        days = conn.execute("SELECT day, contract FROM futures_daily WHERE root=? ORDER BY day", (root,)).fetchall()
        conditions = dict(conn.execute("SELECT day, condition FROM futures_daily_condition")) \
            if "futures_daily_condition" in tables else {}
    overlaps = dbf.roll_overlaps([(d, c) for d, c in days], conditions)
    out = []
    for (prev_day, prev), (day, contract) in zip(days, days[1:], strict=False):
        if contract == prev:
            continue
        start_s = dbf.day_start_s(day)
        if start_s is None:
            continue  # not a CME trading day: the stored series never holds one
        overlap = overlaps.get(day, (None, None, None))[2]
        out.append({"rule": "v.0", "from_contract": prev, "to_contract": contract, "effective_at": _iso(start_s),
                    "evidence": f"futures_daily: first {contract} day {day}, last {prev} day {prev_day}, "
                                f"overlap day {overlap or 'none'}"})
    return out


def _tickstream(root: str, bars_path: Path) -> dict[str, list] | str:
    """The declared changes of contract of `root` in the TickStream span store (`rows`), and each time at
    which the vendor declared two contracts (`conflicts`), or the reason there are none. A conflict is
    shown, never resolved: its runs make no roll event. The query is the one of `BarStore.declared_runs`,
    opened read only here because the `BarStore` constructor writes its schema."""
    if not bars_path.exists():
        return "store_missing"
    with closing(_ro(bars_path)) as conn:
        try:
            runs = conn.execute(
                "SELECT contract, contract_since_s FROM spans WHERE root=? AND status='verified' AND "
                "contract IS NOT NULL AND contract_since_s IS NOT NULL "
                "GROUP BY contract, contract_since_s ORDER BY contract_since_s, contract", (root,)).fetchall()
        except sqlite3.OperationalError:
            return "store_missing"
    at: dict[int, list[str]] = {}
    for contract, since_s in runs:
        at.setdefault(int(since_s), []).append(contract)
    conflicts = [{"contract_since_s": t, "contracts": cs} for t, cs in at.items() if len(cs) > 1]
    clean = [(cs[0], t) for t, cs in at.items() if len(cs) == 1]
    rows = []
    for (prev, _), (contract, since_s) in zip(clean, clean[1:], strict=False):
        if contract == prev:
            continue  # a repeated declaration of the same contract is not a roll
        rows.append({"rule": "vendor_declared", "from_contract": prev, "to_contract": contract,
                     "effective_at": _iso(since_s), "evidence": f"contract_since_s={since_s}"})
    return {"rows": rows, "conflicts": conflicts}


def _connect(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.executescript(_SCHEMA)
    return conn


def _insert(conn: sqlite3.Connection, root: str, source: str, rows: list[dict[str, Any]], *, run_id: str,
            read_at: str) -> int:
    """Insert `rows` (first write wins). Returns the number of new rows."""
    written = 0
    for r in rows:
        cur = conn.execute(
            f"INSERT OR IGNORE INTO roll_event ({', '.join(_COLS)}) VALUES ({', '.join('?' * len(_COLS))})",
            (root, source, r["rule"], RULE_VERSION, r["from_contract"], r["to_contract"],
             r["effective_at"], r["evidence"], run_id, read_at))
        written += cur.rowcount
    return written


def store(root: str, source: str, rows: list[dict[str, Any]], *, path: Path | None = None, run_id: str) -> int:
    """Write roll events of `root` from `source` that were read before (for example the box rows of a
    test fixture). Each row has `rule`, `from_contract`, `to_contract`, `effective_at` and `evidence`.
    First write wins. Returns the number of new rows."""
    with closing(_connect(path or instruments.store_path())) as conn, conn:
        return _insert(conn, root, source, rows, run_id=run_id, read_at=datetime.now(UTC).isoformat())


def build(root: str, *, futures_path: Path, bars_path: Path, path: Path | None = None,
          run_id: str) -> dict[str, Any]:
    """Write the roll events of `root` from both sources. Returns per source `written` and `kept`, or the
    `reason` a source gave none (`store_missing`)."""
    target = path or instruments.store_path()
    read_at = datetime.now(UTC).isoformat()
    report: dict[str, Any] = {}
    found = {"databento": _databento(root, Path(futures_path)), "tickstream": _tickstream(root, Path(bars_path))}
    with closing(_connect(target)) as conn, conn:
        for source, rows in found.items():
            if isinstance(rows, str):
                report[source] = {"written": 0, "kept": 0, "reason": rows}
                continue
            conflicts: list = []
            if isinstance(rows, dict):
                rows, conflicts = rows["rows"], rows["conflicts"]
            written = _insert(conn, root, source, rows, run_id=run_id, read_at=read_at)
            report[source] = {"written": written, "kept": len(rows) - written}
            if conflicts:
                report[source]["conflicts"] = conflicts
    return report


def events(root: str, source: str | None = None, *, path: Path | None = None) -> list[dict[str, Any]] | Refusal:
    """The stored roll events of `root` (of one `source` when given), oldest first, or a `Refusal`."""
    target = path or instruments.store_path()
    if not Path(target).exists():
        return Refusal("store_missing", f"no instrument store at {target}")
    with closing(_ro(Path(target))) as conn:
        try:
            sql = f"SELECT {', '.join(_COLS)} FROM roll_event WHERE root=?"
            args: tuple = (root,)
            if source is not None:
                sql, args = sql + " AND source=?", (root, source)
            rows = conn.execute(sql + " ORDER BY effective_at, source", args).fetchall()
        except sqlite3.OperationalError:
            return Refusal("store_missing", "the instrument store has no roll_event table")
    return [dict(zip(_COLS, r, strict=True)) for r in rows]


def crosscheck(root: str, *, path: Path | None = None) -> list[dict[str, Any]] | Refusal:
    """One row per new contract of `root`: the Databento and the TickStream `effective_at`, and
    `diff_hours` (TickStream minus Databento) when both have it. `status` is `both`, `only_databento` or
    `only_tickstream`. Oldest first."""
    got = events(root, path=path)
    if isinstance(got, Refusal):
        return got
    # Pair the n-th roll from A to B of one source with the n-th roll from A to B of the other, so a
    # contract that comes back (A, B, A, B) keeps every event.
    by: dict[tuple[str, str], dict[str, list[str]]] = {}
    for ev in got:
        by.setdefault((ev["from_contract"], ev["to_contract"]), {"databento": [], "tickstream": []})[
            ev["source"]].append(ev["effective_at"])
    out = []
    for (old, new), seen in by.items():
        for i in range(max(len(seen["databento"]), len(seen["tickstream"]))):
            db = seen["databento"][i] if i < len(seen["databento"]) else None
            ts = seen["tickstream"][i] if i < len(seen["tickstream"]) else None
            row: dict[str, Any] = {"root": root, "from_contract": old, "to_contract": new,
                                   "databento": db, "tickstream": ts}
            if db and ts:
                diff = (datetime.fromisoformat(ts) - datetime.fromisoformat(db)).total_seconds() / 3600
                row.update(status="both", diff_hours=round(diff, 2))
            else:
                row.update(status="only_databento" if db else "only_tickstream", diff_hours=None)
            out.append(row)
    return sorted(out, key=lambda r: min(x for x in (r["databento"], r["tickstream"]) if x))


def archive_contract(root: str, ts_s: int, *, path: Path | None = None) -> tuple[str | None, str]:
    """The contract label of a TickStream archive bar of `root` at `ts_s` (epoch seconds), from the stored
    Databento `v.0` rolls (C1). Returns `(contract, "derived_from_other_source")`, or `(None, "undeclared")`
    in a roll window, before the first stored roll, or when `root` has no Databento event. The day of the bar
    is its UTC date (D1)."""
    got = events(root, "databento", path=path)
    if isinstance(got, Refusal) or not got:
        return None, UNDECLARED
    day = sessions.trade_date(ts_s)
    contract = None   # before the first stored roll, the roll that made its old contract front is unknown
    for ev in got:
        r = roll_window.roll_day(ev["effective_at"])
        if roll_window.window_start(r) <= day <= r:
            return None, UNDECLARED
        if r < day:
            contract = ev["to_contract"]
    return (None, UNDECLARED) if contract is None else (contract, DERIVED)
