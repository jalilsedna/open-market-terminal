"""The futures instrument master: one row per contract per spec range (MAR-302, design section 6.1).

The rows come only from the raw Databento `definition` files (`providers/databento/definitions.py`). A
contract with no definition has no spec: a reader gets a `Refusal` with a named reason, never a value.

* `tick_size` is `min_price_increment` (fixed point, 1e-9) as exact decimal text.
* `point_value` is `unit_of_measure_qty` (fixed point, 1e-9). Not verified on real rows yet:
  `compare_with_code` checks it against the code tables after the first box build.
* `dbn_instrument_id` is a lookup column only. Databento remaps IDs, so it is never a key.
* A micro (`MNQ`) is its own root, taken from the parent symbol of its file. It is never the full contract.

No consumer reads this module in phase 1. The store is `instruments.db` next to the app database. This
module imports only the standard library (`tests/test_marketdata_layering.py`): the DBN reader and the
code tables come from `scripts/instrument_master_build.py`.
"""
from __future__ import annotations

import re
import sqlite3
from collections.abc import Callable, Iterable
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

VENUE = "GLBX"
_SCALE = Decimal(1_000_000_000)
_FILE = re.compile(r"^databento-definition-GLBX-([A-Z0-9]+)-\d{4}-\d{2}-\d{2}-\d{4}-\d{2}-\d{2}\.dbn\.zst$")
# Databento `instrument_class` for an outright future is "F". A spread has "S" or a `-` in its symbol.
_OUTRIGHT = {"F"}

_SCHEMA = """
create table if not exists instrument (
    venue TEXT NOT NULL,
    raw_symbol TEXT NOT NULL,
    root TEXT NOT NULL,
    valid_from TEXT NOT NULL,
    valid_to TEXT NULL,
    dbn_instrument_id INTEGER NULL,
    tick_size TEXT NOT NULL,
    point_value TEXT NOT NULL,
    currency TEXT NULL,
    activation TEXT NULL,
    expiration TEXT NULL,
    source TEXT NOT NULL,
    source_run_id TEXT NOT NULL,
    read_at TEXT NOT NULL,
    PRIMARY KEY (venue, raw_symbol, valid_from)
);
create index if not exists instrument_root on instrument(root, valid_from);
"""


@dataclass(frozen=True)
class Spec:
    venue: str
    raw_symbol: str
    root: str
    valid_from: str
    valid_to: str | None
    dbn_instrument_id: int | None
    tick_size: Decimal
    point_value: Decimal
    currency: str | None
    activation: str | None
    expiration: str | None
    source: str
    source_run_id: str
    read_at: str


@dataclass(frozen=True)
class Refusal:
    reason: str  # no_definition | specs_disagree | store_missing | store_unreadable
    detail: str



def root_of_file(path: Path) -> str | None:
    m = _FILE.match(Path(path).name)
    return m.group(1) if m else None


def _fixed(value: Any) -> str:
    """A fixed-point 1e-9 integer as exact plain decimal text: `20`, `0.25`, never `2E+1`."""
    return format((Decimal(int(value)) / _SCALE).normalize(), "f")


def _ts(value: Any) -> str | None:
    if value in (None, 0) or int(value) >= 2**63 - 1:
        return None
    return datetime.fromtimestamp(int(value) / 1e9, UTC).isoformat(timespec="seconds")



def _outright(rec: Any) -> bool:
    cls = getattr(rec, "instrument_class", "F")
    cls = getattr(cls, "value", cls)
    return "-" not in str(rec.raw_symbol) and str(cls) in _OUTRIGHT


def _connect(path: Path) -> sqlite3.Connection:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    conn.executescript(_SCHEMA)
    return conn


def load(path: Path, raw_files: list[Path], *, run_id: str,
         reader: Callable[[Path], Iterable[Any]]) -> dict:
    """Build the rows from raw files. A record whose spec equals the open row changes nothing. A changed
    spec closes the open row at the new `valid_from` and opens a new row. A reload adds no rows."""
    counts: dict[str, Any] = {"files": 0, "records": 0, "skipped_spreads": 0, "added": 0, "closed": 0,
                              "unknown_files": 0, "empty_files": []}
    read_at = datetime.now(UTC).isoformat(timespec="seconds")
    with _connect(path) as conn:
        for raw in raw_files:
            root = root_of_file(raw)
            if root is None:
                counts["unknown_files"] += 1
                continue
            counts["files"] += 1
            # Stream the file and keep only the outrights: a `.FUT` parent file also holds every spread.
            outrights = []
            for rec in reader(raw):
                counts["records"] += 1
                if _outright(rec):
                    outrights.append(rec)
                else:
                    counts["skipped_spreads"] += 1
            if not outrights:
                counts["empty_files"].append(Path(raw).name)
            outrights.sort(key=lambda r: int(r.ts_event))
            for rec in outrights:
                sym = str(rec.raw_symbol)
                day = datetime.fromtimestamp(int(rec.ts_event) / 1e9, UTC).date().isoformat()
                tick, pv = _fixed(rec.min_price_increment), _fixed(rec.unit_of_measure_qty)
                expiration = _ts(getattr(rec, "expiration", None))
                # One contract is `raw_symbol` plus its expiration: Databento reuses `NQZ6` for 2016 and 2026.
                last = conn.execute(
                    "select valid_from, tick_size, point_value from instrument where venue=? and raw_symbol=?"
                    " and expiration is ? order by valid_from desc limit 1", (VENUE, sym, expiration)).fetchone()
                if last and (last[1], last[2]) == (tick, pv):
                    continue
                if last and last[0] >= day:
                    continue  # an older record than the stored row: a reload, or out of order
                if last:
                    conn.execute("update instrument set valid_to=? where venue=? and raw_symbol=? and valid_from=?"
                                 " and expiration is ?", (day, VENUE, sym, last[0], expiration))
                    counts["closed"] += 1
                conn.execute(
                    "insert into instrument values (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (VENUE, sym, root, day, None, int(rec.instrument_id), tick, pv,
                     getattr(rec, "currency", None) or None, _ts(getattr(rec, "activation", None)),
                     expiration, "databento", run_id, read_at))
                counts["added"] += 1
    return counts


def _row_spec(row: tuple) -> Spec:
    vals = list(row)
    vals[6], vals[7] = Decimal(vals[6]), Decimal(vals[7])
    return Spec(*vals)


def _open(path: Path) -> sqlite3.Connection | Refusal:
    p = Path(path)
    if not p.exists():
        return Refusal("store_missing", f"no instrument store at {p.name}")
    return sqlite3.connect(f"file:{p}?mode=ro", uri=True)


def _valid(at: datetime) -> tuple[str, str]:
    day = at.astimezone(UTC).date().isoformat()
    return day, day


def spec(raw_symbol: str, at: datetime, *, path: Path) -> Spec | Refusal:
    """The row of `raw_symbol` valid at `at`."""
    conn = _open(path)
    if isinstance(conn, Refusal):
        return conn
    day, _ = _valid(at)
    iso = at.astimezone(UTC).isoformat(timespec="seconds")
    with closing(conn), conn:
        # The contract alive at `at`: a reused `raw_symbol` names a different contract in each decade.
        row = conn.execute(
            "select * from instrument where venue=? and raw_symbol=? and valid_from<=?"
            " and (valid_to is null or valid_to>?)"
            " and (activation is null or activation<=?) and (expiration is null or expiration>?)"
            " order by valid_from desc limit 1",
            (VENUE, raw_symbol, day, day, iso, iso)).fetchone()
    if row is None:
        return Refusal("no_definition", f"{raw_symbol} has no definition valid on {day}")
    return _row_spec(row)


def root_spec(root: str, at: datetime, *, path: Path) -> Spec | Refusal:
    """The spec shared by every live contract of `root` at `at`. Live: activation (when known) at or before
    `at`, and expiration (when known) after it. Contracts that disagree on tick size or point value refuse."""
    conn = _open(path)
    if isinstance(conn, Refusal):
        return conn
    day, _ = _valid(at)
    iso = at.astimezone(UTC).isoformat(timespec="seconds")
    with closing(conn), conn:
        rows = conn.execute(
            "select * from instrument where venue=? and root=? and valid_from<=?"
            " and (valid_to is null or valid_to>?)"
            " and (activation is null or activation<=?) and (expiration is null or expiration>?)"
            " order by raw_symbol",
            (VENUE, root, day, day, iso, iso)).fetchall()
    if not rows:
        return Refusal("no_definition", f"{root} has no live contract definition on {day}")
    specs = [_row_spec(r) for r in rows]
    if len({(s.tick_size, s.point_value) for s in specs}) > 1:
        return Refusal("specs_disagree", f"{root} live contracts disagree on {day}: "
                       + ", ".join(f"{s.raw_symbol} {s.tick_size}/{s.point_value}" for s in specs))
    return min(specs, key=lambda s: s.expiration or "9999")


#: The scope roots of phase 1 (owner decision 2026-11-29). Same list as `providers.databento.definitions`.
SCOPE = ("NQ", "ES", "YM", "GC", "SI", "HG", "6E", "6B", "CL",
         "MNQ", "MES", "MYM", "MGC", "SIL", "MHG", "MCL", "M6E", "M6B")



def _text(value: Any) -> str:
    return format(Decimal(str(value)).normalize(), "f")


def _code_values(root: str, tables: dict[str, dict]) -> dict[str, dict[str, str]]:
    out: dict[str, dict[str, str]] = {}
    for name, table in tables.items():
        if name.endswith("._MICRO"):
            hit = [pv for (micro, pv) in table.values() if micro == root and pv is not None]
            if hit:
                out[name] = {"point_value": _text(hit[0])}
        elif root not in table:
            continue
        elif name.endswith("method_lab.CONTRACTS"):
            tick, pv = table[root]
            out[name] = {"tick_size": _text(tick), "point_value": _text(pv)}
        elif "POINT_VALUE" in name:
            out[name] = {"point_value": _text(table[root])}
        else:
            out[name] = {"tick_size": _text(table[root])}
    return out


def compare_with_code(at: datetime, tables: dict[str, dict], *, path: Path,
                      roots: tuple[str, ...] = SCOPE) -> list[dict]:
    """One row per root: the master spec at `at` against each code table (name -> table) that names it."""
    rows: list[dict] = []
    for root in roots:
        code = _code_values(root, tables)
        got = root_spec(root, at, path=path)
        if isinstance(got, Refusal):
            rows.append({"root": root, "status": got.reason, "detail": got.detail, "master": None,
                         "code": code, "differs": []})
            continue
        master = {"tick_size": format(got.tick_size, "f"), "point_value": format(got.point_value, "f")}
        differs = [name for name, vals in code.items() if any(master[k] != v for k, v in vals.items())]
        rows.append({"root": root, "status": "mismatch" if differs else "match", "master": master,
                     "code": code, "differs": differs, "raw_symbol": got.raw_symbol})
    return rows
