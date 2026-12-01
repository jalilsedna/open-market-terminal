"""The historical REST research source: a bounded, read-only reader of stored TickStream rows.

Owner authorization 2026-11-01: private exploratory research only. This source class is separate
from `tickstream_verified_bars`. It reads the rows that `dataservices/tickstream_bars.py` already
stored. It does not relax that module, change a stored status or serve a live consumer.

What this module does not do: call a provider, open a socket, start a worker, write a file or
create a store. It returns rows and their digests. `services/research_history.py` judges them.

🔑 Rules:
  * **One consistent read.** One `mode=ro`, `query_only` SQLite connection and one read transaction
    cover every session. The connection closes before any row is judged.
  * **Complete provenance.** `BarStore.spans` omits `contract_since_s`, `live_prints`, `rest_prints`
    and `decided_at_s`. This reader selects every column, with its SQLite type.
  * **Bounded.** Each session has a row bound and a cell bound. The whole read has a time bound.
    A session over a bound is refused and no partial row set is used.
  * **Digests bind everything read.** `source_revision` covers the policy version, the declared
    calendar and limitations, the schema and every selected row. A change to one used cell changes it.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from datetime import date
from typing import Any

from dataservices import research_sources as rs

POLICY_VERSION = "rest_history_admission/1"
LABEL = rs.REST_HISTORY_LABEL
WARNING = rs.REST_HISTORY_WARNING
LIMITATIONS = (
    "the session template is a weekday 09:30-16:00 America/New_York template. No exchange calendar "
    "is integrated. A holiday or an early close is refused as missing data and is not repaired",
    "every admitted minute is a stored bar built from REST prints: the recent /ticks window or the "
    "/history/ticks archive. Ticks can be missing. Raw REST pages are not stored, so tick completeness "
    "cannot be proven after the event",
    "a REST-only span has no live tape agreement. A session that holds one is never a verified or "
    "cross-verified session",
    "the order of prints inside one second is not verified",
    "the contract's last trading day is rule-derived (third Friday). No exchange calendar is integrated",
    "TickStream private-use rights are declared by the owner, not verified. Publication rights are "
    "unverified and every result stays private",
    "results are exploratory and in-sample. They give no strategy approval, publication or live permission",
)

#: The columns this reader needs, with the declared type of `tickstream_bars.BarStore`.
SCHEMA = {
    "spans": (("root", "TEXT"), ("start_s", "INTEGER"), ("end_s", "INTEGER"), ("status", "TEXT"),
              ("reason", "TEXT"), ("contract", "TEXT"), ("contract_since_s", "INTEGER"),
              ("live_prints", "INTEGER"), ("rest_prints", "INTEGER"), ("decided_at_s", "INTEGER")),
    "bars_1m": (("root", "TEXT"), ("start_s", "INTEGER"), ("contract", "TEXT"), ("open", "TEXT"),
                ("high", "TEXT"), ("low", "TEXT"), ("close", "TEXT"), ("volume", "TEXT"),
                ("trades", "INTEGER"), ("buy_volume", "TEXT"), ("sell_volume", "TEXT")),
}
_WHERE = {"spans": "root = ? AND start_s < ? AND end_s > ?",
          "bars_1m": "root = ? AND start_s < ? AND start_s >= ?"}
#: A full session holds 78 spans and 390 minutes. A bound above that lets an off-grid row be read
#: and refused with its own reason.
MAX_SESSION_SPANS = 100
MAX_SESSION_MINUTES = 500
MAX_CELL_LENGTH = 1024
#: Below the 10-second write timeout of `BarStore`, because this read holds the shared lock.
MAX_READ_SECONDS = 8
_PROGRESS_STEPS = 1000


def _sha_record(h: Any, record: object) -> None:
    h.update(json.dumps(record, sort_keys=True, separators=(",", ":")).encode("utf-8"))
    h.update(b"\n")


def _typed(value: object) -> list[object]:
    """One cell with its SQLite type, so `1` and `'1'` hash differently."""
    return [type(value).__name__, value.hex() if isinstance(value, bytes) else value]


def _schema_ok(conn: sqlite3.Connection) -> bool:
    """Every needed column has its declared type, and `(root, start_s)` is the primary key."""
    for table, columns in SCHEMA.items():
        info = conn.execute(f"PRAGMA table_info({table})").fetchall()
        found = {row[1]: str(row[2]).upper() for row in info}
        key = [row[1] for row in sorted(info, key=lambda r: r[5]) if row[5]]
        if key != ["root", "start_s"] or any(found.get(name) != kind for name, kind in columns):
            return False
    return True


def _read_table(conn: sqlite3.Connection, table: str, params: tuple, bound: int) -> tuple[list[dict], dict]:
    """The rows of one table for one session, after a preflight of the row and cell bounds."""
    names = [name for name, _ in SCHEMA[table]]
    longest = ", ".join(f"COALESCE(length({name}), 0)" for name in names)
    count, cell = conn.execute(f"SELECT COUNT(*), COALESCE(MAX(MAX({longest})), 0) FROM {table} "
                               f"WHERE {_WHERE[table]}", params).fetchone()
    preflight = {"table": table, "rows": count, "longest_cell": cell}
    if count > bound or cell > MAX_CELL_LENGTH:
        return [], preflight
    rows = conn.execute(f"SELECT {', '.join(names)} FROM {table} WHERE {_WHERE[table]} ORDER BY start_s",
                        params).fetchall()
    return [dict(zip(names, row, strict=True)) for row in rows], preflight


def _read_session(conn: sqlite3.Connection, root: str, day: date) -> dict[str, Any]:
    lo, hi = rs.session_bounds(day)
    digest = hashlib.sha256()
    spans, span_check = _read_table(conn, "spans", (root, hi, lo), MAX_SESSION_SPANS)
    minutes, minute_check = _read_table(conn, "bars_1m", (root, hi, lo), MAX_SESSION_MINUTES)
    over = (span_check["rows"] > MAX_SESSION_SPANS or minute_check["rows"] > MAX_SESSION_MINUTES
            or max(span_check["longest_cell"], minute_check["longest_cell"]) > MAX_CELL_LENGTH)
    _sha_record(digest, {"session": day.isoformat(), "preflight": [span_check, minute_check]})
    for table, rows in (("spans", spans), ("bars_1m", minutes)):
        for row in rows:
            _sha_record(digest, {"table": table, "row": {k: _typed(v) for k, v in row.items()}})
    return {"day": day, "open_s": lo, "close_s": hi, "over_bound": over,
            "spans": [] if over else spans, "minutes": [] if over else minutes,
            "spans_read": span_check["rows"], "minutes_read": minute_check["rows"],
            "rows_sha256": digest.hexdigest()}


def read_sessions(root: str, days: list[date]) -> dict[str, Any]:
    """Every stored span and 1-minute row of `root` for `days`, read in one transaction. Returns
    `{ok, sessions, source_revision}`, or `{ok: False, code, reason}`. It never creates the store."""
    path = rs._store_path()
    if not path.is_file():
        return {"ok": False, "code": "source_absent", "reason": "no TickStream bar store is recorded"}
    try:
        size = path.stat().st_size
    except OSError:
        return {"ok": False, "code": "source_unreadable", "reason": "the bar store's file metadata could not be read"}
    if size > rs.MAX_STORE_BYTES:
        return {"ok": False, "code": "source_too_large", "reason": f"the bar store exceeds {rs.MAX_STORE_BYTES} bytes"}
    revision = hashlib.sha256()
    _sha_record(revision, {"policy": POLICY_VERSION, "root": root, "schema": SCHEMA,
                           "session_template": rs.SESSION_TEMPLATE, "calendar_source": rs.CALENDAR_SOURCE,
                           "limitations": LIMITATIONS})
    deadline = time.monotonic() + MAX_READ_SECONDS
    sessions = []
    conn = None
    try:
        conn = sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=5, isolation_level=None)
        conn.set_progress_handler(lambda: int(time.monotonic() > deadline), _PROGRESS_STEPS)
        conn.execute("PRAGMA query_only = ON")
        conn.execute("BEGIN")
        conn.execute("SELECT COUNT(*) FROM sqlite_master").fetchone()      # takes the read state
        if not _schema_ok(conn):
            return {"ok": False, "code": "source_schema_unsupported",
                    "reason": "the bar store does not have the expected columns and primary key"}
        for day in days:
            if time.monotonic() > deadline:
                return {"ok": False, "code": "source_read_limit",
                        "reason": f"the read exceeded {MAX_READ_SECONDS} seconds. Nothing was admitted"}
            session = _read_session(conn, root, day)
            _sha_record(revision, session["rows_sha256"])
            sessions.append(session)
    except sqlite3.OperationalError as exc:
        if "interrupted" in str(exc):
            return {"ok": False, "code": "source_read_limit",
                    "reason": f"the read exceeded {MAX_READ_SECONDS} seconds. Nothing was admitted"}
        return {"ok": False, "code": "source_unreadable", "reason": f"the bar store could not be read ({type(exc).__name__})"}
    except Exception as exc:  # noqa: BLE001 — a corrupt or foreign file is unavailable, never empty
        return {"ok": False, "code": "source_unreadable", "reason": f"the bar store could not be read ({type(exc).__name__})"}
    finally:
        if conn is not None:
            conn.close()
    return {"ok": True, "sessions": sessions, "source_revision": revision.hexdigest()}
