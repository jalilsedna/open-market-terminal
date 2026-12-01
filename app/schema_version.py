"""The schema version of each SQLite store, in `PRAGMA user_version` (MAR-192, owner scope 2026-11-25).

A deploy can change a schema. A rollback then starts older code on that data. Each store stamps its
code version into the file. When the file is newer than the code, the store logs one warning and keeps
working: the owner chose a warning, not a refusal to start, so a wrong stamp never keeps the box down.
The version on disk is never lowered.

Rule for a change (OpenMausBot practice, MAR-192): what version N writes, version N-1 must read. A
change that N-1 cannot read ships in two releases. `tests/test_schema_version.py` fails when a table
changes and the version does not.
"""
from __future__ import annotations

import logging
import sqlite3

_log = logging.getLogger("uvicorn.error")


def stamp(conn: sqlite3.Connection, store: str, version: int) -> int:
    """Write `version` into the file when the file is older. Return the version on disk before the call.
    When the file is newer, log one warning and change nothing."""
    disk = int(conn.execute("PRAGMA user_version").fetchone()[0])
    if disk > version:
        _log.warning("schema %s: the file is version %d, this code knows version %d. Older code is "
                     "running on newer data (a rollback?). The store keeps working.", store, disk, version)
    elif disk < version:
        conn.execute(f"PRAGMA user_version={int(version)}")
    return disk
