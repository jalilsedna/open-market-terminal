"""`init_db` takes the write lock first, so another writer cannot make it fail. Network-free.

Measured on the box on 2026-11-05: a `docker compose exec` script failed on its first database use.
`init_db`'s purge raised `sqlite3.OperationalError: database is locked`. The app's scanner sweep was
writing at that time. A deferred `BEGIN` reads first and writes later. In WAL mode the upgrade
from a read to a write fails at once, with no busy wait, when another connection committed in between.
"""
from __future__ import annotations

import sqlite3

from app import db

_REAL_CONNECT = sqlite3.connect


class _Interleaved:
    """A real connection. Right after the first statement inside `init_db`'s transaction, another
    connection tries one write with no busy wait. Its result shows who holds the write lock."""

    def __init__(self, conn: sqlite3.Connection, path: str, outcome: dict) -> None:
        self._conn, self._path, self._outcome = conn, path, outcome
        self._in_txn = False

    def execute(self, sql: str, *args):
        result = self._conn.execute(sql, *args)
        if sql.strip().upper().startswith("BEGIN"):
            self._in_txn = True
        elif self._in_txn and "interloper" not in self._outcome:
            other = _REAL_CONNECT(self._path, timeout=0)
            try:
                other.execute("INSERT OR REPLACE INTO kv (key, value) VALUES ('interloper', '1')")
                other.commit()
                self._outcome["interloper"] = "wrote"
            except sqlite3.OperationalError as exc:
                self._outcome["interloper"] = "waited" if "locked" in str(exc) else f"error: {exc}"
            finally:
                other.close()
        return result

    def __getattr__(self, name):
        return getattr(self._conn, name)


def test_init_db_succeeds_when_another_writer_commits_during_it(tmp_path, monkeypatch):
    path = tmp_path / "t.db"
    db.init_db(path)                                   # the file exists, as on the box
    outcome: dict = {}

    def connect(target, *args, **kwargs):
        return _Interleaved(_REAL_CONNECT(target, *args, **kwargs), str(target), outcome)

    monkeypatch.setattr(db.sqlite3, "connect", connect)
    db.init_db(path)                                   # raised "database is locked" before the fix

    assert outcome["interloper"] == "waited", outcome   # init_db held the write lock from its BEGIN
