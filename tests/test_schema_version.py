"""Each SQLite store stamps its schema version, warns when the file is newer, and this test fails
when a table changes and the version does not. Network-free."""
from __future__ import annotations

import hashlib
import logging
import sqlite3

from app import db
from app.schema_version import stamp
from services import barstore

#: The fingerprint of a fresh schema at each version. A table, column or index change gives a new
#: fingerprint: bump the version constant and add the new pair here, in the same PR.
DB_FINGERPRINTS = {1: "cb8c304c919b5719", 2: "feea5aeaf1fef051",
                   3: "9e47fd06362378d8"}
BARS_FINGERPRINTS = {1: "fd955e93ad24a5e3"}


def _fingerprint(path) -> str:
    with sqlite3.connect(str(path)) as conn:
        rows = conn.execute("SELECT type, name, tbl_name, sql FROM sqlite_master "
                            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name").fetchall()
    return hashlib.sha256(repr(rows).encode()).hexdigest()[:16]


def _user_version(path) -> int:
    with sqlite3.connect(str(path)) as conn:
        return conn.execute("PRAGMA user_version").fetchone()[0]


def test_terminal_db_schema_matches_its_version(tmp_path):
    path = tmp_path / "terminal.db"
    db.init_db(path)
    assert _user_version(path) == db.DB_SCHEMA_VERSION
    assert DB_FINGERPRINTS.get(db.DB_SCHEMA_VERSION) == _fingerprint(path), (
        "terminal.db changed: bump app.db.DB_SCHEMA_VERSION and add the new fingerprint")


def test_bars_db_schema_matches_its_version(tmp_path, monkeypatch):
    path = tmp_path / "bars.db"
    monkeypatch.setattr(barstore, "_path", lambda: path)
    monkeypatch.setattr(barstore, "_STAMPED", set())
    with barstore._db():
        pass
    assert _user_version(path) == barstore.BARS_SCHEMA_VERSION
    assert BARS_FINGERPRINTS.get(barstore.BARS_SCHEMA_VERSION) == _fingerprint(path), (
        "bars.db changed: bump services.barstore.BARS_SCHEMA_VERSION and add the new fingerprint")


def test_a_newer_file_warns_and_is_never_lowered(tmp_path, caplog):
    with sqlite3.connect(str(tmp_path / "x.db")) as conn:
        conn.execute("PRAGMA user_version=7")
        with caplog.at_level(logging.WARNING, logger="uvicorn.error"):
            assert stamp(conn, "x.db", 3) == 7
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 7
    assert any("version 7" in r.getMessage() and "version 3" in r.getMessage() for r in caplog.records)


def test_an_older_file_is_raised_silently(tmp_path, caplog):
    with sqlite3.connect(str(tmp_path / "y.db")) as conn:
        with caplog.at_level(logging.WARNING, logger="uvicorn.error"):
            assert stamp(conn, "y.db", 2) == 0
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 2
    assert not caplog.records
