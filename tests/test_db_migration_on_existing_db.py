"""`init_db` must survive an EXISTING database, not just a fresh one.

🔴 WHY THIS EXISTS. On 2026-08-18 #1053 added `llm_usage.owner` with an ALTER-TABLE migration —
and put its index in `_SCHEMA`. `_SCHEMA` runs BEFORE the migrations, so on any database that
already had the table the index referenced a column that did not exist yet:

    OperationalError: no such column: owner

The whole schema+migration batch is one transaction (deliberately — a half-applied migration must
never persist), so that rolled back EVERY migration. `_ensure_init` then never marks the file
initialized, `_db()` raises on every call, and the entire durable surface goes down. It took the
live box down; `/agents` answered 500 and the System Map's SQLite node reported `error`.

🔑 **THE TEST GAP WAS THE WHOLE STORY: every existing test builds a FRESH database**, where
`CREATE TABLE` already contains the new column and the index is fine. The migration path — the
only one the box ever takes — had no coverage at all. These tests run `init_db` against a
database built from the OLD schema, which is what the box is.
"""
from __future__ import annotations

import pathlib
import re
import sqlite3
import tempfile

import pytest

#: `llm_usage` exactly as it stood before #1053 — no `owner` column.
_PRE_1053_LLM_USAGE = """CREATE TABLE llm_usage (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, day TEXT NOT NULL,
    feature TEXT NOT NULL, provider TEXT, model TEXT,
    prompt_tokens INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    cost_usd REAL)"""


@pytest.fixture
def legacy_db() -> pathlib.Path:
    """A database carrying the pre-migration table WITH a row in it, like the box."""
    path = pathlib.Path(tempfile.mktemp(suffix=".db"))
    conn = sqlite3.connect(str(path))
    conn.execute(_PRE_1053_LLM_USAGE)
    conn.execute("INSERT INTO llm_usage (ts, day, feature, prompt_tokens, completion_tokens, "
                 "cost_usd) VALUES ('2026-08-17T00:00:00Z', '2026-08-17', 'assistant', 10, 5, 0.1)")
    conn.commit()
    conn.close()
    return path


def test_init_db_migrates_an_existing_database(legacy_db):
    """The regression itself: this raised `no such column: owner` and took the box down."""
    from app import db

    db.init_db(legacy_db)          # must not raise

    conn = sqlite3.connect(str(legacy_db))
    cols = {r[1] for r in conn.execute("PRAGMA table_info(llm_usage)")}
    assert "owner" in cols, "the ALTER never ran — the transaction rolled back"


def test_the_migrated_column_gets_its_index_after_the_alter(legacy_db):
    """The index still has to exist — the fix moves WHEN it is created, not whether."""
    from app import db

    db.init_db(legacy_db)
    conn = sqlite3.connect(str(legacy_db))
    idx = [r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='index' AND name='ix_llm_usage_owner'")]
    assert idx == ["ix_llm_usage_owner"]


def test_existing_rows_survive_and_read_as_unattributed(legacy_db):
    """Pre-migration spend belongs to nobody: it must be preserved, and it must NOT be handed to
    a tenant. Back-filling it with a guess would invent an attribution that never existed."""
    from app import db

    db.init_db(legacy_db)
    conn = sqlite3.connect(str(legacy_db))
    assert conn.execute("SELECT COUNT(*) FROM llm_usage").fetchone()[0] == 1
    assert conn.execute("SELECT owner FROM llm_usage").fetchone()[0] is None


def test_init_is_idempotent_on_an_already_migrated_database(legacy_db):
    """`init_db`'s contract is that it is safe to re-run; a second pass must be a no-op."""
    from app import db

    db.init_db(legacy_db)
    db.init_db(legacy_db)          # must not raise on the second pass either


def _migrated_columns() -> set[tuple[str, str]]:
    """`(table, column)` for every column `app/db.py` adds by ALTER, read out of the source.

    Derived rather than listed: a hand-maintained set is one a future migration forgets to join,
    and the guard below is only as good as this is complete.
    """
    src = (pathlib.Path(__file__).resolve().parents[1] / "app" / "db.py").read_text(encoding="utf-8")
    return {(m.group(1), m.group(2)) for m in re.finditer(
        r"ALTER\s+TABLE\s+(\w+)\s+ADD\s+COLUMN\s+(\w+)", src, re.IGNORECASE)}


def _schema_indexes() -> list[tuple[str, str, list[str]]]:
    """`(statement, table, [columns])` for every `CREATE INDEX` in `_SCHEMA`."""
    from app import db

    out = []
    for stmt in db._SCHEMA:
        m = re.search(r"CREATE\s+INDEX(?:\s+IF\s+NOT\s+EXISTS)?\s+\w+\s+ON\s+(\w+)\s*\(([^)]*)\)",
                      stmt, re.IGNORECASE)
        if m:
            cols = [c.strip().split()[0] for c in m.group(2).split(",") if c.strip()]
            out.append((stmt, m.group(1), cols))
    return out


def test_no_schema_index_references_a_migrated_column():
    """🔑 THE CLASS, NOT THE INSTANCE. `_SCHEMA` runs before every ALTER, so an index there over a
    column added by one is the same outage waiting to happen.

    ⚠️ **This check was TEXTUAL until 2026-08-18 — "does the word `owner` appear in a `_SCHEMA`
    index" — and that was wrong in both directions.** It missed any migrated column not called
    `owner`, and it flagged `ix_usage_events_owner`, whose `owner` is declared in its own
    `CREATE TABLE` and is therefore always present when the index runs. Matching on a column NAME
    cannot answer a question about a column's ORIGIN. This version pairs the ALTERs the file
    actually performs against the indexes `_SCHEMA` actually declares, so it is both stricter and
    correct — the guard is on the outage, not on a word.
    """
    migrated = _migrated_columns()
    assert migrated, "no ALTER TABLE … ADD COLUMN found — the parser drifted from app/db.py"

    offenders = [stmt for stmt, table, cols in _schema_indexes()
                 if any((table, c) in migrated for c in cols)]
    assert not offenders, (
        "these indexes sit in _SCHEMA but cover a MIGRATED column, so they run before the ALTER "
        f"that creates it and will roll back the whole migration: {offenders}")


def test_the_guard_would_still_catch_the_1054_outage():
    """The negative control for the check above: with the fix reverted — `ix_llm_usage_owner` back
    in `_SCHEMA` — the guard must fail. A guard that cannot fail is decoration."""
    migrated = _migrated_columns()
    reverted = ("CREATE INDEX IF NOT EXISTS ix_llm_usage_owner ON llm_usage (owner, day)",
                "llm_usage", ["owner", "day"])
    _stmt, table, cols = reverted
    assert any((table, c) in migrated for c in cols), \
        "the guard would NOT have caught #1054 — it is not guarding anything"


def test_an_existing_signal_tracks_table_gains_the_bar_cursor():
    """`bars_through` (the tracker's cursor, 2026-09-26) arrives by ALTER on the box, whose table
    predates it — and a row already in it must survive, readable, with the cursor unset."""
    from app import db

    path = pathlib.Path(tempfile.mktemp(suffix=".db"))
    conn = sqlite3.connect(str(path))
    conn.execute("""CREATE TABLE signal_tracks (
           id TEXT PRIMARY KEY,
           signal_event_id INTEGER, fill_model TEXT NOT NULL,
           symbol TEXT NOT NULL, asset TEXT, direction TEXT NOT NULL,
           zone_low REAL, zone_high REAL,
           stop REAL, original_stop REAL, target REAL, target2 REAL,
           status TEXT NOT NULL DEFAULT 'waiting',
           entry_price REAL, exit_price REAL, last_price REAL,
           breakeven INTEGER NOT NULL DEFAULT 0,
           bars_seen INTEGER NOT NULL DEFAULT 0, last_seen_day TEXT,
           score REAL, conviction INTEGER, confidence TEXT,
           issued_at TEXT, signal_price REAL, opened_at TEXT NOT NULL,
           triggered_at TEXT, trigger_ts TEXT, closed_at TEXT,
           UNIQUE (signal_event_id, fill_model))""")
    conn.execute("INSERT INTO signal_tracks (id, fill_model, symbol, direction, opened_at) "
                 "VALUES ('t1', 'zone', 'EURUSD', 'LONG', '2026-09-01T00:00:00+00:00')")
    conn.commit()
    conn.close()

    db.init_db(path)

    conn = sqlite3.connect(str(path))
    assert "bars_through" in {r[1] for r in conn.execute("PRAGMA table_info(signal_tracks)")}
    assert conn.execute("SELECT id, bars_through FROM signal_tracks").fetchall() == [("t1", None)]


def test_an_existing_entry_watches_table_gains_the_bar_cursor():
    """The live watches' cursor arrives by ALTER too; an open watch in the old table survives."""
    from app import db

    path = pathlib.Path(tempfile.mktemp(suffix=".db"))
    conn = sqlite3.connect(str(path))
    conn.execute("""CREATE TABLE entry_watches (
           id TEXT PRIMARY KEY, owner TEXT NOT NULL,
           created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
           symbol TEXT NOT NULL, asset TEXT, direction TEXT NOT NULL,
           zone_low REAL NOT NULL, zone_high REAL NOT NULL, stop REAL, target REAL,
           target2 REAL,
           status TEXT NOT NULL DEFAULT 'waiting', last_price REAL,
           triggered_at TEXT, closed_at TEXT, note TEXT,
           seen_low REAL, seen_high REAL, seed_ts TEXT, trigger_ts TEXT)""")
    conn.execute("INSERT INTO entry_watches (id, owner, created_at, updated_at, symbol, "
                 "direction, zone_low, zone_high, status) VALUES ('w1', 'ann', "
                 "'2026-09-01T00:00:00+00:00', '2026-09-01T00:00:00+00:00', 'EURUSD', 'LONG', "
                 "1.1, 1.2, 'triggered')")
    conn.commit()
    conn.close()

    db.init_db(path)

    conn = sqlite3.connect(str(path))
    assert "bars_through" in {r[1] for r in conn.execute("PRAGMA table_info(entry_watches)")}
    assert conn.execute("SELECT id, status, bars_through FROM entry_watches").fetchall() == [
        ("w1", "triggered", None)]


#: `forecast_log` exactly as it stood before the tracker ledger change.
_PRE_MAR181_FORECAST_LOG = (
    """CREATE TABLE forecast_log (
           id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL,
           symbol TEXT NOT NULL, asset TEXT, timeframe TEXT NOT NULL,
           anchor_date TEXT NOT NULL, horizon INTEGER, model TEXT,
           last_close REAL, direction TEXT, median_change_pct REAL,
           close_median TEXT, close_quantiles TEXT,
           UNIQUE (symbol, timeframe, anchor_date))""",
    "CREATE INDEX ix_forecast_log_sym ON forecast_log (symbol, timeframe, id)",
)


def _forecast_objects(path) -> set:
    conn = sqlite3.connect(str(path))
    try:
        return set(conn.execute(
            "SELECT type, name FROM sqlite_master WHERE tbl_name='forecast_log'").fetchall())
    finally:
        conn.close()


def test_init_db_drops_the_retired_forecast_log(tmp_path):
    from app import db

    path = tmp_path / "old.db"
    conn = sqlite3.connect(str(path))
    for ddl in _PRE_MAR181_FORECAST_LOG:
        conn.execute(ddl)
    conn.execute("INSERT INTO forecast_log (ts, symbol, timeframe, anchor_date) "
                 "VALUES ('2026-11-01T00:00:00+00:00', 'ES', '1d', '2026-10-30')")
    conn.commit()
    conn.close()
    assert {("table", "forecast_log"), ("index", "ix_forecast_log_sym")} <= _forecast_objects(path)

    db.init_db(path)
    assert _forecast_objects(path) == set()
    db.init_db(path)
    assert _forecast_objects(path) == set()


def test_init_db_without_forecast_log_is_a_no_op(tmp_path):
    from app import db

    path = tmp_path / "fresh.db"
    db.init_db(path)
    assert _forecast_objects(path) == set()

    def tables() -> set:
        conn = sqlite3.connect(str(path))
        try:
            return {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        finally:
            conn.close()

    before = tables()
    db.init_db(path)
    assert tables() == before
