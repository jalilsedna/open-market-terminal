"""SQLite persistence layer (ROADMAP C2) — kv, watchlist, history. No removed data library."""

from __future__ import annotations

import pytest

#: The registry is per-tenant, so every watchlist call names a tenant. These tests exercise one.
OWNER = "__local__"


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "terminal.db"))
    import config

    config.get_settings.cache_clear()
    from app import db as _db

    yield _db
    config.get_settings.cache_clear()


def test_busy_timeout_is_set(db):
    """Concurrent writers (the 6-worker parallel scanner, and the scheduler↔request
    write overlap) must wait for the WAL writer lock rather than fail immediately with
    'database is locked' — otherwise best-effort writes (verdict/factor-vote persistence)
    are silently lost under contention."""
    with db._db() as conn:
        (timeout_ms,) = conn.execute("PRAGMA busy_timeout").fetchone()
    assert timeout_ms == db._BUSY_TIMEOUT_MS
    assert timeout_ms >= 1000


def test_kv_roundtrip(db):
    assert db.kv_get("missing", "fallback") == "fallback"
    db.kv_set("k", {"a": 1, "b": [2, 3]})
    assert db.kv_get("k") == {"a": 1, "b": [2, 3]}
    db.kv_set("k", "overwritten")
    assert db.kv_get("k") == "overwritten"


def test_watchlist_crud(db):
    assert db.watchlist_list() == []
    db.watchlist_add("crypto:BTC-USD", "crypto", "BTC-USD", "BTC-USD", owner=OWNER)
    db.watchlist_add("equity:AAPL", "equity", "AAPL", "Apple", owner=OWNER)
    assert [i["id"] for i in db.watchlist_list()] == ["crypto:BTC-USD", "equity:AAPL"]
    # idempotent on id
    db.watchlist_add("crypto:BTC-USD", "crypto", "BTC-USD", "dup", owner=OWNER)
    assert len(db.watchlist_list()) == 2
    assert db.watchlist_remove("crypto:BTC-USD", owner=OWNER) is True
    assert db.watchlist_remove("nope", owner=OWNER) is False
    assert [i["id"] for i in db.watchlist_list()] == ["equity:AAPL"]


def test_persists_across_connections(db):
    # each call opens its own connection — data must survive
    db.watchlist_add("etf:SPY", "etf", "SPY", "SPY", owner=OWNER)
    assert any(i["symbol"] == "SPY" for i in db.watchlist_list())


def test_schema_init_runs_once_per_path(db, monkeypatch):
    # `_db()` is a hot path (entry-monitor scheduler); schema/migrations must be applied
    # once per DB file, not replayed on every connection.
    import config

    key = str(config.get_settings().db_path)
    db._INITIALIZED.discard(key)  # observe the very first init for this fresh tmp DB

    calls = {"n": 0}
    real_init = db.init_db

    def counting_init(path):
        calls["n"] += 1
        return real_init(path)

    monkeypatch.setattr(db, "init_db", counting_init)
    db.kv_set("a", 1)   # first connection → initializes
    db.kv_get("a")      # subsequent connections → must NOT re-initialize
    db.kv_set("b", 2)
    assert calls["n"] == 1
    assert key in db._INITIALIZED


def test_history_snapshots(db):
    db.record_snapshot("vol:GC", {"vol": 0.18}, ts="2026-01-01T00:00:00+00:00")
    db.record_snapshot("vol:GC", {"vol": 0.20}, ts="2026-01-02T00:00:00+00:00")
    db.record_snapshot("vol:NQ", {"vol": 0.30}, ts="2026-01-02T00:00:00+00:00")
    hist = db.history("vol:GC")
    assert [h["value"]["vol"] for h in hist] == [0.20, 0.18]  # newest first
    assert len(db.history("vol:NQ")) == 1
    assert db.history("vol:GC", limit=1) == [
        {"ts": "2026-01-02T00:00:00+00:00", "value": {"vol": 0.20}}
    ]


def test_record_daily_dedup(db):
    assert db.record_snapshot_daily("vol:GC", {"vol": 0.10}, today="2026-01-01") is True
    assert db.record_snapshot_daily("vol:GC", {"vol": 0.20}, today="2026-01-01") is False  # same day
    assert db.record_snapshot_daily("vol:GC", {"vol": 0.30}, today="2026-01-02") is True
    hist = db.history("vol:GC")
    assert [h["value"]["vol"] for h in hist] == [0.30, 0.10]  # 2nd (same-day) skipped
    assert db.series_list() == ["vol:GC"]


def test_series_list_distinct(db):
    db.record_snapshot_daily("regime:macro", {"regime": "risk-on"}, today="2026-01-01")
    db.record_snapshot_daily("vol:NQ", {"vol": 0.3}, today="2026-01-01")
    db.record_snapshot_daily("vol:NQ", {"vol": 0.3}, today="2026-01-02")
    assert db.series_list() == ["regime:macro", "vol:NQ"]


def test_signal_events_append_only_and_read(db):
    # Append-only: two issues for the same symbol keep BOTH rows (unlike verdicts upsert).
    id1 = db.signal_event_record("6A", "futures", "GO", "SHORT", 0.61, 3, "high",
                                 kind="go", detail='{"stop": 0.7004}')
    id2 = db.signal_event_record("6A", "futures", "GO", "SHORT", 0.58, 2, "medium")
    db.signal_event_record("EURUSD", "forex", "GO", "LONG", 0.5, 2, "medium", notified=True)
    assert id2 > id1

    rows = db.signal_events_read(symbols=db.UNSCOPED)
    assert len(rows) == 3
    assert [r["id"] for r in rows] == sorted((r["id"] for r in rows), reverse=True)  # newest-first
    assert all(r["ts"] for r in rows)                                  # every issue timestamped

    only_6a = db.signal_events_read(symbol="6a", symbols=db.UNSCOPED)
    assert len(only_6a) == 2 and only_6a[-1]["detail"] == '{"stop": 0.7004}'
    assert db.signal_events_read(symbol="EURUSD", symbols=db.UNSCOPED)[0]["notified"] == 1


def test_signal_event_mark_notified(db):
    eid = db.signal_event_record("NQ", "futures", "GO", "LONG", 0.7, 3, "high")
    assert db.signal_events_read(symbol="NQ", symbols=db.UNSCOPED)[0]["notified"] == 0
    db.signal_event_mark_notified(eid)
    assert db.signal_events_read(symbol="NQ", symbols=db.UNSCOPED)[0]["notified"] == 1


def test_reset_produced_data_wipes_produced_keeps_config(db):
    # Produced data across several tables + kv state.
    db.signal_event_record("6A", "futures", "GO", "SHORT", 0.6, 3, "high")
    db.verdict_log_record("6A", "futures", "GO", "SHORT", 0.6, 3, "high")
    db.entry_watch_add({"id": "w1", "symbol": "6A", "asset": "futures", "direction": "SHORT",
                        "zone_low": 1.0, "zone_high": 1.1, "status": "waiting"})
    db.factor_votes_record("6A", "futures", {"macro": 1.0})
    db.record_snapshot("vol:GC", 0.2)                    # a snapshot
    db.kv_set("scanner:latest", {"results": [1, 2, 3]})  # produced kv state
    db.kv_set("notify:last_go_symbols", ["6A"])
    # Config / user setup that must survive.
    db.kv_set("openai_api_key", "sk-keep")               # a settings kv value
    db.watchlist_add("EURUSD", "forex", "EURUSD", "EURUSD", owner=OWNER)
    db.user_create("me", "hash", "admin")

    removed = db.reset_produced_data(include_snapshots=True)

    assert removed["signal_events"] >= 1 and removed["verdicts"] >= 1
    assert removed["entry_watches"] >= 1 and removed["snapshots"] >= 1
    assert removed["kv_state_keys"] >= 1
    # Produced data gone.
    assert (db.signal_events_read(symbols=db.UNSCOPED) == []
            and db.verdict_log_read(symbols=db.UNSCOPED) == [])
    assert db.entry_watches_list() == []
    assert db.kv_get("scanner:latest") is None and db.kv_get("notify:last_go_symbols") is None
    # Config kept.
    assert db.kv_get("openai_api_key") == "sk-keep"
    assert any(w["symbol"] == "EURUSD" for w in db.watchlist_list())
    assert db.user_get("me") is not None
