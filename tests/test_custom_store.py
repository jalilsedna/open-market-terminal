"""Custom-watchlist store — SQLite-backed CRUD (no removed data library, runs in CI)."""

from __future__ import annotations

import pytest

#: The registry is per-tenant; these tests exercise one tenant.
OWNER = "__local__"


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "terminal.db"))
    import config

    config.get_settings.cache_clear()
    from services import custom_store

    yield custom_store
    config.get_settings.cache_clear()
    config.get_settings.cache_clear()


def test_starts_empty(store):
    assert store.list_items(owner=OWNER) == []


def test_add_list_remove(store):
    e = store.add("crypto", "BTC-USD", owner=OWNER)
    assert e["id"] == "crypto:BTC-USD"
    assert e["asset"] == "crypto"
    assert e["symbol"] == "BTC-USD"
    assert e["label"] == "BTC-USD"
    assert e["meta"] == {}
    store.add("equity", "AAPL", label="Apple", owner=OWNER)
    ids = [i["id"] for i in store.list_items(owner=OWNER)]
    assert ids == ["crypto:BTC-USD", "equity:AAPL"]
    assert store.remove("crypto:BTC-USD", owner=OWNER) is True
    assert [i["id"] for i in store.list_items(owner=OWNER)] == ["equity:AAPL"]
    assert store.remove("nope:nope", owner=OWNER) is False


def test_add_is_idempotent(store):
    store.add("forex", "EURUSD", owner=OWNER)
    store.add("forex", "EURUSD", owner=OWNER)
    assert len(store.list_items(owner=OWNER)) == 1


def test_add_validates(store):
    with pytest.raises(ValueError):
        store.add("bogus", "X", owner=OWNER)
    with pytest.raises(ValueError):
        store.add("crypto", "  ", owner=OWNER)


def test_persists_across_calls(store):
    store.add("etf", "SPY", owner=OWNER)
    # a fresh read (new list_items call) sees the persisted file
    assert any(i["symbol"] == "SPY" for i in store.list_items(owner=OWNER))
