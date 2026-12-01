"""Unified instrument registry — no removed data library, CI-gated."""

from __future__ import annotations

import pytest

#: Registry rows are per-tenant; these tests exercise one tenant.
OWNER = "__local__"


@pytest.fixture
def reg(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "terminal.db"))
    import config

    config.get_settings.cache_clear()
    from services import instruments

    yield instruments
    config.get_settings.cache_clear()


def test_starts_empty(reg):
    assert reg.list_all(owner=OWNER) == []


def test_ensure_adds_when_missing(reg):
    inst = reg.ensure("equity", "CBRL", owner=OWNER)
    assert inst.id == "equity:CBRL"
    assert reg.resolve("CBRL", owner=OWNER).symbol == "CBRL"
    # Idempotent — returns existing row.
    again = reg.ensure("equity", "CBRL", owner=OWNER)
    assert again.id == inst.id
    assert len(reg.list_all(owner=OWNER)) == 1


def test_add_resolve_remove(reg):
    inst = reg.add("crypto", "BTC-USD", label="Bitcoin", owner=OWNER)
    assert inst.id == "crypto:BTC-USD"
    assert reg.resolve("crypto:BTC-USD", owner=OWNER).symbol == "BTC-USD"
    assert reg.resolve("BTC-USD", owner=OWNER).id == "crypto:BTC-USD"
    assert reg.remove("crypto:BTC-USD", owner=OWNER) is True
    assert reg.list_all(owner=OWNER) == []


def test_futures_template_enriches_meta(reg):
    inst = reg.add("futures", "GC=F", owner=OWNER)
    assert inst.meta.get("cot_code") == "088691"
    assert inst.code == "GC"
    assert inst.capabilities()["cot"] is True


def test_non_template_futures_resolves_cot_from_root(reg):
    # CL (crude) isn't a template, but it's in the CFTC code map → COT works.
    inst = reg.add("futures", "CL=F", owner=OWNER)
    assert inst.meta.get("cot_code") in (None, "067651")  # filled on add OR resolved
    assert inst.cot_code == "067651"
    assert inst.capabilities()["cot"] is True


def test_forex_inherits_futures_cot_and_capability():
    # Spot FX / metals resolve their CME/COMEX futures COT → the standalone COT panel works.
    from services.instruments import TrackedInstrument
    eur = TrackedInstrument(id="EURUSD", asset="forex", symbol="EURUSD", label="EUR/USD")
    assert eur.cot_code == "099741" and eur.capabilities()["cot"] is True     # via 6E
    gold = TrackedInstrument(id="XAUUSD", asset="forex", symbol="XAUUSD", label="Gold")
    assert gold.cot_code == "088691" and gold.capabilities()["cot"] is True   # via GC
    # An exotic cross has no futures COT → no capability (per-instrument, not blanket).
    cross = TrackedInstrument(id="EURGBP", asset="forex", symbol="EURGBP", label="EUR/GBP")
    assert cross.cot_code is None and cross.capabilities()["cot"] is False


def test_unmapped_futures_has_no_cot(reg):
    inst = reg.add("futures", "XYZ=F", owner=OWNER)
    assert inst.cot_code is None
    assert inst.capabilities()["cot"] is False


def test_cot_code_for_helper():
    from marketdata.instrument_templates import cot_code_for

    assert cot_code_for("CL") == "067651"
    assert cot_code_for("ES") == "13874A"
    assert cot_code_for("cl=f") == "067651"
    assert cot_code_for("NOPE") is None
    assert cot_code_for(None) is None


def test_equity_no_cot(reg):
    inst = reg.add("equity", "AAPL", owner=OWNER)
    assert inst.capabilities()["cot"] is False
    assert inst.capabilities()["fundamentals"] is True


def test_seed_defaults_on_empty_then_noop(reg):
    n = reg.seed_defaults(owner=OWNER)
    assert n == len(reg.DEFAULT_SEED) + len(reg.DEFAULT_FOREX_SEED)
    codes = {i.code for i in reg.list_all(owner=OWNER)}
    assert {"6E", "6B", "GC", "NQ", "YM"} <= codes
    # Spot forex + metals are seeded as `forex` instruments.
    forex_syms = {i.symbol for i in reg.list_all(owner=OWNER) if i.asset == "forex"}
    assert {"EURUSD", "USDJPY", "XAUUSD", "XAGUSD"} <= forex_syms
    # Idempotent: a second call seeds nothing because the registry is non-empty.
    assert reg.seed_defaults(owner=OWNER) == 0


def test_seed_skipped_when_user_has_instruments(reg):
    reg.add("crypto", "BTC-USD", owner=OWNER)
    assert reg.seed_defaults(owner=OWNER) == 0
    assert {i.id for i in reg.list_all(owner=OWNER)} == {"crypto:BTC-USD"}


def test_emptied_registry_does_not_reseed(reg):
    # First boot seeds the defaults.
    assert reg.seed_defaults(owner=OWNER) > 0
    # User deletes every instrument → registry empty.
    for inst in reg.list_all(owner=OWNER):
        reg.remove(inst.id, owner=OWNER)
    assert reg.list_all(owner=OWNER) == []
    # A later restart calls seed_defaults again — it must NOT repopulate (the
    # first-boot flag is persisted), so the user's empty registry stays empty.
    assert reg.seed_defaults(owner=OWNER) == 0
    assert reg.list_all(owner=OWNER) == []


def test_preexisting_registry_marks_seeded(reg):
    # Upgrade path: a registry that predates the flag shouldn't get re-seeded if the
    # user later empties it. The first seed_defaults marks it seeded as a no-op.
    reg.add("equity", "AAPL", owner=OWNER)
    assert reg.seed_defaults(owner=OWNER) == 0
    reg.remove("equity:AAPL", owner=OWNER)
    assert reg.seed_defaults(owner=OWNER) == 0   # flag was set on the first (no-op) call


def test_ensure_default_book_adds_missing_without_removing(reg):
    # A populated/polluted registry: seed_defaults would no-op here.
    reg.add("crypto", "BTC-USD", owner=OWNER)
    reg.add("equity", "DSY", owner=OWNER)  # transient pollution we must NOT remove
    assert reg.seed_defaults(owner=OWNER) == 0

    result = reg.ensure_default_book(owner=OWNER)
    assert result["added_count"] > 0
    ids = {i.id for i in reg.list_all(owner=OWNER)}
    # Forex+metals book is now present, pollution untouched.
    assert {"forex:EURUSD", "forex:XAUUSD", "futures:GC=F"} <= ids
    assert "crypto:BTC-USD" in ids and "equity:DSY" in ids

    # Idempotent: a second call adds nothing.
    again = reg.ensure_default_book(owner=OWNER)
    assert again["added_count"] == 0


def test_prune_removes_only_named(reg):
    reg.add("equity", "AAPL", owner=OWNER)
    reg.add("equity", "DSY", owner=OWNER)     # junk to prune
    reg.add("equity", "SMCX", owner=OWNER)    # junk to prune
    result = reg.prune(["DSY", "SMCX", "NOPE"], owner=OWNER)
    assert result["removed_count"] == 2
    assert "NOPE" in result["not_found"]
    ids = {i.id for i in reg.list_all(owner=OWNER)}
    assert "equity:AAPL" in ids               # untouched
    assert "equity:DSY" not in ids and "equity:SMCX" not in ids
