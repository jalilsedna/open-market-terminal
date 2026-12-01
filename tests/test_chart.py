"""Chart tab — TradingView symbol map + /chart/symbols (no removed data library, runs in CI)."""

from __future__ import annotations

import re

import pytest

#: The registry is per-tenant; these tests exercise one tenant.
OWNER = "__local__"


def _request():
    """A bare unauthenticated Request — `data_owner` resolves it to the local tenant.

    The chart picks come from the CALLER'S registry now, so the router needs a request to
    resolve a tenant from. Building the scope directly keeps these tests free of a TestClient.
    """
    from starlette.requests import Request

    return Request({
        "type": "http", "method": "GET", "path": "/chart/symbols",
        "headers": [], "query_string": b"",
    })



def test_template_tv_symbols_are_valid():
    from marketdata.instrument_templates import INSTRUMENT_TEMPLATES

    pat = re.compile(r"^[A-Z_]+:[A-Z0-9]+!$")
    for code, inst in INSTRUMENT_TEMPLATES.items():
        assert inst.tv_symbol, f"{code} missing tv_symbol"
        assert pat.match(inst.tv_symbol), f"{code} tv_symbol '{inst.tv_symbol}' invalid"


def test_chart_symbols_endpoint_empty_registry(store):
    from app.routers.chart import chart_symbols

    env = chart_symbols(_request())
    assert env.ok is True
    assert env.provider == "tradingview"
    assert env.data["picks"] == []


def test_chart_symbols_from_registry(store):
    from app.routers.chart import chart_symbols

    store.add("futures", "GC=F", label="Gold", meta={"tv_symbol": "COMEX:GC1!", "code": "GC"}, owner=OWNER)
    env = chart_symbols(_request())
    picks = env.data["picks"]
    assert len(picks) == 1
    assert picks[0]["tv_symbol"] == "COMEX:GC1!"


def test_every_futures_template_offers_a_chartable_proxy():
    """TradingView's free widget will not render a CME continuous contract (box 2026-08-05:
    `CME:6E1!` resolved and then answered "This symbol is only available on TradingView"). Every
    templated future therefore needs a freely-chartable stand-in, or its verdict page carries a
    dead panel."""
    from marketdata.instrument_templates import INSTRUMENT_TEMPLATES

    for code, inst in INSTRUMENT_TEMPLATES.items():
        assert inst.tv_proxy_symbol, f"{code} has no chartable proxy"
        assert ":" in inst.tv_proxy_symbol, f"{code} proxy needs an exchange prefix"
        assert inst.tv_proxy_name, f"{code} proxy is unlabelled — it would pass as the contract"
        assert inst.tv_proxy_symbol != inst.tv_symbol, f"{code} proxy is the gated contract"


def test_the_proxy_resolves_for_instruments_seeded_before_the_column_existed(store):
    """🔴 Instruments already in the registry carry no `tv_proxy_symbol` in their metadata, so a
    lookup that read only `meta` would leave every ALREADY-TRACKED future with the dead widget
    this exists to replace — a fix that works for new instruments only, which reads as fixed."""
    from app.routers.chart import chart_symbols

    # Exactly what an instrument seeded before this change looks like: no proxy keys.
    store.add("futures", "6E=F", label="Euro FX", meta={"tv_symbol": "CME:6E1!", "code": "6E"}, owner=OWNER)
    pick = chart_symbols(_request()).data["picks"][0]
    assert pick["tv_proxy_symbol"] == "FX:EURUSD"
    assert pick["tv_proxy_name"] == "EUR/USD spot"


def test_a_non_futures_instrument_is_offered_no_proxy(store):
    """Only the entitlement-gated contracts need a stand-in. An equity charts itself, and
    offering a proxy where none is needed would swap a correct chart for a different instrument."""
    from app.routers.chart import chart_symbols

    store.add("equity", "NVDA", label="Nvidia", meta={"tv_symbol": "NASDAQ:NVDA"}, owner=OWNER)
    pick = chart_symbols(_request()).data["picks"][0]
    assert pick["tv_proxy_symbol"] == ""


def test_chart_symbols_carry_the_registry_symbol(store):
    """A pick must be findable by the symbol a surface actually holds. Futures carry a shorthand
    `code` (`GC`) alongside the registry symbol (`GC=F`); emitting only the code sent every
    futures chart through the raw-symbol fallback and TradingView answered "This symbol doesn't
    exist" (operator, box 2026-08-05)."""
    from app.routers.chart import chart_symbols

    store.add("futures", "6E=F", label="Euro FX", meta={"tv_symbol": "CME:6E1!", "code": "6E"}, owner=OWNER)
    pick = chart_symbols(_request()).data["picks"][0]
    assert pick["code"] == "6E"
    assert pick["symbol"] == "6E=F"


@pytest.fixture
def store(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "terminal.db"))
    import config

    config.get_settings.cache_clear()
    from services import custom_store

    yield custom_store
    config.get_settings.cache_clear()
