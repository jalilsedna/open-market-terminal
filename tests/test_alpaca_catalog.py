"""Alpaca asset-catalog client + the degradation story it owes the caller.

Network-free: every test monkeypatches `alpaca._get`, the single HTTP boundary.

These pin four defects found 2026-08-16, each of which made a BROKEN Alpaca look
like a WORKING one:
  1. the base URL was concatenated blind, so pasting Alpaca's own printed endpoint
     (which ends `/v2`) produced `/v2/v2/assets` → 404;
  2. an empty/failed catalog was memoized for the full 24h `reference` TTL, so
     fixing the key changed nothing until the next day;
  3. `symbol_search` swallowed the failure with a bare `except: pass`;
  4. the router labelled the envelope from `alpaca_enabled` (key present?) rather
     than from what actually served the hits.
"""

from __future__ import annotations

import pytest

from cache import store
from dataservices import symbol_catalog as sc
from providers.alpaca import catalog as alpaca

_ROWS = [
    {"symbol": "AAPL", "name": "Apple Inc. Common Stock", "class": "us_equity",
     "tradable": True, "exchange": "NASDAQ"},
    {"symbol": "SPY", "name": "SPDR S&P 500 ETF Trust", "class": "us_equity",
     "tradable": True, "exchange": "ARCA"},
]


@pytest.fixture
def alpaca_keys(monkeypatch):
    """Credentials present — `alpaca_enabled` is True but says nothing about validity."""
    monkeypatch.setenv("ALPACA_API_KEY", "PKTESTKEY")
    monkeypatch.setenv("ALPACA_API_SECRET", "s3cr3t")
    import config
    config.get_settings.cache_clear()
    yield
    config.get_settings.cache_clear()


# --- 1. the base URL an operator actually pastes -----------------------------------

@pytest.mark.parametrize("configured, expected", [
    ("https://paper-api.alpaca.markets", "https://paper-api.alpaca.markets"),
    ("https://paper-api.alpaca.markets/", "https://paper-api.alpaca.markets"),
    # What Alpaca's own dashboard prints, and therefore what gets pasted.
    ("https://paper-api.alpaca.markets/v2", "https://paper-api.alpaca.markets"),
    ("https://paper-api.alpaca.markets/v2/", "https://paper-api.alpaca.markets"),
    ("https://api.alpaca.markets/v2", "https://api.alpaca.markets"),
])
def test_base_strips_the_version_suffix(monkeypatch, configured, expected):
    monkeypatch.setenv("ALPACA_API_BASE", configured)
    import config
    config.get_settings.cache_clear()
    assert alpaca._base() == expected
    config.get_settings.cache_clear()


def test_request_url_has_exactly_one_v2(monkeypatch, alpaca_keys):
    monkeypatch.setenv("ALPACA_API_BASE", "https://paper-api.alpaca.markets/v2")
    import config
    config.get_settings.cache_clear()
    seen: dict = {}

    class _Resp:
        def raise_for_status(self): return None
        def json(self): return _ROWS

    def _fake_get(url, **kw):
        seen["url"] = url
        return _Resp()

    import httpx
    monkeypatch.setattr(httpx, "get", _fake_get)
    alpaca._get(alpaca._ASSETS_PATH)
    assert seen["url"] == "https://paper-api.alpaca.markets/v2/assets"
    assert "/v2/v2/" not in seen["url"]
    config.get_settings.cache_clear()


# --- 2. a failure must NOT be memoized for 24 hours --------------------------------

def test_empty_catalog_raises_and_is_not_cached(monkeypatch, alpaca_keys):
    """The bug: `return []` here pinned an empty catalog for the whole `reference` TTL,
    so correcting the key in Settings appeared to do nothing."""
    calls = {"n": 0}

    def _fake(path, params=None):
        calls["n"] += 1
        return []

    monkeypatch.setattr(alpaca, "_get", _fake)
    with pytest.raises(alpaca.AlpacaError):
        sc._us_equity_catalog(status="active")
    # Nothing stored → the next call retries rather than re-serving the emptiness.
    assert store.will_compute(sc._us_equity_catalog, status="active")
    with pytest.raises(alpaca.AlpacaError):
        sc._us_equity_catalog(status="active")
    assert calls["n"] == 2


def test_non_list_payload_raises(monkeypatch, alpaca_keys):
    monkeypatch.setattr(alpaca, "_get", lambda p, params=None: {"message": "forbidden"})
    with pytest.raises(alpaca.AlpacaError):
        sc._us_equity_catalog(status="active")


def test_good_catalog_is_cached(monkeypatch, alpaca_keys):
    calls = {"n": 0}

    def _fake(path, params=None):
        calls["n"] += 1
        return _ROWS

    monkeypatch.setattr(alpaca, "_get", _fake)
    assert len(sc._us_equity_catalog(status="active")) == 2
    assert sc._us_equity_catalog(status="active")
    assert calls["n"] == 1, "a healthy catalog is fetched once and memoized"


def test_status_hint_is_actionable(monkeypatch, alpaca_keys):
    """A bare 'Alpaca HTTP 401' never told the operator WHICH thing was wrong."""
    import httpx

    class _Resp:
        status_code = 401
        def raise_for_status(self):
            raise httpx.HTTPStatusError("401", request=None, response=self)

    monkeypatch.setattr(httpx, "get", lambda url, **kw: _Resp())
    with pytest.raises(alpaca.AlpacaError) as exc:
        alpaca._get(alpaca._ASSETS_PATH)
    assert "401" in str(exc.value)
    assert "paper" in str(exc.value).lower(), "the 401 hint must name the paper/live mismatch"


# --- 3 + 4. the failure has to reach the caller ------------------------------------

def test_search_detail_reports_degraded_when_alpaca_fails(monkeypatch, alpaca_keys):
    from services import symbol_search

    def _boom(path, params=None):
        raise alpaca.AlpacaError("Alpaca HTTP 401 — credentials rejected")

    monkeypatch.setattr(alpaca, "_get", _boom)
    d = symbol_search.search_detail("equity", "AAP", limit=10)

    assert d["degraded"] is True
    assert d["provider"] == "catalog", "a dead provider must not be named as the source"
    assert d["note"] and "401" in d["note"]
    # It still serves what it has — degrade, never crash a surface.
    assert any(h["symbol"] == "AAPL" for h in d["results"])


def test_search_detail_names_alpaca_only_when_it_worked(monkeypatch, alpaca_keys):
    from services import symbol_search

    monkeypatch.setattr(alpaca, "_get", lambda p, params=None: _ROWS)
    d = symbol_search.search_detail("equity", "AAP", limit=10)
    assert d["provider"] == "alpaca+catalog"
    assert d["degraded"] is False
    assert d["note"] is None


def test_search_detail_unconfigured_is_a_note_not_a_failure(no_auth_env):
    from services import symbol_search

    d = symbol_search.search_detail("equity", "MSF", limit=10)
    assert d["degraded"] is False, "absent is not broken"
    assert d["provider"] == "catalog"
    assert d["note"] and "not configured" in d["note"]
    assert any(h["symbol"] == "MSFT" for h in d["results"])


def test_search_keeps_its_list_contract(no_auth_env):
    """`search()` is on the MCP surface — it must still return a plain list."""
    from services import symbol_search

    hits = symbol_search.search("futures", "GC")
    assert isinstance(hits, list)
    assert any(h["symbol"] == "GC=F" for h in hits)


# --- 5. the limit must not be spent on rows the class filter discards -------------

#: Shaped like the box's catalog: AAPL-derivative ETFs crowd out the equities.
_CROWDED = (
    [{"symbol": "AAPG", "name": "AAPG Corp", "class": "us_equity",
      "tradable": True, "exchange": "NASDAQ"}]
    + [{"symbol": s, "name": f"{s} AAPL Leveraged ETF", "class": "us_equity",
        "tradable": True, "exchange": "ARCA"}
       for s in ("AAPW", "AAPU", "AAPE", "AAPB", "APLY", "IOSX")]
    + [{"symbol": "AAPL", "name": "Apple Inc", "class": "us_equity",
        "tradable": True, "exchange": "NASDAQ"},
       {"symbol": "AAP", "name": "Advance Auto Parts", "class": "us_equity",
        "tradable": True, "exchange": "NYSE"}]
)


def test_class_filter_runs_before_the_limit(monkeypatch, alpaca_keys):
    """Box-measured 2026-08-16: `equity 'AAP'` returned 2 of 8 and dropped `AAP`
    itself, because six ETFs matched first and ate the limit."""
    from services import symbol_search

    monkeypatch.setattr(alpaca, "_get", lambda p, params=None: _CROWDED)
    syms = [h["symbol"] for h in symbol_search.search_detail("equity", "AAP", limit=8)["results"]]

    assert "AAP" in syms, "the exact ticker must survive the ETF crowd"
    assert set(syms) == {"AAP", "AAPG", "AAPL"}, "every matching equity fits inside limit=8"
    assert not any(s in syms for s in ("AAPW", "AAPU", "IOSX")), "no ETFs in an equity search"


def test_exact_ticker_ranks_first(monkeypatch, alpaca_keys):
    """Catalog order is Alpaca's and arbitrary — `AAPG` came back ahead of `AAPL`."""
    from services import symbol_search

    monkeypatch.setattr(alpaca, "_get", lambda p, params=None: _CROWDED)
    syms = [h["symbol"] for h in symbol_search.search_detail("equity", "AAP", limit=8)["results"]]
    assert syms[0] == "AAP"

    syms = [h["symbol"] for h in symbol_search.search_detail("equity", "AAPL", limit=8)["results"]]
    assert syms[0] == "AAPL"


def test_etf_search_is_unaffected(monkeypatch, alpaca_keys):
    from services import symbol_search

    monkeypatch.setattr(alpaca, "_get", lambda p, params=None: _CROWDED)
    syms = [h["symbol"] for h in symbol_search.search_detail("etf", "AAP", limit=8)["results"]]
    assert "AAPB" in syms and "APLY" in syms
    assert "AAPL" not in syms and "AAP" not in syms


def test_limit_is_still_honoured(monkeypatch, alpaca_keys):
    monkeypatch.setattr(alpaca, "_get", lambda p, params=None: _CROWDED)
    assert len(sc.list_assets(search="AAP", limit=2, terminal_asset="etf")) == 2


def test_empty_query_does_not_sort_the_whole_catalog(monkeypatch, alpaca_keys):
    """No query → nothing to rank, so it takes the first N and stops early."""
    monkeypatch.setattr(alpaca, "_get", lambda p, params=None: _CROWDED)
    rows = sc.list_assets(search=None, limit=3)
    assert len(rows) == 3
    assert [r["symbol"] for r in rows] == [c["symbol"] for c in _CROWDED[:3]], "catalog order kept"


def test_probe_without_credentials_is_clean(no_auth_env):
    p = sc.probe()
    assert p["ok"] is False
    assert "ALPACA_API_KEY" in p["detail"]


def test_probe_reports_a_rejected_key(monkeypatch, alpaca_keys):
    def _boom(path, params=None):
        raise alpaca.AlpacaError("Alpaca HTTP 401 — credentials rejected")

    monkeypatch.setattr(alpaca, "_get", _boom)
    p = sc.probe()
    assert p["ok"] is False
    assert "401" in p["detail"]


def test_probe_does_not_pull_the_catalog(monkeypatch, alpaca_keys):
    """`/doctor` calls this on every load — it must never trigger the 35k-row fetch."""
    paths: list[str] = []

    def _fake(path, params=None):
        paths.append(path)
        return {"is_open": False}

    monkeypatch.setattr(alpaca, "_get", _fake)
    p = sc.probe()
    assert p["ok"] is True
    assert paths == [alpaca._CLOCK_PATH]
