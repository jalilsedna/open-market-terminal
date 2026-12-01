"""`market.proxy_history` — the spot/cash proxy read of a futures row.

Network-free: the index read (`dataservices/price_history.fetch`) and the ETF read are
monkeypatched. An index read never falls back to its
tracking ETF. A futures row that wants an ETF names the ETF as its proxy (`proxy_for`).
"""
from __future__ import annotations

import pytest

from cache.store import clear
from dataservices import market


def _rows(n: int = 3) -> list[dict]:
    return [{"date": f"2026-07-2{i}", "open": 1.0, "high": 1.0,
             "low": 1.0, "close": 100.0 + i, "volume": 1.0} for i in range(n)]


@pytest.fixture(autouse=True)
def _stub_obb(monkeypatch):
    """Cache isolation only — nothing in `market.py` reaches the removed data library any more."""
    clear()


def test_a_failed_index_read_never_serves_the_tracking_etf(monkeypatch):
    """THE REGRESSION: an index read never reads another
    instrument's prices. The index leg's own failure is the answer, and no ETF is consulted."""
    class Retired(Exception):
        pass

    def refuse(*a, **k):
        raise Retired("provider_retired")

    consulted: list[str] = []
    monkeypatch.setattr(market.price_history, "fetch", refuse)
    monkeypatch.setattr(market, "etf_history", lambda sym, **k: consulted.append(sym) or _rows())
    with pytest.raises(Retired):
        market.proxy_history("^NDX")
    assert consulted == [], "the tracking ETF must not stand in for the index"


def test_an_empty_index_read_is_empty_not_the_etf(monkeypatch):
    consulted: list[str] = []
    monkeypatch.setattr(market.price_history, "fetch", lambda *a, **k: [])
    monkeypatch.setattr(market, "etf_history", lambda sym, **k: consulted.append(sym) or _rows())
    assert market.proxy_history("^DJI") == []
    assert consulted == []


def test_index_read_prefers_the_index_when_it_works(monkeypatch):
    """The ETF is a FALLBACK, not a replacement — it trades at a different price level, so a
    working index read must win outright. (^GSPC is a symbol that the index read does serve.)"""
    consulted: list[str] = []
    monkeypatch.setattr(market.price_history, "fetch", lambda *a, **k: _rows(5))
    monkeypatch.setattr(market, "etf_history",
                        lambda sym, **k: consulted.append(sym) or _rows())
    assert len(market.proxy_history("^GSPC")) == 5
    assert consulted == [], "the ETF must not be consulted when the index read works"


def test_non_index_proxies_are_untouched(monkeypatch):
    """FX ('=X') and ETF proxies keep their existing routing — this change is index-only."""
    monkeypatch.setattr(market, "fx_history", lambda sym, **k: [{"sym": sym}])
    monkeypatch.setattr(market, "etf_history", lambda sym, **k: [{"etf": sym}])
    assert market.proxy_history("EURUSD=X") == [{"sym": "EURUSD"}]
    assert market.proxy_history("GLD") == [{"etf": "GLD"}]
