"""A future never reads another instrument's prices.

`futures_history` once served an index future (NQ, ES, YM, RTY) from its tracking ETF (QQQ, SPY, DIA,
IWM) when the future had no own series. The ETF trades at a different price level (QQQ ~661, NQ
~24,000). The stand-in is removed: a root or an interval with no own series raises the typed
`provider_retired`, and no ETF is asked. These tests replace the old tests, which pinned the stand-in.

Network-free: the ETF read is monkeypatched to fail the test if it is asked.
"""
from __future__ import annotations

import pytest

import circuit
from cache.store import clear
from dataservices import market
from marketdata import provider_state

# No root has a stored series here (`tests/conftest.py`), so every read below has no own series.
pytestmark = pytest.mark.usefixtures("no_stored_futures_series")


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    clear()
    circuit.reset()
    monkeypatch.setattr(market, "etf_history", lambda *a, **k: pytest.fail("a future never asks an ETF"))
    yield
    clear()
    circuit.reset()


@pytest.mark.parametrize("symbol", ["NQ=F", "ES=F", "YM=F", "RTY=F", "GC=F", "CL=F", "6E=F", "ZC=F"])
@pytest.mark.parametrize("interval", ["1d", "1h", "15m"])
def test_a_future_with_no_own_series_is_refused_never_a_stand_in(symbol, interval):
    with pytest.raises(provider_state.ProviderRetired) as err:
        market.futures_history(symbol, start_date="2026-07-01", interval=interval)
    for etf in ("QQQ", "SPY", "DIA", "IWM"):
        assert etf not in str(err.value)
