"""The Alpaca news read of the adapter. Network-free.

The store of the proxy ETF news was removed on 2026-11-25: the box measured 7 articles in a
year for QQQ, SPY, GLD and USO together. The adapter read stays, as the screener reads do."""
from __future__ import annotations

import pytest

from providers.alpaca import marketdata

A1 = {"id": 1, "headline": "Oil rises", "created_at": "2026-11-25T08:00:00Z", "updated_at": "2026-11-25T08:01:00Z",
      "symbols": ["USO", "XOM"], "source": "fiscal.ai"}
A2 = {"id": 2, "headline": "Tech and gold", "created_at": "2026-11-25T09:00:00Z", "updated_at": "2026-11-25T09:05:00Z",
      "symbols": ["QQQ", "GLD"], "source": "fiscal.ai"}


def test_the_news_read_follows_pages_and_asks_for_no_content(monkeypatch):
    seen = []
    pages = [{"news": [A1], "next_page_token": "t1"}, {"news": [A2], "next_page_token": None}]

    def get(path, params=None):
        seen.append((path, dict(params)))
        return pages[len(seen) - 1]

    monkeypatch.setattr(marketdata, "get", get)
    assert marketdata.news(["USO", "QQQ"], start="2026-11-25T00:00:00Z") == [A1, A2]
    assert seen[0][0] == "/v1beta1/news"
    assert seen[0][1]["symbols"] == "USO,QQQ" and seen[0][1]["include_content"] == "false"
    assert seen[0][1]["limit"] == 50 and seen[1][1]["page_token"] == "t1"


def test_the_news_read_raises_when_the_page_cap_is_reached(monkeypatch):
    monkeypatch.setattr(marketdata, "get", lambda path, params=None: {"news": [A1], "next_page_token": "more"})
    with pytest.raises(marketdata.AlpacaDataError):
        marketdata.news(["USO"], start="2026-11-25")
