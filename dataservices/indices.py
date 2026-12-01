"""Index symbol → liquid ETF proxy.

Broker index CFDs (`SPXUSD`, `US500`, `NAS100`, `US30`, …) have no fundamentals
of their own, so the symbol normalizer maps them to the tracking **ETF** (SPY /
QQQ / DIA / IWM) and runs the equity research path on that. US indices only for
now. Add broker-specific aliases here — never scatter index literals in
`services/` (CLAUDE.md symbol-map rule).
"""

from __future__ import annotations

# Broker/alias form (UPPER, broker suffix already stripped) → tracking ETF.
INDEX_PROXY: dict[str, str] = {
    # S&P 500 → SPY
    "SPX": "SPY", "SPX500": "SPY", "SP500": "SPY", "SPXUSD": "SPY",
    "US500": "SPY", "USA500": "SPY", "US500CASH": "SPY", "ES": "SPY",
    # Nasdaq 100 → QQQ
    "NDX": "QQQ", "NDX100": "QQQ", "NDXUSD": "QQQ", "NAS100": "QQQ",
    "NAS": "QQQ", "US100": "QQQ", "USTEC": "QQQ", "USTECH": "QQQ", "NQ": "QQQ",
    # Dow Jones 30 → DIA
    "DJI": "DIA", "DJI30": "DIA", "DJIUSD": "DIA", "US30": "DIA",
    "US30CASH": "DIA", "WS30": "DIA", "DJ30": "DIA", "DOW": "DIA", "YM": "DIA",
    # Russell 2000 → IWM
    "RUT": "IWM", "RTY": "IWM", "US2000": "IWM", "US2000CASH": "IWM",
}


def index_proxy(symbol: str) -> str | None:
    """ETF proxy for a broker index symbol (case-insensitive), or None if it
    isn't a recognized index alias."""
    return INDEX_PROXY.get((symbol or "").strip().upper())
