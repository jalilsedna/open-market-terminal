"""Symbol forms in one place (ROADMAP B-next).

Equity/ETF tickers are portable (AAPL is AAPL everywhere). Crypto and FX pairs are not: the
canonical crypto form is `BTC-USD`, and a compact label writes it `BTCUSD`.

This module is the **one explicit place** for these forms (CLAUDE.md: keep symbol mapping in one
map, not scattered literals). The Twelve Data stream class is below.
"""

from __future__ import annotations

# Legacy crypto base-ticker rebrands → current canonical ticker. A retired ticker
# 404s on every provider (the pair no longer exists), so any stored/legacy symbol is
# normalized to its current name before it reaches a fetcher. Keep this the ONE place
# rebrands live (CLAUDE.md: one explicit map, not scattered literals).
#   • MATIC → POL: the token migration of Sep 2024 (MATIC/USD delisted).
_CRYPTO_BASE_ALIASES = {"MATIC": "POL"}


def canonical_crypto(symbol: str) -> str:
    """Normalize a crypto symbol's base to its current ticker after a rebrand
    ('MATIC-USD' → 'POL-USD'); pass through unchanged when nothing is aliased.

    Applied at the crypto-history fetch chokepoint so a retired ticker (from a stored
    watchlist / logged verdict) resolves to the live pair instead of 404-ing."""
    parts = _split_crypto(symbol)
    if not parts:
        return symbol
    base, quote = parts
    new_base = _CRYPTO_BASE_ALIASES.get(base)
    return f"{new_base}-{quote}" if new_base else symbol


def _split_crypto(symbol: str) -> tuple[str, str] | None:
    """'BTC-USD' → ('BTC','USD'). Requires the canonical dash form."""
    s = symbol.upper().strip()
    if "-" not in s:
        return None
    base, _, quote = s.partition("-")
    if not base or not quote:
        return None
    return base, quote


def _split_fx(symbol: str) -> tuple[str, str] | None:
    """'EURUSD' (or 'EUR/USD', 'EURUSD=X') → ('EUR','USD'). Assumes 3+3 majors."""
    s = symbol.upper().strip().replace("=X", "").replace("/", "")
    if len(s) != 6:
        return None
    return s[:3], s[3:]


def compact_crypto(symbol: str) -> str | None:
    """'BTC-USD' → 'BTCUSD' (the base and the quote, upper case, no dash). None when the symbol is
    not in the canonical dash form. The news panel shows this form as a crypto instrument's ticker."""
    parts = _split_crypto(symbol)
    return "".join(parts) if parts else None


# --- Twelve Data WebSocket symbol → market-hours class ----------------------------------- #
# A streamed quote is only LIVE while its market is open (`services/stream.py`), and the hours
# table (`services/session_clock.market_status`) is keyed by asset class. The stream is keyed
# by Twelve Data's own symbol form (`EUR/USD`, `BTC/USD`, `SPY`), so this places each one on a
# calendar. A symbol it cannot place returns None and its freshness reads UNKNOWN — a guessed
# calendar would let a shut market read live, which is the defect this exists to prevent.

#: ISO fiat codes Twelve Data pairs FX against, plus the spot metals `session_clock` trades on
#: the FX week ("metals (XAUUSD/XAGUSD) resolve as forex here").
_FIAT_AND_SPOT_METALS = frozenset({
    "USD", "EUR", "GBP", "JPY", "CHF", "CAD", "AUD", "NZD", "SEK", "NOK", "DKK", "PLN", "HUF",
    "CZK", "TRY", "ZAR", "MXN", "SGD", "HKD", "CNH", "CNY", "INR", "KRW", "BRL", "ILS",
    "XAU", "XAG", "XPT", "XPD",
})

#: Crypto bases Twelve Data streams as `BASE/QUOTE`. Explicit rather than "anything that is not
#: fiat", because TD also writes non-crypto instruments in slash form (e.g. `WTI/USD`) whose
#: hours are neither 24/7 nor the FX week. ETH, XRP, LTC and BCH were removed (owner decision
#: 2026-11-16, MAR-216: their Coinbase daily history has missing days).
_STREAM_CRYPTO_BASES = frozenset({
    "BTC", "SOL", "ADA", "DOGE", "DOT", "AVAX", "LINK", "POL",
    "MATIC", "BNB", "TRX", "XLM", "ATOM", "UNI",
})


def stream_market_class(symbol: str | None) -> str | None:
    """Twelve Data stream symbol → `session_clock` asset class, or None when unplaceable.

    `EUR/USD`/`XAU/USD` → forex · `BTC/USD` → crypto · `SPY`/`AAPL` → equity. Broker index
    CFDs (`US30`, `US100`, `DJI`) return None: their hours are not in the table, and reading
    them on the equity clock would call a trading CFD closed (or a closed one open)."""
    s = str(symbol or "").strip().upper()
    if not s:
        return None
    if "/" in s:
        base, _, quote = s.partition("/")
        if base in _FIAT_AND_SPOT_METALS and quote in _FIAT_AND_SPOT_METALS:
            return "forex"
        if base in _STREAM_CRYPTO_BASES and quote in _FIAT_AND_SPOT_METALS | {"USDT", "USDC"}:
            return "crypto"
        return None
    from dataservices.indices import index_proxy

    if index_proxy(s):
        return None
    return "equity" if s.isalpha() and len(s) <= 5 else None
