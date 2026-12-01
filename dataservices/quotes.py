"""Latest-price helper — the freshest available quote for one symbol, or None.

Used by the entry-zone monitor and the entry plan's fallback when the live stream has no fresh tick. It
has no quote source (brief 76 R6), so it answers None for every symbol —
the documented "no quote" result each caller already degrades on (never a delayed daily close passed
off as a live price). Retained live prices come from the Twelve Data stream (`services/stream.py`) and,
for futures, the TickStream contract-quote facade (`dataservices/futures_quote.py`; served to the owner only), both read by
their callers directly. A new quote source is a pending integration (`docs/openbb-removal.md` § R6).
"""
from __future__ import annotations


def latest_price(symbol: str, asset: str | None = None) -> float | None:
    """Freshest available price for `symbol`, or None — no quote source since brief 76 R6."""
    bar = latest_bar(symbol, asset)
    return bar["price"] if bar else None


def latest_bar(symbol: str, asset: str | None = None) -> dict | None:
    """`{price, low, high}` for the freshest quote, or None so callers degrade to their own path. No
    quote source since brief 76 R6: always None."""
    return None
