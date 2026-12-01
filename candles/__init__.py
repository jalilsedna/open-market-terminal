"""Candlestick pattern layer — pure OHLC pattern detection (no I/O).

Mirrors `marketprofile/` / `structure/` / `vol/`: pure compute the decision and entry
layers import from here. Signal context — a read of the tape's shape, never an order.
The published per-pattern "success rates" are weak display priors, not a measured edge.
"""
from candles.patterns import PATTERNS, detect

__all__ = ["PATTERNS", "detect"]
