"""FRED series observations — the data service in front of `providers/fred/client.py` (brief 76 R5).
Forwards at call time. The error classes are the adapter's own. Its one consumer, the TradingAgents
bundle, was removed (MAR-300). The service stays, because the FRED source stays.
"""

from __future__ import annotations

from typing import Any

from providers.fred import client as _fred

FredDisabled = _fred.FredDisabled
FredError = _fred.FredError


def series_observations(*args: Any, **kwargs: Any) -> Any:
    """Observations of one series (`providers.fred.client.series_observations`)."""
    return _fred.series_observations(*args, **kwargs)
