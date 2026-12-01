"""Databento reads for the services that use them — daily bars (no service calls them since MAR-256), MBP-10
depth on order flow, the VX key check, and the error class that the backtests use to classify a credit
guard refusal (brief 76 R5). Forwards at call time to `providers/databento/client.py`; `CreditGuardError` is the
adapter's own class. The credit guard itself runs inside the adapter on every billable pull, unchanged.
"""

from __future__ import annotations

from typing import Any

from providers.databento import client as _db

CreditGuardError = _db.CreditGuardError


def enabled(*args: Any, **kwargs: Any) -> Any:
    """Whether a Databento key is set (`providers.databento.client.enabled`)."""
    return _db.enabled(*args, **kwargs)


def daily_bars(*args: Any, **kwargs: Any) -> Any:
    """Daily bars (`providers.databento.client.daily_bars`)."""
    return _db.daily_bars(*args, **kwargs)


def depth(*args: Any, **kwargs: Any) -> Any:
    """MBP-10 depth snapshots (`providers.databento.client.depth`)."""
    return _db.depth(*args, **kwargs)
