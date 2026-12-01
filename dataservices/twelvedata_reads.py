"""Twelve Data REST reads for the services that are Twelve Data's by design — the validated crypto/FX
daily ingest (`services/bar_history_ingest.py`, pinned to the stored history's venue), the bounded
intraday crypto ingest (`services/crypto_intraday_ingest.py`), spot metals (`services/spot.py`) and
the `/doctor` row (brief 76 R5).

A data service between those services and the adapter (`providers/twelvedata/client.py`): every
function forwards at CALL time, so the adapter's behaviour, errors, payload shapes and test seams are
the adapter's, unchanged; the error classes and constants are the adapter's own objects. Nothing is
cached or retried here — the adapter never was, and the callers own their degrade.
"""

from __future__ import annotations

from typing import Any

from providers.twelvedata import client as _td

TwelveDataDisabled = _td.TwelveDataDisabled
TwelveDataError = _td.TwelveDataError
QUOTE_NAMES = _td.QUOTE_NAMES
CRYPTO_USD_VENUE = _td.CRYPTO_USD_VENUE
MAX_OUTPUT = _td.MAX_OUTPUT


def enabled(*args: Any, **kwargs: Any) -> Any:
    """Whether the Twelve Data key is set (`providers.twelvedata.client.enabled`)."""
    return _td.enabled(*args, **kwargs)


def check(*args: Any, **kwargs: Any) -> Any:
    """The live one-call probe `/doctor` shows (`providers.twelvedata.client.check`)."""
    return _td.check(*args, **kwargs)


def quote(*args: Any, **kwargs: Any) -> Any:
    """One quote (`providers.twelvedata.client.quote`)."""
    return _td.quote(*args, **kwargs)


def series(*args: Any, **kwargs: Any) -> Any:
    """A time series and its meta (`providers.twelvedata.client.series`)."""
    return _td.series(*args, **kwargs)


def identity_reasons(*args: Any, **kwargs: Any) -> Any:
    """Why a served series is not the requested instrument (`providers.twelvedata.client.identity_reasons`)."""
    return _td.identity_reasons(*args, **kwargs)


def venue_reason(*args: Any, **kwargs: Any) -> Any:
    """Why a served venue is not the pinned one (`providers.twelvedata.client.venue_reason`)."""
    return _td.venue_reason(*args, **kwargs)


def earliest_timestamp(*args: Any, **kwargs: Any) -> Any:
    """The earliest bar of a pair and interval (`providers.twelvedata.client.earliest_timestamp`)."""
    return _td.earliest_timestamp(*args, **kwargs)


def crypto_listing(*args: Any, **kwargs: Any) -> Any:
    """A crypto pair's listed venues (`providers.twelvedata.client.crypto_listing`)."""
    return _td.crypto_listing(*args, **kwargs)


def api_usage(*args: Any, **kwargs: Any) -> Any:
    """The account's usage and plan limits (`providers.twelvedata.client.api_usage`)."""
    return _td.api_usage(*args, **kwargs)
