"""The OANDA pricing stream for `services/oanda_stream.py` — the data service in front of the adapter
(`providers/oanda/stream.py`, MAR-179). The worker's state machine stays in the service. The session,
its connector, the symbol map and the unavailability errors are the adapter's own objects, and
`connector` forwards at call time. There is no fallback to the Twelve Data stream here or anywhere:
each stream names its own provider.
"""

from __future__ import annotations

from typing import Any

from providers.oanda import stream as _stream

#: The provider label every quote from this stream carries.
PROVIDER = "oanda-stream"
#: The spot pairs the worker streams. Owner decision 2026-11-14 (MAR-179): the first five. Owner
#: decision 2026-11-16 (MAR-219): USDCAD, USDCHF, NZDUSD and XAGUSD, so each forex and metals row
#: has a quote. A tracked pair that is not here reads `not_streamed`.
DEFAULT_SYMBOLS = ("GBPUSD", "EURUSD", "USDJPY", "AUDUSD", "XAUUSD",
                   "USDCAD", "USDCHF", "NZDUSD", "XAGUSD")

Session = _stream.Session
OandaStreamUnavailable = _stream.OandaStreamUnavailable
OandaStreamHTTPError = _stream.OandaStreamHTTPError
instrument_for = _stream.instrument_for
symbol_for = _stream.symbol_for


def connector(*args: Any, **kwargs: Any) -> Any:
    """Open a stream session factory (`providers.oanda.stream.connector`)."""
    return _stream.connector(*args, **kwargs)
