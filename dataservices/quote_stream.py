"""The Twelve Data quote stream for `services/stream.py` — the data service in front of the socket
adapter (`providers/twelvedata/stream.py`, brief 76 R5). The worker's state machine stays in the
service; the session, its connector and its unavailability error are the adapter's own objects, and
`connector` forwards at call time.
"""

from __future__ import annotations

from typing import Any

from providers.twelvedata import stream as _stream

Session = _stream.Session
TwelveDataStreamUnavailable = _stream.TwelveDataStreamUnavailable


def connector(*args: Any, **kwargs: Any) -> Any:
    """Open a stream session factory (`providers.twelvedata.stream.connector`)."""
    return _stream.connector(*args, **kwargs)
