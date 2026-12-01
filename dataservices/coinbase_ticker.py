"""The data service in front of `providers/coinbase/ticker_ws.py` (hard rule 3).

`services/crypto_stream.py` reaches the Coinbase socket only through here. Each function forwards to
the adapter's current attribute, so a test patches the adapter or this module.
"""
from __future__ import annotations

from typing import Any

from providers.coinbase import ticker_ws as _ws

PROVIDER = _ws.PROVIDER
STOPPED = _ws.STOPPED


def client_installed() -> bool:
    return _ws.client_installed()


def run_session(*args: Any, **kwargs: Any) -> str:
    return _ws.run_session(*args, **kwargs)


def parse(*args: Any, **kwargs: Any) -> Any:
    return _ws.parse(*args, **kwargs)
