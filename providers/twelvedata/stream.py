"""Twelve Data quote WebSocket — the connection half (hard rule 3; handoff §7 item 28).

`providers/twelvedata/client.py` is the REST client; this module owns everything the quote STREAM does
that touches the provider: the `TWELVEDATA_API_KEY` read, the opt-in `twelvedata` SDK import, building
the `TDClient` and its websocket, connect, heartbeat and disconnect. The worker in
`services/stream.py` keeps its state (published reason, reconnect, backoff, the tick store, the
event handling) and never sees the key or an SDK type — the same split brief 29 made for the futures
socket.

One contract the worker's published state depends on: **exceptions are NOT wrapped.** A failure to
build, connect, heartbeat or disconnect raises exactly what the SDK raised, so the worker's
`"disconnected (<ExcName>); retrying"` reason keeps the class name it showed before this module
existed.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from config import get_settings

#: Why a session cannot start. Shown verbatim on `/stream/status` — do not reword.
NO_KEY = "no TWELVEDATA_API_KEY"
NO_SDK = "streaming SDK not installed — pip install -r requirements-stream.txt"


class TwelveDataStreamUnavailable(Exception):
    """The stream cannot run here; `str(exc)` is the operator-facing reason.

    Raised ONLY with `NO_KEY` or `NO_SDK`, never with another exception's text — which is why it is
    in `tests/test_error_exposure.py` `CURATED` and the worker may publish its message.
    """


class Session:
    """One SDK websocket, built but not yet connected (so the worker can disconnect it mid-connect)."""

    def __init__(self, ws: Any) -> None:
        self._ws = ws

    def connect(self) -> None:
        self._ws.connect()

    def heartbeat(self) -> None:
        self._ws.heartbeat()

    def disconnect(self) -> None:
        self._ws.disconnect()


class Connector:
    """A configured stream: the key and the SDK client class, checked once per worker."""

    def __init__(self, key: str, client: Any) -> None:
        self._key = key
        self._client = client

    def open(self, symbols: list[str], on_event: Callable[[dict], None]) -> Session:
        td = self._client(apikey=self._key)
        return Session(td.websocket(symbols=symbols, on_event=on_event))


def connector() -> Connector:
    """The configured connector, or `TwelveDataStreamUnavailable` naming what is missing — the key
    first, then the SDK (the order the status surface has always reported them in)."""
    key = get_settings().twelvedata_api_key
    if not key:
        raise TwelveDataStreamUnavailable(NO_KEY)
    try:
        from twelvedata import TDClient  # noqa: PLC0415 — opt-in dep (requirements-stream.txt)
    except Exception as exc:  # noqa: BLE001 — SDK not installed → degrade, don't crash
        raise TwelveDataStreamUnavailable(NO_SDK) from exc
    return Connector(key, TDClient)
