"""Coinbase Exchange public WebSocket: the `ticker` and `heartbeat` channels (owner decision 2026-11-20).

The socket half of the live crypto price (`services/crypto_stream.py`). Provider I/O lives here (hard
rule 3). This module connects, subscribes, pumps frames and parses them. It knows nothing about
freshness or decisions.

Vendor facts (Coinbase Exchange docs, read 2026-11-20):
  * `/exchange/websocket-feed/overview`: production is `wss://ws-feed.exchange.coinbase.com`. The
    Coinbase Market Data feed "is available without authentication". A `subscribe` message is
    mandatory: "you are disconnected if no `subscribe` has been received within 5 seconds".
  * `/exchange/websocket-feed/channels`: "The `ticker` channel provides real-time price updates every
    time a match happens. It batches updates in case of cascading matches". Its fields include
    `product_id`, `price`, `best_bid`, `best_ask`, `time`, `sequence` and `trade_id`. The `heartbeat`
    channel sends a message "for specific products every second".
  * The docs state no connection limit and no error message format. An unknown message type is
    ignored, as the docs advise.

`websocket-client` is the opt-in `requirements-stream.txt` dependency, imported lazily.
"""
from __future__ import annotations

import json
import logging
import math
import threading
import time
from collections.abc import Callable
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any

PROVIDER = "coinbase-ws"
WS_URL = "wss://ws-feed.exchange.coinbase.com"
STOPPED = "stopped"
CLOSED_BY_SERVER = "closed by server"
IDLE = "no message within the idle timeout"
_NS = 1_000_000_000
_log = logging.getLogger(__name__)


def subscribe_message(products: list[str] | tuple[str, ...]) -> str:
    """The documented subscribe frame for the `ticker` and `heartbeat` channels."""
    return json.dumps({"type": "subscribe", "product_ids": list(products),
                       "channels": ["ticker", "heartbeat"]})


def _dec(raw: object) -> Decimal | None:
    if not isinstance(raw, str):
        return None
    try:
        value = Decimal(raw)
    except InvalidOperation:
        return None
    return value if value.is_finite() and value > 0 else None


def _epoch(raw: object) -> float | None:
    """An ISO-8601 vendor time as Unix seconds, or None (MAR-255).

    The vendor sends `2026-11-20T06:00:00.123456Z`. An explicit offset (`+00:00`, `+05:30`) is
    accepted and converted. A time with NO offset is refused: the host's local zone would decide
    the instant, and a guessed clock is not an observation time.
    """
    if not isinstance(raw, str) or not raw:
        return None
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    value = parsed.timestamp()
    return value if math.isfinite(value) else None


def _sequence(raw: object) -> int | None:
    """The vendor's per-product sequence number, or None when it is absent or not an integer."""
    return raw if isinstance(raw, int) and not isinstance(raw, bool) and raw >= 0 else None


def parse(raw: str | bytes) -> dict[str, Any]:
    """One frame → `{kind, ...}`. `kind` is `ticker`, `heartbeat`, `subscriptions`, `error` or
    `other`. A ticker without a product, a usable price or a vendor time is `malformed`."""
    try:
        msg = json.loads(raw)
    except (ValueError, TypeError):
        return {"kind": "malformed"}
    if not isinstance(msg, dict):
        return {"kind": "malformed"}
    kind = msg.get("type")
    if kind == "ticker":
        product, price, ts = msg.get("product_id"), _dec(msg.get("price")), _epoch(msg.get("time"))
        if not isinstance(product, str) or price is None or ts is None:
            return {"kind": "malformed"}
        return {"kind": "ticker", "product": product, "price": price, "bid": _dec(msg.get("best_bid")),
                "ask": _dec(msg.get("best_ask")), "ts": ts, "sequence": _sequence(msg.get("sequence"))}
    if kind == "heartbeat":
        return {"kind": "heartbeat", "product": msg.get("product_id"), "ts": _epoch(msg.get("time"))}
    if kind == "subscriptions":
        return {"kind": "subscriptions"}
    if kind == "error":
        return {"kind": "error"}            # the vendor's message text is never kept
    return {"kind": "other"}


def client_installed() -> bool:
    try:
        import websocket  # noqa: F401, PLC0415 — opt-in dep (requirements-stream.txt)
    except Exception:  # noqa: BLE001
        return False
    return True


def _default_connect(url: str) -> Any:
    import websocket  # noqa: PLC0415 — opt-in dependency, imported only when a session starts
    return websocket.create_connection(url, timeout=30)


def _default_timeout_exc() -> type[BaseException]:
    import websocket  # noqa: PLC0415
    return websocket.WebSocketTimeoutException


def run_session(products: list[str] | tuple[str, ...], *, on_frame: Callable[[dict[str, Any], float], None],
                stop: threading.Event, connect: Callable[[str], Any] | None = None,
                timeout_exc: type[BaseException] | None = None,
                clock: Callable[[], float] = time.time, idle_timeout_s: float = 30.0,
                recv_timeout_s: float = 1.0, on_raw: Callable[[int], None] | None = None) -> str:
    """Run ONE connection until it ends and return why. `on_frame(parsed, received_at_s)` gets each
    parsed frame. A failure to connect raises (the caller backs off). A failure after connecting
    ends the session with `socket error (<type>)`. `on_raw(n)` gets the byte length of each received
    frame, a `str` measured as UTF-8, before it is parsed (MAR-304)."""
    connect = connect or _default_connect
    timeout_exc = timeout_exc or _default_timeout_exc()
    ws = connect(WS_URL)
    try:
        ws.send(subscribe_message(products))   # within the documented 5 s
        ws.settimeout(recv_timeout_s)
        last = clock()
        while not stop.is_set():
            try:
                raw = ws.recv()
            except timeout_exc:
                if clock() - last >= idle_timeout_s:
                    return IDLE
                continue
            except Exception as exc:  # noqa: BLE001 — any socket failure ends this session only
                _log.warning("coinbase ws: socket error (%s)", type(exc).__name__)
                return f"socket error ({type(exc).__name__})"
            if raw is None or raw in ("", b""):
                return CLOSED_BY_SERVER
            last = clock()
            if on_raw is not None:
                on_raw(len(raw) if isinstance(raw, bytes) else len(raw.encode("utf-8")))
            on_frame(parse(raw), last)
        return STOPPED
    finally:
        try:
            ws.close()
        except Exception:  # noqa: BLE001
            pass
