"""TickStream transport — the I/O half of the adapter (owner GO 2026-10-17, NQ observation slice).

Provider I/O for TickStream lives HERE, beside the pure parsers (`frames.py`): the key read, the
WebSocket session and the REST reads (`GET /v1/symbols`; `GET /v1/ticks`, brief 69 T3 — nothing in
the app calls it yet). It knows nothing about books,
recordings or freshness — the caller's `on_message` / `on_tick` callbacks do (the feed owner in
`dataservices/tickstream_feed.py`), and either can end a session by returning a reason.

Vendor facts this module relies on — TickStream's official docs, re-read 2026-10-17
(`/docs/streaming`, `/docs/symbols`, `/docs/sdks`); documented, NOT observed:
  * `wss://stream.tick-stream.xyz/v1/stream?key=…` — the key goes ONLY in the `key` query
    parameter, so the URL is a secret: it is built inside `run_session`, never returned, never
    logged, and every error text that leaves here is a fixed string or an exception TYPE name.
  * Subscribe frame `{"op": "subscribe", "channel": …, "symbols": [...]}`; channels `ticks` and
    `book` (one symbol per channel counts toward the plan). No acknowledgement frame is
    documented — the `welcome` frame lists what was subscribed, with undocumented fields — so a
    sent subscription is "requested" until data for it arrives (the collector's job).
  * The server sends `{"type":"ping"}` (and a WebSocket ping) every 15 s and closes after 45 s of
    client silence; `{"op":"pong"}` is "a fine reply". `websocket-client` answers WebSocket pings
    itself; this loop also answers each JSON ping, so a quiet market never closes the session.
  * No replay: a reconnect resubscribes, and what was missed is missed (the collector marks it).
  * `GET https://api.tick-stream.xyz/v1/symbols` with `Authorization: Bearer <key>`; futures rows
    under `futures` carry `contract` / `contractSince` (`frames.parse_symbol_ref`).
  * `GET /v1/ticks?symbol=&start=&limit=`: the last 7 days of prints, `limit` <= 100,000, oldest first
    by default, row `ts` in microseconds, `start` in seconds; no cursor — the next page starts at
    `last_ts // 1_000_000` and repeats that second's rows (`frames.parse_ticks_page`,
    `frames.merge_tick_pages`). Whether a REST read counts toward the 3 connections is NOT documented.
  * Realtime + L2 allows 3 connections; a dead socket can hold its slot for up to 45 s.

🔑 Why the pinned `websocket-client` and not the vendor SDK (owner asked for the comparison,
2026-10-17): the official Python SDK `tickstream` 1.1.0 (MIT, PyPI 2026-09-19) depends on this
same library (`websocket-client>=1.6`, extra `stream`), and its documented `stream()` iterator
yields dicts while it "manages reconnection and backoff" itself — a reconnect, and the hole it
leaves in the tape, would happen out of sight, and no raw frame would reach the recorder. This
module stays on the one already pinned (`requirements-stream.txt`, 1.9.2) and in the image, with
every frame passed on exactly as received.
"""

from __future__ import annotations

import json
import logging
import random
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterable, Mapping
from typing import Any

PROVIDER = "tickstream"
WS_BASE = "wss://stream.tick-stream.xyz/v1/stream"
REST_BASE = "https://api.tick-stream.xyz/v1"
#: Sent on every REST read. TickStream's edge refuses urllib's default "Python-urllib/3.x" agent
#: as a suspected bot (a Cloudflare 1010 403 before the API sees the request); the vendor confirmed
#: it and approved sending our own agent (support, 2026-10-17). Same value as the other adapters' clients.
_UA = "market-terminal/1.0"
DOCS_READ = "tick-stream.xyz/docs streaming, level2, symbols, sdks — read 2026-10-17"

#: Why a session ended — stable strings the status surface shows.
STOPPED = "stopped"
CLOSED_BY_SERVER = "closed by server"
IDLE = "no frame from the server within the idle timeout"
NOT_CONFIGURED = "TICKSTREAM_API_KEY is not set"

PONG = json.dumps({"op": "pong"}, separators=(",", ":"))

_NS = 1_000_000_000
_log = logging.getLogger(__name__)


class TransportError(RuntimeError):
    """A connect or REST failure, carrying only a fixed, secret-free reason."""

    def __init__(self, reason: str, *, status: int | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.status = status


class Backoff:
    """Bounded exponential reconnect delay with jitter in [0.5, 1.0) of base · 2^n, capped."""

    def __init__(self, base_s: float = 2.0, cap_s: float = 60.0, *,
                 rng: Callable[[], float] = random.random) -> None:
        if base_s <= 0 or cap_s < base_s:
            raise ValueError("0 < base_s <= cap_s")
        self.base_s, self.cap_s, self.rng = base_s, cap_s, rng
        self.attempt = 0

    def next_delay(self) -> float:
        delay = min(self.cap_s, self.base_s * (2 ** self.attempt))
        self.attempt += 1
        return delay * (0.5 + 0.5 * self.rng())

    def reset(self) -> None:
        self.attempt = 0


def api_key() -> str | None:
    """The TickStream key from `.env`, or None. Read here only (hard rule 3's key half)."""
    from config import get_settings  # noqa: PLC0415 — settings load lazily, as elsewhere
    key = get_settings().tickstream_api_key
    return key.strip() if isinstance(key, str) and key.strip() else None


def configured() -> bool:
    return api_key() is not None


def client_installed() -> bool:
    """Whether the opt-in `websocket-client` imports here — so `services/` never imports it."""
    try:
        import websocket  # noqa: F401, PLC0415 — opt-in dep (requirements-stream.txt)
    except Exception:  # noqa: BLE001 — not installed (or broken) → the caller degrades
        return False
    return True


def client_version() -> str | None:
    try:
        import websocket  # noqa: PLC0415
        return getattr(websocket, "__version__", None)
    except Exception:  # noqa: BLE001
        return None


def _stream_url(key: str) -> str:
    return f"{WS_BASE}?{urllib.parse.urlencode({'key': key})}"


def subscribe_frames(symbols: Iterable[str], channels: Iterable[str] | Mapping[str, Iterable[str]]) -> list[str]:
    """The documented subscribe frames: one for `ticks`, and one for each `book` symbol. With a
    mapping, each channel names its own symbols and a channel with none sends no frame. One book frame
    for each symbol keeps a refusal of one symbol from the others (MAR-292: separate book frames add
    up, measured on the box 2026-11-26)."""
    if isinstance(channels, Mapping):
        plan = [(ch, list(syms)) for ch, syms in channels.items()]
    else:
        syms = list(symbols)
        plan = [(ch, syms) for ch in channels]
    return [json.dumps({"op": "subscribe", "channel": ch, "symbols": group},
                       separators=(",", ":"))
            for ch, syms in plan if syms
            for group in ([[s] for s in syms] if ch == "book" else [syms])]


def is_ping(raw: str | bytes) -> bool:
    """A server JSON ping (`{"type":"ping"}`) — cheap: only short frames are decoded."""
    if len(raw) > 64:
        return False
    try:
        obj = json.loads(raw)
    except (ValueError, TypeError):
        return False
    return isinstance(obj, dict) and obj.get("type") == "ping"


def _default_connect(url: str) -> Any:
    import websocket  # noqa: PLC0415 — opt-in dependency, imported only when a session starts
    return websocket.create_connection(url, timeout=30)


def _default_timeout_exc() -> type[BaseException]:
    import websocket  # noqa: PLC0415
    return websocket.WebSocketTimeoutException


def run_session(symbols: Iterable[str], channels: Iterable[str] | Mapping[str, Iterable[str]], *,
                on_message: Callable[[str | bytes, int], str | None],
                on_tick: Callable[[int], str | None], stop: threading.Event,
                connect: Callable[[str], Any] | None = None,
                timeout_exc: type[BaseException] | None = None,
                key_reader: Callable[[], str | None] = api_key,
                clock_ns: Callable[[], int] = time.time_ns,
                idle_timeout_s: float = 45.0, recv_timeout_s: float = 1.0) -> str:
    """Run ONE connection until it ends; return why it ended.

    Connects, sends the subscribe frames, then pumps: `on_tick(now_ns)` before every read,
    `on_message(raw, recv_ns)` for every data frame exactly as received (a JSON ping is answered
    with a pong AND passed on, so the record holds it). Either callback ends the session by
    returning a reason. A missing key or a failed connect raises `TransportError` with a fixed
    reason — never the URL; a failure after connecting ends the session with
    `socket error (<type>)`.
    """
    key = key_reader()
    if not key:
        raise TransportError(NOT_CONFIGURED)
    connect = connect or _default_connect
    timeout_exc = timeout_exc or _default_timeout_exc()
    try:
        ws = connect(_stream_url(key))
    except Exception as exc:  # noqa: BLE001 — the URL carries the key: report the type only
        _log.warning("tickstream ws: connect failed (%s)", type(exc).__name__)
        raise TransportError(f"connect failed ({type(exc).__name__})") from None
    try:
        ws.settimeout(recv_timeout_s)       # wake periodically to check stop / idle
        for frame in subscribe_frames(symbols, channels):
            ws.send(frame)
        last = clock_ns()
        while not stop.is_set():
            reason = on_tick(clock_ns())
            if reason:
                return reason
            try:
                raw = ws.recv()
            except timeout_exc:
                if clock_ns() - last >= idle_timeout_s * _NS:
                    return IDLE
                continue
            except Exception as exc:  # noqa: BLE001 — any socket failure ends this session only
                _log.warning("tickstream ws: socket error (%s)", type(exc).__name__)
                return f"socket error ({type(exc).__name__})"
            recv_ns = clock_ns()
            if raw is None or raw in ("", b""):
                return CLOSED_BY_SERVER     # websocket-client returns "" for a CLOSE frame
            last = recv_ns
            if is_ping(raw):
                try:
                    ws.send(PONG)
                except Exception as exc:  # noqa: BLE001
                    _log.warning("tickstream ws: pong failed (%s)", type(exc).__name__)
                    return f"socket error ({type(exc).__name__})"
            reason = on_message(raw, recv_ns)
            if reason:
                return reason
        return STOPPED
    finally:
        try:
            ws.close()
        except Exception:  # noqa: BLE001
            pass


def fetch_symbols(*, opener: Any = urllib.request.urlopen,
                  key_reader: Callable[[], str | None] = api_key,
                  timeout_s: float = 10.0) -> str:
    """`GET /v1/symbols` → the body text exactly as received (the caller records it). Raises
    `TransportError` with a fixed reason and the HTTP status; the key travels only in the
    Authorization header and never appears in a reason."""
    key = key_reader()
    if not key:
        raise TransportError(NOT_CONFIGURED)
    req = urllib.request.Request(f"{REST_BASE}/symbols",
                                 headers={"Authorization": f"Bearer {key}",
                                          "Accept": "application/json", "User-Agent": _UA})
    try:
        with opener(req, timeout=timeout_s) as resp:
            return resp.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        raise TransportError(f"symbols read refused (HTTP {exc.code})",
                             status=exc.code) from None
    except Exception as exc:  # noqa: BLE001 — network failure: the type only
        raise TransportError(f"symbols read failed ({type(exc).__name__})") from None


#: `/v1/ticks` documented page ceiling.
TICKS_MAX_LIMIT = 100_000
_ROOT_CHARS = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")


def fetch_ticks(symbol: str, start_s: int, *, limit: int = 10_000,
                opener: Any = urllib.request.urlopen,
                key_reader: Callable[[], str | None] = api_key,
                timeout_s: float = 10.0) -> str:
    """`GET /v1/ticks` for one root from `start_s` (whole Unix seconds) → the body text exactly as
    received (the caller parses it with `frames.parse_ticks_page`, which rejects a 200 body that is
    not a page — detecting it is the caller's). One page; paging is the caller's.
    Raises ValueError for an argument outside the documented contract, and `TransportError` with a
    fixed reason and the HTTP status; the key travels only in the Authorization header."""
    # Documented roots only (ES, NQ, MNQ, M2K, 6E …); any other shape is refused before a request,
    # deliberately — a new vendor symbol style is a reviewed change here, not a silent pass-through.
    if not (isinstance(symbol, str) and 1 <= len(symbol) <= 6 and set(symbol) <= _ROOT_CHARS):
        raise ValueError("a root is upper-case letters and digits, at most 6")
    if isinstance(start_s, bool) or not isinstance(start_s, int) or start_s < 0:
        raise ValueError("start_s is whole Unix seconds")
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= TICKS_MAX_LIMIT:
        raise ValueError(f"limit is 1..{TICKS_MAX_LIMIT}")
    key = key_reader()
    if not key:
        raise TransportError(NOT_CONFIGURED)
    query = urllib.parse.urlencode({"symbol": symbol, "start": start_s, "limit": limit})
    req = urllib.request.Request(f"{REST_BASE}/ticks?{query}",
                                 headers={"Authorization": f"Bearer {key}",
                                          "Accept": "application/json", "User-Agent": _UA})
    try:
        with opener(req, timeout=timeout_s) as resp:
            return resp.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        raise TransportError(f"ticks read refused (HTTP {exc.code})", status=exc.code) from None
    except Exception as exc:  # noqa: BLE001 — network failure: the type only
        raise TransportError(f"ticks read failed ({type(exc).__name__})") from None
