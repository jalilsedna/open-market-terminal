"""TickStream reads through the OFFICIAL Python SDK (owner decision 2026-11-01).

The owner asked for the vendor's own SDK, not a second HTTP client of ours. This module is the one
place in the repository that imports it (`tests/test_tickstream_nq_layering.py`, `VENDOR_LIBS`), and
it calls exactly FOUR public methods: `history.ticks(symbol, start=, end=, limit=)`
(`GET /v1/history/ticks`), `quote(symbol)` (`GET /v1/quote`), `symbols()` (`GET /v1/symbols`) and
`gex(underlying, weight="oi", dte="all", date=)` (`GET /v1/gex`, MAR-228: live for the context read,
`date` only for the operator's history import). It never calls `stream`,
`exec`, `options` or any other namespace, and never passes a base URL: the SDK's documented default is
the only endpoint.

Vendor facts this module relies on — the SDK 1.1.0 wheel (PyPI, sha256 f134506a…1d26a, MIT) and the
docs `tick-stream.xyz/docs/historical`, `/docs/sdks`, `/docs/limits`, read 2026-11-01:
  * `history.ticks` sends ONE request per call. The SDK does not page. Range arguments are Unix
    SECONDS. Rows come back stamped `ts` in MICROSECONDS, oldest first. `limit` is at most 500,000.
  * The SDK retries a 5xx and a network error `retries` times. This module passes `retries=0`: the
    caller decides every request, serially, and counts each one.
  * A refusal raises `TickstreamError` with `status`, the stable `code` and, on a 403, `requires`
    (the missing package). Its `message` is prose for humans. It is NEVER passed on, because it can
    hold any text the vendor or the network sent.
  * 🔑 The constructor PRINTS the first 12 characters of a key without the `sk_live_` / `sk_test_`
    prefix. This module checks the prefix first and refuses such a key without constructing the
    client, so nothing is printed. No global stdout redirect is used (the app runs threads).

Every error that leaves here is `ArchiveError` with a fixed, secret-free reason. Layering: the
standard library, `config` (through `transport.api_key`) and the vendor SDK, imported lazily.
"""
from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any

from providers.tickstream import transport

SDK_DISTRIBUTION = "tickstream"
#: The pinned SDK release (`requirements-stream.txt`). A different installed version is refused.
SDK_VERSION = "1.1.0"
ENDPOINT = "GET /v1/history/ticks"
QUOTE_ENDPOINT = "GET /v1/quote"
SYMBOLS_ENDPOINT = "GET /v1/symbols"
GEX_ENDPOINT = "GET /v1/gex"
#: The futures underlyings `/docs/gex` lists ("Futures: NQ ES GC SI CL", read 2026-11-20).
GEX_FUTURES = ("NQ", "ES", "GC", "SI", "CL")
#: The single names `/docs/gex` lists ("Stocks: AAPL NVDA TSLA AMZN META MSFT", read 2026-11-24). The docs:
#: "Single names, dte=0/1 and the full history depth" need GEX Full. Box 2026-11-24: a live read and a
#: `date=` read answered 200 for AAPL, and a `date=` read for TSLA 2021-11-17 answered 200.
GEX_STOCKS = ("AAPL", "NVDA", "TSLA", "AMZN", "META", "MSFT")
GEX_ROOTS = GEX_FUTURES + GEX_STOCKS
#: The expiry filters `/docs/gex` documents: "`all` (default), `0` (expires today) or `1` (tomorrow)"
#: (read 2026-11-23). GEX Full serves `0` and `1` (box probe 2026-11-23, MAR-228).
GEX_DTES = ("all", "0", "1")
#: Documented ceiling of `limit` on `/history/*`.
HISTORY_MAX_LIMIT = 500_000
#: The key prefixes the SDK accepts without printing part of the key.
KEY_PREFIXES = ("sk_live_", "sk_test_")
_CODE = re.compile(r"[a-z0-9_]{1,64}")
_ROOT_CHARS = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")


class ArchiveError(RuntimeError):
    """An archive read failed. `reason` is fixed text. `code` is the vendor's stable code, or ours."""

    def __init__(self, reason: str, *, code: str, status: int | None = None,
                 requires: str | None = None) -> None:
        super().__init__(reason)
        self.reason, self.code, self.status, self.requires = reason, code, status, requires


def _safe_code(value: object) -> str | None:
    return value if isinstance(value, str) and _CODE.fullmatch(value) else None


def sdk_version() -> str | None:
    """The installed SDK's `__version__`, or None when it does not import."""
    try:
        import tickstream  # noqa: PLC0415 — opt-in dependency (requirements-stream.txt)
    except Exception:  # noqa: BLE001 — absent or broken: the caller refuses
        return None
    version = getattr(tickstream, "__version__", None)
    return version if isinstance(version, str) else None


def client(*, timeout_s: float, key_reader: Callable[[], str | None] = transport.api_key) -> Any:
    """A `Tickstream` client with `retries=0` and the SDK's default base URL, or `ArchiveError`."""
    try:
        import tickstream  # noqa: PLC0415 — opt-in dependency, imported only when an import runs
    except Exception:  # noqa: BLE001
        raise ArchiveError("the TickStream SDK is not installed", code="sdk_absent") from None
    if getattr(tickstream, "__version__", None) != SDK_VERSION:
        raise ArchiveError(f"the TickStream SDK is not version {SDK_VERSION}", code="sdk_version_mismatch")
    key = key_reader()
    if not key:
        raise ArchiveError(transport.NOT_CONFIGURED, code="not_configured")
    if not key.startswith(KEY_PREFIXES):
        # The SDK would print part of this key. Refuse before it is constructed.
        raise ArchiveError("the TickStream key does not have a documented prefix", code="key_prefix_unknown")
    return tickstream.Tickstream(key, timeout=timeout_s, retries=0)


def history_ticks(sdk_client: Any, symbol: str, start_s: int, end_s: int, *, limit: int) -> object:
    """ONE `history.ticks` call → the decoded JSON body exactly as the SDK returned it.

    Raises ValueError for an argument outside the documented contract (before any request), and
    `ArchiveError` for every failure of the call, with the vendor's code and nothing of its message."""
    _check_root(symbol)
    for name, value in (("start_s", start_s), ("end_s", end_s)):
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise ValueError(f"{name} is whole Unix seconds")
    if end_s <= start_s:
        raise ValueError("end_s is after start_s")
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= HISTORY_MAX_LIMIT:
        raise ValueError(f"limit is 1..{HISTORY_MAX_LIMIT}")
    return _call(lambda: sdk_client.history.ticks(symbol, start=start_s, end=end_s, limit=limit), "archive")


def quote(sdk_client: Any, symbol: str) -> object:
    """ONE `quote` call for one root → the decoded JSON body exactly as the SDK returned it. The caller
    parses it with `frames.parse_quote`. Raises as `history_ticks` does."""
    _check_root(symbol)
    return _call(lambda: sdk_client.quote(symbol), "quote")


def symbols(sdk_client: Any) -> object:
    """ONE `symbols` call → the decoded JSON body exactly as the SDK returned it. The caller parses each
    row with `frames.parse_symbol_ref`. Raises `ArchiveError` as `history_ticks` does."""
    return _call(sdk_client.symbols, "symbols")


def gex(sdk_client: Any, underlying: str, dte: str = "all") -> object:
    """ONE live `gex` call for one futures root or listed stock → the decoded JSON body exactly as the SDK returned it.
    The weighting is open interest, the documented default. `dte` is one of `GEX_DTES`: every expiry
    (the default), today's expiry or tomorrow's. No `at` or `date` is sent, so the read is never
    historical. The caller parses it with `providers/tickstream/gex.parse`. Raises ValueError for a root
    or a `dte` that `/docs/gex` does not list, and `ArchiveError` as `history_ticks` does."""
    if underlying not in GEX_ROOTS:
        raise ValueError(f"a GEX root is one of {', '.join(GEX_ROOTS)}")
    if dte not in GEX_DTES:
        raise ValueError(f"a GEX dte is one of {', '.join(GEX_DTES)}")
    return _call(lambda: sdk_client.gex(underlying, weight="oi", dte=dte), "gex")


def gex_history(sdk_client: Any, underlying: str, day: str) -> object:
    """ONE historical `gex` call: the surface at 15:59 ET of session `day` (`YYYY-MM-DD`), as `/docs/gex`
    documents `date`. Open-interest weighted, every expiry (the docs: "weight=vol returns 400 for historical
    reads"). Raises ValueError for a root or a day outside the contract, and `ArchiveError` as `gex` does."""
    if underlying not in GEX_ROOTS:
        raise ValueError(f"a GEX root is one of {', '.join(GEX_ROOTS)}")
    if not (isinstance(day, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", day)):
        raise ValueError("day is YYYY-MM-DD")
    return _call(lambda: sdk_client.gex(underlying, weight="oi", dte="all", date=day), "gex history")


def _check_root(symbol: object) -> None:
    if not (isinstance(symbol, str) and 1 <= len(symbol) <= 6 and set(symbol) <= _ROOT_CHARS):
        raise ValueError("a root is upper-case letters and digits, at most 6")


def _call(call: Callable[[], object], what: str) -> object:
    """Run one SDK call. Every failure leaves as `ArchiveError`, with the vendor's code and nothing of
    its message."""
    import tickstream  # noqa: PLC0415 — `client()` imported it already
    try:
        return call()
    except tickstream.TickstreamError as exc:
        status = exc.status if isinstance(exc.status, int) and not isinstance(exc.status, bool) else None
        code = _safe_code(exc.code) or "unknown_error"
        requires = _safe_code(exc.requires)
        if status == 0 or code == "network_error":
            raise ArchiveError(f"the {what} read failed (network)", code="network_error") from None
        raise ArchiveError(f"the {what} read was refused ({status} {code})", code=code, status=status,
                           requires=requires) from None
    except ValueError:
        raise ArchiveError(f"the {what} answer was not JSON", code="not_json") from None
    except Exception as exc:  # noqa: BLE001 — anything else: its type only
        raise ArchiveError(f"the {what} read failed ({type(exc).__name__})", code="read_failed") from None
