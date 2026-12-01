"""MCP server for the market data views.

Public version. Each tool reads one public data service and returns its dict.
Each tool imports its service only when it runs. A service that is missing from the export
answers `{"ok": False, "error": "missing: ..."}`. The import of this file never fails for it.
No tool places an order or changes an account.

Run:
    python mcp_server.py           (stdio)
    python mcp_server.py --http    (streamable HTTP on `mcp_host:mcp_port`)
"""

from __future__ import annotations

import asyncio
import functools
import importlib
import inspect
import os
import weakref
from collections.abc import Callable
from typing import Any

import anyio
import anyio.to_thread
from mcp.server.mcpserver import MCPServer
from mcp.server.transport_security import TransportSecuritySettings

from app import errors
from config import APP_VERSION

mcp = MCPServer("market-terminal", version=APP_VERSION)


def mounted_app(server: MCPServer | None = None):
    """Return the ASGI app that `app/main.py` mounts at `/mcp`.

    Each call also makes a new `session_manager` on the server. The app is stateless and serves
    its own root. The SDK host check is off, because the auth middleware protects the mount.
    """
    return (server or mcp).streamable_http_app(
        stateless_http=True,
        streamable_http_path="/",
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )


# --- Access, timeout and thread for each tool ------------------------------------------------

#: The API-key scope that each access level needs. `app/permissions.py` gives the level.
_LEVEL_SCOPE = {"read": "read", "write": "write", "admin": "write"}

#: The time limit for one tool call, in seconds. The thread continues, but the caller gets a reply.
_TOOL_TIMEOUT_S = float(os.getenv("MCP_TOOL_TIMEOUT_S", "600"))

#: The maximum number of admin-level tool calls that run at the same time.
_HEAVY_CONCURRENCY = int(os.getenv("MCP_HEAVY_CONCURRENCY", "2"))

#: One limiter for each event loop. An anyio limiter is bound to the loop that uses it first.
_heavy_limiters: weakref.WeakKeyDictionary = weakref.WeakKeyDictionary()


def _access_refusal(tool: str) -> dict | None:
    """Return None when the caller may run `tool`. Otherwise return the refusal dict.

    Over stdio there is no principal. That is the operator on the local machine, so it is allowed.
    """
    from app.auth import current_principal
    from app.permissions import principal_holds, tool_capability, tool_level

    principal = current_principal()
    if principal is None:
        return None
    if not principal_holds(principal, tool_capability(tool)):
        return {"ok": False, "reason": f"'{tool}' requires an admin account."}
    needed = _LEVEL_SCOPE[tool_level(tool)]
    if principal.scopes is not None and needed not in principal.scopes:
        return {"ok": False, "reason": f"'{tool}' requires the '{needed}' scope. This API key "
                                       f"has {sorted(principal.scopes)}."}
    return None


def _heavy_limiter() -> anyio.CapacityLimiter:
    loop = asyncio.get_running_loop()
    limiter = _heavy_limiters.get(loop)
    if limiter is None:
        limiter = anyio.CapacityLimiter(_HEAVY_CONCURRENCY)
        _heavy_limiters[loop] = limiter
    return limiter


def _guard(fn: Callable[..., Any]) -> Callable[..., Any]:
    """Wrap a tool. Check the access, then run it on a worker thread with a time limit.

    `functools.wraps` keeps the signature, because the SDK makes the tool schema from it.
    A sync tool on the event loop would stop every other request, so it runs on a thread.
    """
    from app.permissions import tool_level

    @functools.wraps(fn)
    async def guarded(*args: Any, **kwargs: Any) -> Any:
        refusal = _access_refusal(fn.__name__)
        if refusal is not None:
            return refusal
        if inspect.iscoroutinefunction(fn):
            return await fn(*args, **kwargs)
        limiter = _heavy_limiter() if tool_level(fn.__name__) == "admin" else None
        try:
            with anyio.fail_after(_TOOL_TIMEOUT_S):
                return await anyio.to_thread.run_sync(
                    functools.partial(fn, *args, **kwargs), abandon_on_cancel=True,
                    limiter=limiter)
        except TimeoutError:
            return {"ok": False, "reason": f"'{fn.__name__}' exceeded {_TOOL_TIMEOUT_S:.0f}s. "
                                           "Make the request smaller."}

    return guarded


def tool() -> Callable[[Callable[..., Any]], Any]:
    """Register a guarded tool. Use this decorator for every tool in this file."""
    decorate = mcp.tool()
    return lambda fn: decorate(_guard(fn))


# --- Service calls ---------------------------------------------------------------------------


def _safe(module: str, func: str, *args: Any, **kwargs: Any) -> Any:
    """Call `services.<module>.<func>`. Return a degraded dict instead of an exception.

    A missing service answers "missing". A missing key answers "missing" through `app.errors`.
    """
    try:
        service = importlib.import_module(f"services.{module}")
    except ImportError as exc:
        return {"ok": False, "error": errors.missing(exc)}
    try:
        return getattr(service, func)(*args, **kwargs)
    except Exception as exc:  # noqa: BLE001 - an MCP client always gets a structured answer
        return {"ok": False, "error": errors.degraded(exc, label=f"{module}.{func}")}


def _owner() -> str:
    """Return the tenant of the caller. Over stdio, return the operator tenant."""
    from app import db
    from app.auth import current_owner

    return current_owner() or db.primary_owner()


# --- Tools -----------------------------------------------------------------------------------


@tool()
def macro_dashboard() -> dict:
    """Macro snapshot: the US Treasury curve, the dollar and FX, macro tiles, index ETFs and the
    economic calendar. Daily context."""
    return _safe("macro", "build_dashboard")


@tool()
def spot_metals() -> dict:
    """Spot gold and silver from the OANDA price stream, with freshness and the daily change."""
    return _safe("spot", "metals")


@tool()
def instruments_list() -> dict:
    """List the tracked instruments of the caller, with the data that each one supports."""
    rows = _safe("instruments", "list_all", owner=_owner())
    if isinstance(rows, dict):
        return rows
    items = [i.to_dict() for i in rows]
    return {"instruments": items, "count": len(items)}


@tool()
def instruments_add(asset: str, symbol: str, label: str | None = None) -> dict:
    """Add an instrument to the registry of the caller. asset: futures|crypto|forex|equity|etf."""
    item = _safe("instruments", "add", asset, symbol, label, owner=_owner())
    return item if isinstance(item, dict) else item.to_dict()


@tool()
def instruments_remove(item_id: str) -> dict:
    """Remove a tracked instrument by id (for example 'equity:AAPL') from the registry."""
    removed = _safe("instruments", "remove", item_id, owner=_owner())
    if isinstance(removed, dict):
        return removed
    return {"ok": True, "removed": item_id}


@tool()
def instruments_search(query: str = "", asset: str = "equity", limit: int = 25) -> dict:
    """Find symbols for the registry by name or ticker."""
    results = _safe("symbol_search", "search", asset, query, limit=limit)
    if isinstance(results, dict):
        return results
    return {"ok": True, "asset": asset, "results": results}


@tool()
def cot_positioning(instrument: str | None = None) -> dict:
    """Weekly CFTC Commitments of Traders positioning. No argument: every tracked future with a
    COT code. Large speculators against commercials, the weekly change and the 1y and 3y range."""
    if instrument:
        return _safe("cot", "positioning", instrument=instrument, owner=_owner())
    return _safe("cot", "dashboard", owner=_owner())


@tool()
def cot_search(query: str) -> Any:
    """Find CFTC contract codes by name (for example 'gold' or 'euro fx')."""
    return _safe("cot", "search", query)


@tool()
def market_news(instrument: str | None = None, limit: int = 40) -> dict:
    """Merged market news, newest first, tagged to the tracked instruments and macro themes."""
    return _safe("news", "feed", instrument=instrument, limit=limit, owner=_owner())


@tool()
def session_clock() -> dict:
    """Session timing in Chicago time: the day of the week type, the open sessions (Tokyo, London,
    New York), the London and New York overlap and the next session change. No direction."""
    return _safe("session_clock", "session_state")


@tool()
def fundamentals(ticker: str) -> dict:
    """Fundamentals for one stock: profile, valuation, quality, growth and analyst targets.
    A field that the source does not serve is None, never zero."""
    return _safe("fundamentals", "dashboard", ticker)


@tool()
def data_catalog() -> dict:
    """The stored history: the bar count and the date span for each symbol and interval."""
    series = _safe("barstore", "coverage")
    return series if isinstance(series, dict) else {"series": series}


def main() -> None:
    """Run the server over stdio, or over streamable HTTP with `--http`."""
    import logging
    import sys

    logging.getLogger("asyncio").setLevel(logging.CRITICAL)
    if "--http" in sys.argv:
        from config import get_settings

        settings = get_settings()
        mcp.run(transport="streamable-http", host=settings.mcp_host, port=settings.mcp_port)
    else:
        mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
