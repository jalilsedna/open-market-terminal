"""Alpaca read-only client — tradable asset universe (OpenAlice execution venue).

Used for instrument **discovery** (search/list tradable symbols Alice can reach).
This terminal never places orders; only read-only Trading API calls (asset list,
clock) — no market data, no fundamentals. Keys are the same paper/live
credentials OpenAlice uses.

⚠️ **Alpaca is NOT on the equity price/fundamentals path.** Equity EOD and
Research·Valuation read other providers. A broken Alpaca key costs you the *full* US symbol autocomplete and
nothing else — see `dataservices/symbol_catalog.probe()` if a page looks empty and Alpaca is the suspect.

See docs/openalice.md for the research↔execution split.
"""

from __future__ import annotations

from typing import Any

from config import get_settings

#: Trading API paths. They carry their own version prefix — see `_base()`.
_ASSETS_PATH = "/v2/assets"
_CLOCK_PATH = "/v2/clock"

#: HTTP status → what the operator should actually DO about it. A bare
#: "Alpaca HTTP 401" told nobody whether the key was wrong, the endpoint was
#: wrong, or the plan was.
_STATUS_HINT = {
    401: ("credentials rejected — check the key/secret pair, and that a paper key "
          "(PK…) is paired with the paper endpoint (live keys 401 against paper-api)"),
    403: "credentials accepted but not entitled to the asset catalog",
    404: f"no {_ASSETS_PATH} at this endpoint — check ALPACA_API_BASE",
    429: "rate-limited by Alpaca — retry shortly",
}

# Liquid ETFs we always classify as etf (Alpaca metadata alone is unreliable).
_KNOWN_ETFS = frozenset({
    "SPY", "QQQ", "IWM", "DIA", "GLD", "SLV", "TLT", "HYG", "XLF", "XLE", "XLV",
    "XLK", "XLI", "XLP", "XLY", "XLU", "XLB", "VOO", "VTI", "VEA", "VWO", "AGG",
    "BND", "LQD", "EEM", "EFA", "ARKK", "SMH", "SOXX", "IBIT", "FBTC",
})


class AlpacaDisabled(RuntimeError):
    """No Alpaca credentials configured."""


class AlpacaError(RuntimeError):
    """Alpaca request failed — message is sanitized."""


def _enabled() -> bool:
    s = get_settings()
    return bool(s.alpaca_api_key and s.alpaca_api_secret)


def _headers() -> dict[str, str]:
    s = get_settings()
    if not _enabled():
        raise AlpacaDisabled("set ALPACA_API_KEY and ALPACA_API_SECRET in .env")
    return {
        "APCA-API-KEY-ID": s.alpaca_api_key or "",
        "APCA-API-SECRET-KEY": s.alpaca_api_secret or "",
    }


def _base() -> str:
    """The Alpaca host WITHOUT a version suffix — our paths carry their own.

    ⚠️ Alpaca's own dashboard prints the endpoint *with* the version
    (`https://paper-api.alpaca.markets/v2`), so that is what an operator pastes
    into `ALPACA_API_BASE`. Concatenated with `_ASSETS_PATH` that yields
    `/v2/v2/assets` → a 404 that reads as "Alpaca changed their API". Strip the
    suffix here rather than trusting the input to be in our internal form.
    """
    raw = (get_settings().alpaca_api_base or "").strip().rstrip("/")
    if raw.endswith("/v2"):
        raw = raw[: -len("/v2")]
    return raw


def _get(path: str, params: dict | None = None) -> Any:
    import httpx

    url = f"{_base()}{path}"
    try:
        r = httpx.get(url, headers=_headers(), params=params or {}, timeout=45.0)
        r.raise_for_status()
        return r.json()
    except httpx.HTTPStatusError as exc:
        code = exc.response.status_code
        hint = _STATUS_HINT.get(code)
        raise AlpacaError(f"Alpaca HTTP {code}" + (f" — {hint}" if hint else "")) from exc
    except Exception as exc:  # noqa: BLE001 — normalize any transport/parse error to AlpacaError
        # The class only: `AlpacaError` is shown to users by type (services/symbol_search.py), so
        # its message is built here and never carries a transport error's text (a URL, a path).
        raise AlpacaError(f"Alpaca {type(exc).__name__}") from exc


def _terminal_asset(a: dict) -> str:
    sym = str(a.get("symbol") or "")
    name = str(a.get("name") or sym)
    klass = str(a.get("class") or "us_equity")
    if klass == "crypto":
        return "crypto"
    if sym in _KNOWN_ETFS or " ETF" in f" {name.upper()}" or name.upper().endswith(" ETF"):
        return "etf"
    if a.get("exchange") == "ARCA":
        return "etf"
    return "equity"


def fetch_us_equity_catalog(*, status: str = "active") -> list[dict]:
    """Fetch the full US equity catalog (uncached here: `dataservices/symbol_catalog.py` caches it and
    filters per query in memory).

    ⚠️ **RAISES on an empty or unexpected payload; never returns `[]`.**
    `cache.store.get_or_set` memoizes whatever the producer RETURNS, for the full
    `reference` TTL (24h). Returning `[]` here pinned an empty catalog for a day —
    so fixing the key in Settings appeared to change nothing, and the next session
    would have gone looking for a second bug that did not exist. A raised exception
    propagates before the store write, so nothing is memoized and the very next
    request retries with the corrected credentials.
    """
    params: dict[str, str] = {"status": status, "asset_class": "us_equity"}
    raw = _get(_ASSETS_PATH, params)
    if not isinstance(raw, list):
        raise AlpacaError(f"unexpected {_ASSETS_PATH} payload — expected a JSON list")
    out: list[dict] = []
    for a in raw:
        sym = str(a.get("symbol") or "")
        if not sym:
            continue
        name = str(a.get("name") or sym)
        out.append({
            "symbol": sym,
            "name": name,
            "asset_class": str(a.get("class") or "us_equity"),
            "terminal_asset": _terminal_asset(a),
            "tradable": bool(a.get("tradable")),
            "exchange": a.get("exchange"),
        })
    if not out:
        raise AlpacaError(f"{_ASSETS_PATH} returned an empty catalog")
    return out


def enabled() -> bool:
    """Whether both halves of the Alpaca key pair are set (presence only — `clock()` proves them)."""
    return _enabled()


def api_base() -> str:
    """The resolved Alpaca host this client calls (`_base()`), for the operator's probe."""
    return _base()


def clock() -> dict:
    """`GET /v2/clock` — a few bytes on the same host and auth as the catalog; raises `AlpacaError` /
    `AlpacaDisabled` like every read here."""
    return _get(_CLOCK_PATH)
