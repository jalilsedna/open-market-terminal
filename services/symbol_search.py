"""Symbol autocomplete — filter suggestions as the user types.

Equity/ETF → Alpaca catalog when configured, plus a curated fallback list.
Forex, crypto, futures → built-in catalogs (+ instrument templates).
"""

from __future__ import annotations

from config import get_settings
from marketdata.instrument_templates import INSTRUMENT_TEMPLATES
from services import degrade

# Canonical symbols the terminal's fetchers expect.
_FOREX_MAJORS = (
    "EURUSD", "GBPUSD", "USDJPY", "AUDUSD", "USDCAD", "USDCHF", "NZDUSD",
    "EURJPY", "GBPJPY", "EURGBP", "AUDJPY", "EURAUD", "EURCHF", "CADJPY",
    "CHFJPY", "NZDJPY", "GBPAUD", "GBPCAD", "AUDCAD", "AUDNZD",
)
#: ETH, XRP, LTC and BCH were removed (owner decision 2026-11-16, MAR-216).
_CRYPTO_MAJORS = (
    "BTC-USD", "SOL-USD", "ADA-USD", "DOGE-USD",
    "AVAX-USD", "DOT-USD", "LINK-USD", "POL-USD",
    "UNI-USD", "ATOM-USD", "NEAR-USD", "APT-USD", "ARB-USD", "OP-USD",
)
_FUTURES_EXTRA = (
    "ES=F", "NQ=F", "YM=F", "RTY=F", "6E=F", "6B=F", "6J=F", "6A=F",
    "GC=F", "SI=F", "HG=F", "CL=F", "NG=F", "ZB=F", "ZN=F", "ZC=F", "ZS=F",
)
_EQUITY_MAJORS = (
    ("AAPL", "Apple"), ("MSFT", "Microsoft"), ("GOOGL", "Alphabet A"), ("GOOG", "Alphabet C"),
    ("AMZN", "Amazon"), ("NVDA", "NVIDIA"), ("META", "Meta"), ("TSLA", "Tesla"),
    ("BRK.B", "Berkshire Hathaway"), ("JPM", "JPMorgan"), ("V", "Visa"), ("MA", "Mastercard"),
    ("UNH", "UnitedHealth"), ("XOM", "Exxon Mobil"), ("JNJ", "Johnson & Johnson"),
    ("WMT", "Walmart"), ("PG", "Procter & Gamble"), ("HD", "Home Depot"), ("BAC", "Bank of America"),
    ("CVX", "Chevron"), ("KO", "Coca-Cola"), ("PEP", "PepsiCo"), ("COST", "Costco"),
    ("AMD", "AMD"), ("NFLX", "Netflix"), ("CRM", "Salesforce"), ("ORCL", "Oracle"),
    ("IBM", "IBM"), ("INTC", "Intel"), ("QCOM", "Qualcomm"), ("AVGO", "Broadcom"),
)
_ETF_MAJORS = (
    ("SPY", "SPDR S&P 500"), ("QQQ", "Invesco QQQ"), ("IWM", "Russell 2000"), ("DIA", "Dow Jones"),
    ("GLD", "Gold"), ("SLV", "Silver"), ("TLT", "20+ Year Treasury"), ("HYG", "High Yield Corp"),
    ("XLF", "Financials"), ("XLE", "Energy"), ("XLV", "Health Care"), ("XLK", "Technology"),
    ("VOO", "Vanguard S&P 500"), ("VTI", "Total Stock Market"), ("VEA", "Developed Markets"),
    ("VWO", "Emerging Markets"), ("AGG", "US Aggregate Bond"), ("EEM", "Emerging Markets"),
    ("EFA", "EAFE"), ("ARKK", "ARK Innovation"), ("SMH", "Semiconductors"), ("IBIT", "Bitcoin ETF"),
)


#: Shown when Alpaca is simply absent — informational, not a failure. Lives here rather
#: than in the router so the note and the read that produced it can never disagree.
_NOT_CONFIGURED_NOTE = (
    "Alpaca not configured — showing curated symbols; set the Alpaca key/secret in "
    "Settings → Market data for the full US universe"
)


def _match(query: str, symbol: str, name: str = "") -> bool:
    q = query.strip().upper()
    if not q:
        return True
    blob = f"{symbol} {name}".upper()
    return q in blob or blob.startswith(q)


def _hit(symbol: str, name: str, asset: str) -> dict:
    return {"symbol": symbol, "name": name, "asset": asset, "label": f"{symbol} · {name}"}


def _curated_equity_etf(asset: str, query: str, *, limit: int, seen: set[str]) -> list[dict]:
    rows = _ETF_MAJORS if asset == "etf" else _EQUITY_MAJORS
    out: list[dict] = []
    for sym, name in rows:
        key = sym.upper()
        if key in seen:
            continue
        if not _match(query, sym, name):
            continue
        seen.add(key)
        out.append(_hit(sym, name, asset))
        if len(out) >= limit:
            break
    return out


def _alpaca_hits(asset: str, query: str, *, limit: int) -> list[dict]:
    """Alpaca hits for ONE asset class.

    The class filter is pushed down into `list_assets` so it runs BEFORE the limit —
    filtering here afterwards meant the limit was spent on rows we then threw away,
    and `equity 'AAP'` came back with 2 of 8 (box-measured 2026-08-16).
    """
    from dataservices import symbol_catalog as alpaca

    raw = alpaca.list_assets(search=query or None, limit=limit, terminal_asset=asset)
    return [_hit(r["symbol"], r.get("name") or r["symbol"], asset) for r in raw]


def search_detail(asset: str, query: str = "", *, limit: int = 25) -> dict:
    """`search()` plus **why the result looks the way it does**.

    Returns `{results, provider, note, degraded}`. Equity/ETF autocomplete is
    served by Alpaca's catalog when it works and a 31-symbol curated list when it
    does not — and those two are indistinguishable to a user typing a ticker that
    happens to be in both. Until now the Alpaca failure was swallowed by a bare
    `except: pass` while the router still labelled the envelope `alpaca+catalog`,
    so a rejected key rendered as a *working* search that had simply never heard
    of the symbol. A read that degrades must say so (CLAUDE.md, error handling).
    """
    asset = (asset or "").lower().strip()
    q = (query or "").strip()
    limit = max(1, min(limit, 100))
    out: list[dict] = []
    seen: set[str] = set()

    if asset in ("equity", "etf"):
        provider, note, degraded = "catalog", _NOT_CONFIGURED_NOTE, False
        if get_settings().alpaca_enabled:
            from dataservices import (
                symbol_catalog as alpaca,  # noqa: PLC0415 — lazy, like `_alpaca_hits`
            )
            try:
                for h in _alpaca_hits(asset, q, limit=limit):
                    key = h["symbol"].upper()
                    if key in seen:
                        continue
                    seen.add(key)
                    out.append(h)
                provider, note = "alpaca+catalog", None
            except alpaca.AlpacaError as exc:  # curated at its source: status + hint, or the class
                degraded = True
                note = f"Alpaca symbol search is failing ({exc}) — showing curated symbols only"
            except Exception as exc:  # noqa: BLE001 — degrade to curated, but SAY it degraded
                degraded = True
                note = (f"Alpaca symbol search is failing ({degrade.reason(exc)}"
                        + ") — showing curated symbols only")
        curated = _curated_equity_etf(asset, q, limit=limit - len(out), seen=seen)
        out.extend(curated)
        return {"results": out[:limit], "provider": provider, "note": note, "degraded": degraded}

    return {"results": _catalog_search(asset, q, limit=limit),
            "provider": "catalog", "note": None, "degraded": False}


def search(asset: str, query: str = "", *, limit: int = 25) -> list[dict]:
    """Return autocomplete suggestions for one asset class (hits only).

    `search_detail()` is the same read with the provider/degradation story kept.
    """
    return search_detail(asset, query, limit=limit)["results"]


def _catalog_search(asset: str, q: str, *, limit: int) -> list[dict]:
    """Built-in catalogs — forex, crypto, futures. No provider, never degrades."""
    out: list[dict] = []

    if asset == "forex":
        for sym in _FOREX_MAJORS:
            if _match(q, sym):
                out.append(_hit(sym, sym, "forex"))
            if len(out) >= limit:
                break
        return out

    if asset == "crypto":
        for sym in _CRYPTO_MAJORS:
            if _match(q, sym.replace("-", ""), sym):
                out.append(_hit(sym, sym.split("-")[0], "crypto"))
            if len(out) >= limit:
                break
        return out

    if asset == "futures":
        seen_sym: set[str] = set()
        for t in INSTRUMENT_TEMPLATES.values():
            if _match(q, t.futures_symbol, t.name) or _match(q, t.code, t.name):
                sym = t.futures_symbol
                if sym not in seen_sym:
                    out.append(_hit(sym, t.name, "futures"))
                    seen_sym.add(sym)
        for sym in _FUTURES_EXTRA:
            if sym in seen_sym:
                continue
            root = sym.replace("=F", "")
            if _match(q, sym, root):
                out.append(_hit(sym, root + " futures", "futures"))
                seen_sym.add(sym)
            if len(out) >= limit:
                break
        return out[:limit]

    return []
