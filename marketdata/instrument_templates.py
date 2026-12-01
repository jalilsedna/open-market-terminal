"""Optional instrument metadata templates (SPEC.md §6 — symbol mapping is fragile).

These are **hints**, not limits — the terminal tracks whatever instruments the
user adds to the registry (SQLite). When adding a symbol that matches a template,
optional fields (COT code, TradingView symbol, news proxy, spot proxy) are
pre-filled. Validated by the probe script when present.

Moved unchanged from `obb_layer/symbols.py` (brief 76 R3, slice 3); the per-provider crypto/FX
spellings stay in `dataservices/symbol_map.py`.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class InstrumentTemplate:
    code: str           # shorthand (e.g. "6E") when applicable
    name: str
    futures_symbol: str  # CME continuation symbol (e.g. GC=F)
    proxy_symbol: str   # spot/cash proxy to sanity-check the futures series
    proxy_name: str
    cot_code: str       # CFTC contract market code (futures COT)
    news_symbol: str    # liquid ETF proxy for company news
    tv_symbol: str      # TradingView continuous-futures symbol
    # 🔴 TradingView's FREE widget will not render a CME continuous contract — box 2026-08-05
    # showed `CME:6E1!` resolving correctly and then answering "This symbol is only available
    # on TradingView". That is an ENTITLEMENT wall, not a mapping error (the earlier symbol bug
    # produced "doesn't exist"; this is a different message), so no fix on our side reaches it.
    # This is the freely-chartable stand-in, rendered IN PLACE of the contract and labelled as a
    # proxy, so the panel says something true instead of showing a dead widget on every futures
    # verdict. Distinct from `proxy_symbol` (a yfinance ticker for sanity-checking the SERIES)
    # and from `news_symbol` (an ETF for company news) — a third consumer needs a third explicit
    # column rather than an overloaded one.
    # ⚠️ These strings are TradingView's, not ours, and cannot be validated from a session.
    # A proxy that fails to resolve is a one-line change here.
    tv_proxy_symbol: str = ""
    tv_proxy_name: str = ""


# Reference templates for common CME futures — use when seeding metadata on add.
INSTRUMENT_TEMPLATES: dict[str, InstrumentTemplate] = {
    "6E": InstrumentTemplate("6E", "Euro FX futures", "6E=F", "EURUSD=X", "EUR/USD spot", "099741", "FXE", "CME:6E1!",
                             "FX:EURUSD", "EUR/USD spot"),
    "6B": InstrumentTemplate("6B", "British Pound futures", "6B=F", "GBPUSD=X", "GBP/USD spot", "096742", "FXB", "CME:6B1!",
                             "FX:GBPUSD", "GBP/USD spot"),
    "GC": InstrumentTemplate("GC", "Gold futures", "GC=F", "GLD", "Gold (GLD ETF)", "088691", "GLD", "COMEX:GC1!",
                             "TVC:GOLD", "spot gold"),
    "NQ": InstrumentTemplate("NQ", "E-mini Nasdaq-100", "NQ=F", "QQQ", "Nasdaq-100 ETF (QQQ)", "209742", "QQQ", "CME_MINI:NQ1!",
                             "TVC:NDQ", "Nasdaq-100 cash"),
    "YM": InstrumentTemplate("YM", "E-mini Dow", "YM=F", "DIA", "Dow Jones ETF (DIA)", "124603", "DIA", "CBOT_MINI:YM1!",
                             "TVC:DJI", "Dow Jones cash"),
}

# Back-compat alias for scripts that still import WATCHLIST.
WATCHLIST = INSTRUMENT_TEMPLATES


# MAR-119 (owner decision 2026-11-20): NQ and YM name their tracking ETF as the proxy, under the
# ETF's own name. They named a cash index (`^NDX`, `^DJI`) before. No source serves a cash index
# since brief 76 R6, so the row showed the ETF under the index name. No index → ETF map remains.


# Curated CFTC "contract market codes" for common futures roots, so COT works for
# more than the five templated contracts. Best-effort from the CFTC COT report;
# the positioning view shows the resolved CFTC contract NAME, which is a built-in
# sanity check (a wrong code surfaces as the wrong market name). Roots not listed
# here fall back to `cot_search`. The box probe `python -m dataservices.probe` exercises the COT
# client (search + one code); a single code here is checked by that resolved name.
CFTC_CODES: dict[str, str] = {
    # FX (CME)
    "6E": "099741", "6B": "096742", "6J": "097741", "6C": "090741",
    "6S": "092741", "6A": "232741", "6N": "112741", "6M": "095741",
    # Equity index
    "ES": "13874A", "NQ": "209742", "YM": "124603", "RTY": "239742",
    # Rates (CBOT)
    "ZB": "020601", "ZN": "043602", "ZF": "044601", "ZT": "042601", "UB": "020604",
    # Metals (COMEX/NYMEX)
    "GC": "088691", "SI": "084691", "HG": "085692", "PL": "076651", "PA": "075651",
    # Energy (NYMEX)
    "CL": "067651", "NG": "023651", "RB": "111659", "HO": "022651",
    # Grains / oilseeds (CBOT)
    "ZC": "002602", "ZS": "005602", "ZW": "001602", "KE": "001612",
    "ZL": "007601", "ZM": "026603",
    # Softs (ICE)
    "SB": "080732", "KC": "083731", "CC": "073732", "CT": "033661", "OJ": "040701",
    # Livestock (CME)
    "LE": "057642", "HE": "054642", "GF": "061641",
}


def cot_code_for(root: str | None) -> str | None:
    """CFTC contract code for a futures root ('GC', 'CL', 'ES'), or None if unmapped."""
    if not root:
        return None
    return CFTC_CODES.get(root.strip().upper().replace("=F", ""))


# Spot FX / metals → the CME/COMEX futures root whose weekly COT covers the same
# underlying, so a SPOT symbol (EURUSD, XAUUSD) can inherit the futures large-spec
# positioning read the pair shares. USD-base pairs (USDJPY/USDCHF/USDCAD) map to the
# counter-currency's futures (6J/6S/6C) — the COT scorecard flips the sign for them
# (specs long JPY = USD/JPY down). The verdict vote was removed (MAR-171).
_SPOT_COT_ROOT: dict[str, str] = {
    "EURUSD": "6E", "GBPUSD": "6B", "USDJPY": "6J", "USDCHF": "6S",
    "AUDUSD": "6A", "USDCAD": "6C", "NZDUSD": "6N",
    "XAUUSD": "GC", "XAGUSD": "SI",
}


#: USD-base pairs quote the counter-currency's futures INVERTED: USDCHF up = 6S (CHF) down.
_INVERTED_SPOT = frozenset({"USDJPY", "USDCHF", "USDCAD"})


def underlying_of(symbol: str | None) -> tuple[str, int] | None:
    """`(futures root, sign)` for a symbol, or None when unmapped.

    Spot FX/metals resolve through `_SPOT_COT_ROOT` (XAUUSD → GC, EURUSD → 6E); a futures
    continuation symbol resolves to its own root (GC=F → GC). `sign` is -1 when the symbol moves
    OPPOSITE its root (USD-base pairs), so two calls conflict when `direction × sign` differ.
    """
    if not symbol:
        return None
    raw = symbol.strip().upper()
    if raw.endswith("=F"):
        root = raw[:-2]
        return (root, 1) if root else None
    key = raw.replace("=X", "").replace("/", "").replace("-", "")
    root = _SPOT_COT_ROOT.get(key)
    if root is None:
        return None
    return root, (-1 if key in _INVERTED_SPOT else 1)


def cot_code_for_spot(symbol: str | None) -> str | None:
    """CFTC COT code for a SPOT fx/metals pair via its CME/COMEX futures equivalent
    (EURUSD→6E → 099741, XAUUSD→GC → 088691), or None when the pair isn't mapped.
    Lets spot symbols carry the futures large-spec positioning signal they otherwise miss."""
    if not symbol:
        return None
    key = symbol.strip().upper().replace("=X", "").replace("/", "").replace("-", "")
    return cot_code_for(_SPOT_COT_ROOT.get(key))


def proxy_for(code: str | None) -> tuple[str, str]:
    """The spot/cash proxy `(symbol, name)` of a futures root, or `("", "")`.

    Resolved from the template, not from stored instrument metadata, for the reason in
    `tv_proxy_for`: an NQ or YM seeded before MAR-119 still carries `^NDX` / `^DJI` in `meta`.
    """
    root = (code or "").strip().upper().replace("=F", "")
    t = INSTRUMENT_TEMPLATES.get(root)
    return (t.proxy_symbol, t.proxy_name) if t else ("", "")


def tv_proxy_for(code: str | None) -> tuple[str, str]:
    """The freely-chartable TradingView stand-in for a futures root, or `("", "")`.

    Resolved from the template rather than read out of stored instrument metadata, because
    instruments seeded BEFORE this column existed carry no `tv_proxy_symbol` — looking only at
    `meta` would leave every already-tracked futures symbol with the dead widget this exists to
    replace, and "works for new instruments only" is the kind of half-fix that reads as fixed.
    """
    root = (code or "").strip().upper().replace("=F", "")
    t = INSTRUMENT_TEMPLATES.get(root)
    return (t.tv_proxy_symbol, t.tv_proxy_name) if t else ("", "")


def template_for(asset: str, symbol: str) -> dict:
    """Return optional metadata dict for a new (asset, symbol) pair."""
    sym = symbol.strip().upper()
    asset = (asset or "").lower().strip()
    for t in INSTRUMENT_TEMPLATES.values():
        if asset == "futures" and sym in (t.code, t.futures_symbol.upper(), t.futures_symbol.upper().replace("=F", "")):
            return {
                "code": t.code,
                "name": t.name,
                "cot_code": t.cot_code,
                "news_symbol": t.news_symbol,
                "proxy_symbol": t.proxy_symbol,
                "proxy_name": t.proxy_name,
                "tv_symbol": t.tv_symbol,
                "tv_proxy_symbol": t.tv_proxy_symbol,
                "tv_proxy_name": t.tv_proxy_name,
            }
        if t.code == sym or t.futures_symbol.upper() == sym:
            return {
                "code": t.code,
                "name": t.name,
                "cot_code": t.cot_code,
                "news_symbol": t.news_symbol,
                "proxy_symbol": t.proxy_symbol,
                "proxy_name": t.proxy_name,
                "tv_symbol": t.tv_symbol,
                "tv_proxy_symbol": t.tv_proxy_symbol,
                "tv_proxy_name": t.tv_proxy_name,
            }
    # Sensible defaults per asset class.
    out: dict = {}
    if asset == "equity" or asset == "etf":
        out["news_symbol"] = symbol.strip().upper()
    if asset == "futures" and sym.endswith("=F"):
        root = sym.replace("=F", "")
        out["code"] = root
        code = cot_code_for(root)
        if code:
            out["cot_code"] = code
        out["tv_symbol"] = f"COMEX:{root}1!" if root in ("GC", "SI", "HG") else f"CME:{root}1!"
    return out
