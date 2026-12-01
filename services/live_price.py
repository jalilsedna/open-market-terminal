"""One live price for a symbol, from the ONE source that serves it (MAR-230, owner rule 2026-11-20).

`source_for(asset, symbol)` names that one source. Every live-price reader asks it: `live_tick` here
(the entry plan, the Morning Run, the VWAP live side) and `services/actionability.py` (the Act-now
board). So two surfaces never read two sources for one symbol. The sources:

  * `oanda`: a `forex` row (spot forex and spot metals), the OANDA stream only (rule 2, MAR-219).
  * `tickstream_book`: a `futures` row, the TickStream book only (rule 1). `services/entry.py` reads
    the book through `dataservices/futures_quote.py`. `live_tick` gives no futures price.
  * `crypto_spot`: a `crypto` row, the Coinbase `ticker` socket only (rule 3, owner decision
    2026-11-20, `services/crypto_stream.py`). A product it does not stream has no live price.
  * `tickstream_level`: a TickStream ETF or index (`tickstream_level.is_level`), TickStream only.
  * `none`: an index that TickStream does not serve. Twelve Data serves no index (rule 4).
  * `twelvedata`: a stock, or an ETF that TickStream does not serve (owner decision 2 of
    2026-11-20), the Twelve Data stream.

There is no fallback between sources. A source with no live price gives no live price.

`live_tick(symbol, asset=None)` → `{price, age_s, source}` when the one source classifies the price
LIVE, else None. With no `asset`, the asset comes from `instruments.resolve_static`, then from the
spelling. Pure in-memory reads.
"""
from __future__ import annotations

TWELVEDATA_WS = "twelvedata-ws"
SOURCES = ("oanda", "tickstream_book", "crypto_spot", "tickstream_level", "none", "twelvedata")


def asset_of(symbol: str | None, asset: str | None = None) -> str:
    """The asset class of `symbol`: `asset` when given, else the static resolve, else the spelling."""
    if asset:
        return str(asset).strip().lower()
    from services import instruments

    try:
        inst = instruments.resolve_static(str(symbol or ""))
    except Exception:  # noqa: BLE001 — an unresolvable symbol falls back to its spelling
        inst = None
    return inst.asset if inst is not None else instruments.infer_asset(str(symbol or ""))


def source_for(asset: str | None, symbol: str | None) -> str:
    """The one live source of `(asset, symbol)` (module docstring). Pure."""
    from services import tickstream_level

    kind = asset_of(symbol, asset)
    if kind == "forex":
        return "oanda"
    if kind == "futures":
        return "tickstream_book"
    if kind == "crypto":
        return "crypto_spot"
    if tickstream_level.is_level(symbol):
        return "tickstream_level"
    if kind == "index" or str(symbol or "").strip().startswith("^"):
        return "none"                      # an index spelling with no asset is an index too
    return "twelvedata"


def _oanda_tick(symbol: str | None) -> dict | None:
    from services import oanda_stream

    q = oanda_stream.quote(symbol)
    if q is None or q["freshness"]["state"] != "live" or q.get("mid") is None:
        return None
    return {"price": float(q["mid"]), "age_s": q["freshness"]["age_seconds"], "source": q["provider"]}


def live_tick(symbol: str | None, asset: str | None = None) -> dict | None:
    source = source_for(asset, symbol)
    if source == "oanda":
        return _oanda_tick(symbol)
    if source == "tickstream_level":
        from services import tickstream_level
        return tickstream_level.live_tick(symbol)
    if source == "crypto_spot":
        from services import crypto_stream
        return crypto_stream.live_tick(symbol)
    if source == "twelvedata":
        from services import stream
        tick = stream.live_tick(symbol)
        return None if tick is None else {**tick, "source": TWELVEDATA_WS}
    return None
