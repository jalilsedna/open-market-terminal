"""Chart router — TradingView quick-picks from the instrument registry."""

from __future__ import annotations

from fastapi import APIRouter, Request

from app.auth import data_owner
from app.schemas import Envelope
from marketdata.instrument_templates import tv_proxy_for
from services import instruments as reg

router = APIRouter(prefix="/chart", tags=["Chart"])

_FRESHNESS = "TradingView chart (display data) — signal-only, for confirmation alongside your setup"


@router.get("/symbols", response_model=Envelope)
def chart_symbols(request: Request) -> Envelope:
    """Tracked instruments that have a TradingView symbol in metadata."""
    picks = []
    for inst in reg.list_all(owner=data_owner(request)):
        tv = inst.meta.get("tv_symbol")
        if not tv:
            continue
        proxy = inst.meta.get("tv_proxy_symbol") or ""
        proxy_name = inst.meta.get("tv_proxy_name") or ""
        if not proxy:
            proxy, proxy_name = tv_proxy_for(inst.code)
        picks.append({
            "code": inst.code or inst.id,
            # 🔴 The consumer looks a chart up by whatever symbol the surface is holding, and
            # for futures that is the REGISTRY symbol (`6E=F`), not the shorthand `code` (`6E`).
            # Emitting only `code` meant the verdict page's chart fell through to the raw
            # symbol and TradingView answered "This symbol doesn't exist" (operator, box
            # 2026-08-05). Both keys ship; the client indexes on both.
            "symbol": inst.symbol,
            "name": inst.label,
            "tv_symbol": tv,
            "id": inst.id,
            # The freely-chartable stand-in, when the contract itself is behind TradingView's
            # entitlement wall (futures). Empty for everything else — a client renders the
            # proxy only when one is offered, so nothing else changes.
            "tv_proxy_symbol": proxy,
            "tv_proxy_name": proxy_name,
        })
    return Envelope(data={"picks": picks}, provider="tradingview", freshness=_FRESHNESS)
