"""OANDA candles router — spot forex bars from OANDA v20 candles (MAR-176). OWNER ONLY.

`GET /oanda/candles?symbol=EURUSD&interval=15m&hours=72` — the pair's midpoint candles, each with
its status, in the shape of `GET /tickstream/feed/bars`. Only `closed` bars are `usable`. Refuses
every account but the operator's own (`app.auth.require_primary_owner`), as the TickStream bar read
does. Each request is one vendor call. See `services/oanda_candles.py`.
"""
from __future__ import annotations

from fastapi import APIRouter, Request

from app.auth import require_primary_owner
from app.schemas import Envelope
from services import oanda_candles as svc

router = APIRouter(prefix="/oanda", tags=["Streaming"])


@router.get("/candles", response_model=Envelope)
def candles(request: Request, symbol: str, interval: str = "15m", hours: int = 72) -> Envelope:
    """Midpoint candles of one spot pair over the last `hours`: `closed` (complete) or `forming`."""
    require_primary_owner(request)
    return Envelope(data=svc.bars(symbol, interval, hours), provider="oanda-rest",
                    freshness="vendor candles at request time; a bar is closed only when OANDA marks "
                              "it complete; data.now_s is the read time")
