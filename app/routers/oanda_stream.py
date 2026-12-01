"""OANDA pricing-stream router — spot forex quotes from the OANDA v20 practice stream (MAR-179).

`GET /oanda/stream/latest` reads the in-memory store with each quote's freshness, receipt time and
provider. `GET /oanda/stream/status` is the lighter health view. The admin toggle starts and stops
the worker. Everything degrades cleanly when the stream is off or unconfigured.
See `services/oanda_stream.py`.
"""
from __future__ import annotations

import time

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel

from app.permissions import require
from app.schemas import Envelope
from services import oanda_stream as svc

router = APIRouter(prefix="/oanda/stream", tags=["Streaming"])
_PROVIDER = "oanda-stream"


@router.get("/latest", response_model=Envelope)
def latest(request: Request) -> Envelope:
    """Freshest quote per streamed pair, each with its own freshness, plus the connection state."""
    return Envelope(data=svc.latest(), provider=_PROVIDER,
                    freshness="per-quote freshness in data.ticks[*].freshness; empty when off")


@router.get("/status", response_model=Envelope)
def status(request: Request) -> Envelope:
    """Worker status (enabled / connected / reason / symbols) without the quote payload."""
    return Envelope(data=svc.status(), provider=_PROVIDER, freshness="stream worker status")


_MAX_RANGE_S = 7 * 86400
_DEFAULT_RANGE_S = 86400


@router.get("/bars", response_model=Envelope)
def bars(request: Request, symbol: str, from_s: int | None = None, to_s: int | None = None) -> Envelope:
    """Stored verified 1-minute bars plus the forming live bar. Accepts 'EUR/USD' or 'EURUSD'."""
    want = symbol.upper().replace("/", "").replace("_", "")
    if want not in svc.symbols():
        raise HTTPException(status_code=404, detail="unknown symbol")
    end = int(time.time()) if to_s is None else to_s
    start = end - _DEFAULT_RANGE_S if from_s is None else from_s
    if start >= end:
        raise HTTPException(status_code=422, detail="from_s must be before to_s")
    if end - start > _MAX_RANGE_S:
        raise HTTPException(status_code=422, detail="range is over 7 days")
    rows = [{**r, "state": "closed"} for r in svc.stored_bars(want, start, end)]
    return Envelope(data={"symbol": want, "bars": rows, "forming": svc.forming_bar(want)},
                    provider=_PROVIDER,
                    freshness="bars are closed and verified. forming.state is forming or stale")


class Toggle(BaseModel):
    enabled: bool


@router.post("/toggle", response_model=Envelope)
def toggle(request: Request, body: Toggle) -> Envelope:
    """Start or stop the worker (admin). Persisted in kv so it survives a restart."""
    require(request, "settings.system")
    svc.set_enabled(body.enabled)
    return Envelope(data=svc.status(), provider=_PROVIDER, freshness="stream worker status")
