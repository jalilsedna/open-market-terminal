"""Real-time streaming router — near-real-time prices from the Twelve Data WS worker.

`GET /stream/latest` reads the in-memory tick store (what the UI polls ~1s). `GET /stream/status`
is the lighter health view. Admin-only toggles start/stop the worker and set the curated symbol
list. Everything degrades cleanly when streaming is off / unconfigured. See `services/stream.py`.
"""
from __future__ import annotations

from fastapi import APIRouter, Request
from pydantic import BaseModel, Field

from app.permissions import require
from app.schemas import Envelope
from services import stream as stream_svc

router = APIRouter(prefix="/stream", tags=["Streaming"])


@router.get("/latest", response_model=Envelope)
def latest(request: Request) -> Envelope:
    """Freshest tick per streamed symbol + connection state (the UI polls this ~1s)."""
    return Envelope(data=stream_svc.latest(), provider="twelvedata-ws",
                    freshness="real-time WebSocket ticks when connected; empty when off/degraded")


@router.get("/status", response_model=Envelope)
def status(request: Request) -> Envelope:
    """Worker status (enabled / connected / reason / symbols) without the tick payload."""
    return Envelope(data=stream_svc.status(), provider="twelvedata-ws", freshness="stream worker status")


class Toggle(BaseModel):
    enabled: bool


class SymbolList(BaseModel):
    symbols: list[str] = Field(description="Twelve Data pair symbols, e.g. ['EUR/USD','BTC/USD']")


@router.post("/toggle", response_model=Envelope)
def toggle(request: Request, body: Toggle) -> Envelope:
    """Start/stop the streaming worker (admin). Persisted in kv so it survives restarts."""
    require(request, "settings.system")
    stream_svc.set_enabled(body.enabled)
    return Envelope(data=stream_svc.status(), provider="twelvedata-ws", freshness="stream worker status")


@router.put("/symbols", response_model=Envelope)
def set_symbols(request: Request, body: SymbolList) -> Envelope:
    """Replace the curated streamed-symbol list (admin). Applied live if streaming is on."""
    require(request, "settings.system")
    return Envelope(data={"symbols": stream_svc.set_symbols(body.symbols)},
                    provider="twelvedata-ws", freshness="stream symbol list")
