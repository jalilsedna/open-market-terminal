"""Coinbase live crypto price router (owner decision 2026-11-20). See `services/crypto_stream.py`.

`GET /crypto/stream/status` shows the switch, the connection, the frame counts and each product's
freshness state. The admin toggle starts and stops the worker.
"""
from __future__ import annotations

from fastapi import APIRouter, Request
from pydantic import BaseModel

from app.permissions import require
from app.schemas import Envelope
from services import crypto_stream as svc

router = APIRouter(prefix="/crypto/stream", tags=["Streaming"])
_PROVIDER = "coinbase-ws"


@router.get("/status", response_model=Envelope)
def status(request: Request) -> Envelope:
    """Worker status (enabled / connected / reason / frames / quote states), no prices."""
    return Envelope(data=svc.status(), provider=_PROVIDER, freshness="stream worker status")


class Toggle(BaseModel):
    enabled: bool


@router.post("/toggle", response_model=Envelope)
def toggle(request: Request, body: Toggle) -> Envelope:
    """Start or stop the worker (admin). Persisted in kv so it survives a restart."""
    require(request, "settings.system")
    svc.set_enabled(body.enabled)
    return Envelope(data=svc.status(), provider=_PROVIDER, freshness="stream worker status")
