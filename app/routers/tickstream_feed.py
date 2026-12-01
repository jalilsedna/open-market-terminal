"""The shared TickStream feed's status — OWNER ONLY (an operator route).

`GET /tickstream/feed/bars?root=NQ&interval=5m&hours=24` — stored verified bars, each with its status.
`GET /tickstream/feed/status` — whether the feed runs (`tickstream_feed_roots`), why not, and per root:
the vendor's declaration, both channels, the delay class and its evidence, the book label, continuity,
loss counts and what the root still lacks before a quote can be `live`; plus the feed owner's
connection state and the contract quote facade's report. Refuses every account but the operator's own
(`app.auth.require_primary_owner`), staff included. No MCP tool on purpose: the MCP feed is reachable
by other accounts' keys. See `services/tickstream_feed.py`.
"""
from __future__ import annotations

from fastapi import APIRouter, Request

from app.auth import require_primary_owner
from app.schemas import Envelope
from services import tickstream_feed

router = APIRouter(prefix="/tickstream/feed", tags=["Streaming"])


@router.get("/status", response_model=Envelope)
def status(request: Request) -> Envelope:
    """The owner's feed panel. Unmetered by design: in-process state, no provider call."""
    require_primary_owner(request)
    return Envelope(data=tickstream_feed.status(), provider="tickstream-ws",
                    freshness="runtime state at request time; book live window 5 s on vendor "
                              "whole-second time; /symbols re-read every 30 s")


@router.post("/backfill", response_model=Envelope)
def backfill(request: Request, root: str, days: int = 7) -> Envelope:
    """Start the REST-only backfill of one root's MISSING spans (owner decision 2026-10-30), in the background."""
    require_primary_owner(request)
    return Envelope(data=tickstream_feed.backfill(root, days), provider="tickstream-rest",
                    freshness="run state at request time; filled spans are REST only, not cross-verified")


@router.get("/backfill", response_model=Envelope)
def backfill_status(request: Request) -> Envelope:
    """The backfill's state and its last result. In-process state, no provider call."""
    require_primary_owner(request)
    return Envelope(data=tickstream_feed.backfill_status(), provider="tickstream-rest",
                    freshness="run state at request time")


@router.get("/bars", response_model=Envelope)
def bars(request: Request, root: str, interval: str = "5m", hours: int = 24) -> Envelope:
    """Stored verified bars of one root (brief 69 T4/T6): only `closed` bars are `usable`."""
    require_primary_owner(request)
    return Envelope(data=tickstream_feed.verified_bars(root, interval, hours), provider="tickstream",
                    freshness="stored bars at request time; a bar is closed only when every in-session "
                              "5-minute span inside it was verified (live and REST agree per second)")
