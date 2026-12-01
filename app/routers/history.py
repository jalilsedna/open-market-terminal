"""History router — signal log (verdict history) + legacy vol/regime snapshots.

`GET /history/verdicts/summary` — GO/WAIT/NO-GO counts for the last N days
`GET /history/verdicts`         — GO/WAIT/NO-GO log, newest first (signal log view)
`GET /history`                  — legacy: lists recorded vol/regime snapshot series
`GET /history/{series}`         — legacy: time-series for one snapshot series
"""
from __future__ import annotations

from fastapi import APIRouter, Request

from app import db
from app.schemas import Envelope

router = APIRouter(prefix="/history", tags=["History"])


@router.get("", response_model=Envelope)
def list_series(request: Request) -> Envelope:
    """Legacy: the snapshot series recorded so far (vol:GC, regime:macro)."""
    return Envelope(
        data={"series": db.series_list()},
        provider="local",
        freshness="daily vol/regime snapshots — legacy",
    )
