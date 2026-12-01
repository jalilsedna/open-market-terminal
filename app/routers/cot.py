"""V4 — COT / Positioning router (SPEC.md §4 V4).

Weekly CFTC Commitment of Traders for the watchlist contracts. Value-add over
OpenBB's raw endpoint: it computes net positioning, weekly change, multi-week
trend, and 1y/3y extremes, and maps the user's instruments to CFTC codes —
not a 1:1 passthrough.
"""

from __future__ import annotations

from fastapi import APIRouter, Query, Request

from app import errors
from app.auth import data_owner
from app.schemas import Envelope
from services import cot

_COT_FRESHNESS = "weekly (CFTC COT, ~3-day lag) — signal context — for confirmation, not a standalone trigger"

router = APIRouter(prefix="/cot", tags=["V4 — COT / Positioning"])


@router.get("/search", response_model=Envelope)
def cot_search(request: Request, query: str = Query(..., description="Contract name to search, e.g. 'gold'")) -> Envelope:
    """Look up CFTC contract codes by name (to verify/correct the symbol map)."""
    return Envelope(data=cot.search(query), provider="cftc", freshness="reference")


@router.get("/positioning", response_model=Envelope)
def cot_positioning(
    request: Request,
    instrument: str | None = Query(None, description="Watchlist shorthand, e.g. 'GC', '6E'"),
    code: str | None = Query(None, description="Raw CFTC contract market code, e.g. '088691'"),
) -> Envelope:
    """COT positioning summary for one contract, by instrument shorthand or raw code."""
    try:
        data = cot.positioning(instrument=instrument, code=code, owner=data_owner(request))
    except cot.NoCotRows as exc:  # CFTC answered empty → degraded, not the caller's fault
        return Envelope(ok=False, provider="cftc", freshness=_COT_FRESHNESS, error=errors.degraded(exc))
    except ValueError as exc:  # bad/missing input → client error
        raise errors.client_error(exc) from exc
    except Exception as exc:  # noqa: BLE001 — provider failure → degraded envelope
        return Envelope(ok=False, provider="cftc", freshness=_COT_FRESHNESS,
                        error=errors.degraded(exc))
    return Envelope(data=data, provider="cftc", freshness=_COT_FRESHNESS)
