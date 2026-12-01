"""V1 — Macro Dashboard router (SPEC.md §4 V1).

Exposes the composed macro dashboard as one endpoint. Per SPEC §2/§6 this earns
its place over OpenBB's raw REST because it *merges* multiple sources (rates,
dollar/FX, macro tiles, index levels, calendar) into one cached, normalized
response — it is not a 1:1 passthrough.
"""

from __future__ import annotations

from fastapi import APIRouter, Request

from app import errors
from app.quota import metered_call
from app.schemas import Envelope
from services import macro

router = APIRouter(prefix="/macro", tags=["V1 — Macro Dashboard"])


@router.get("/dashboard", response_model=Envelope)
def macro_dashboard(request: Request) -> Envelope:
    """Risk-on/off snapshot: rates + 2s10s, dollar/FX, macro tiles, index levels,
    and the (provider-dependent) economic calendar. Each panel is independently
    fault-tolerant; a degraded panel reports `ok=false` without failing the call.
    """
    refused, data = metered_call(request, "provider.heavy", macro.build_dashboard,
                                 _failed=macro.every_panel_failed)
    if refused:
        return refused
    # The providers that served the panels (§7 item 76), never a hard-coded list naming retired ones.
    served = " + ".join(macro.served_providers(data))
    return Envelope(
        data=data,
        provider=f"{served} — each FX/index row names its own" if served
        else "none — no panel names a serving provider",
        freshness="signal context — EOD/daily; not a tradeable signal",
    )


@router.get("/calendar", response_model=Envelope)
def economic_calendar(request: Request, days_ahead: int = 7) -> Envelope:
    """Upcoming economic calendar for the next `days_ahead` days: Forex Factory's rated events for
    the days of its week file, then FRED's release schedule and the Fed's FOMC rate decisions,
    unrated. Lightweight, cached (6h) — the dashboard's calendar tile pulls this without
    rebuilding the whole macro dashboard. Degrades to `ok=false` only when no source serves it.
    One failed source is named in `unavailable`."""
    try:
        data = macro.calendar(days_ahead=days_ahead)
    except Exception as exc:  # noqa: BLE001 — provider failure → degraded envelope
        # Every calendar source failed (`services/macro.py:_calendar_panel`).
        return Envelope(ok=False, provider="federal_reserve, forex_factory, fred",
                        freshness="economic calendar — signal context",
                        error=errors.degraded(exc))
    # The provider is whichever one actually served the rows — a hard-coded provider name mislabelled
    # every FRED-served calendar.
    provider = data.get("provider") or "none — no provider returned events"
    if data.get("unavailable"):
        provider += f" — unavailable: {', '.join(sorted(data['unavailable']))}"
    return Envelope(data=data, provider=provider,
                    freshness="economic calendar (cached ~6h) — signal context")
