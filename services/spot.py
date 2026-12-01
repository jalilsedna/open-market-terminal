"""Spot gold and silver from OANDA (owner decision 2026-11-19, MAR-227).

Twelve Data now serves stocks and ETFs only. The spot metals panel reads the OANDA pricing stream
(the live mid price and its freshness) and the OANDA daily history (the previous completed day's
close, for the daily change). Platinum and palladium were Twelve Data only: they are not served.

Confirmation context only, never a trigger. Degrades to `{ok: False, reason}` and never raises
into a view.
"""
from __future__ import annotations

import math
from typing import Any

from cache.store import cached

# (OANDA pair, display symbol, display name)
_METALS = [("XAUUSD", "XAU/USD", "Gold"), ("XAGUSD", "XAG/USD", "Silver")]
#: Metals the panel showed from Twelve Data. No source serves them now (MAR-227).
NOT_SERVED = ("XPT/USD", "XPD/USD")

DISCLAIMER = "Spot gold and silver via OANDA — confirmation context, not a trigger."


@cached("intraday")
def _previous_close(pair: str) -> float | None:
    """The close of the newest OANDA daily bar before the current FX trading day, or None."""
    from datetime import timedelta

    from dataservices import market
    from marketdata import daily_bars
    today = market._fx_today()
    try:
        rows = market.fx_history(pair, start_date=(today - timedelta(days=10)).isoformat())
    except Exception:  # noqa: BLE001 — no daily read: the change is not shown, never guessed
        return None
    done = [r for r in rows or [] if str(r.get("date"))[:10] < today.isoformat()
            and daily_bars.finite_ohlc(r)]
    return float(done[-1]["close"]) if done else None


def metals(*, now: float | None = None) -> dict[str, Any]:
    """Spot gold and silver (USD): the streamed mid price, its freshness, and the change against
    the previous completed OANDA day. A metal with no streamed quote is left out. The quote and its
    freshness are read from memory on EVERY call, on the clock of the read (MAR-255). Only the
    previous close is cached (`intraday` TTL, 60 s), because that is the one slow read. A cached
    answer used to carry `live` past its validity and after a disconnect. On a weekend the change is
    against Friday's close."""
    from services import oanda_stream
    if not oanda_stream.enabled():
        return {"ok": False, "reason": "the OANDA price stream is off", "metals": [],
                "not_served": list(NOT_SERVED)}
    out: list[dict[str, Any]] = []
    for pair, sym, name in _METALS:
        q = oanda_stream.quote(pair, now=now)
        try:
            mid = float(q["mid"]) if q and q.get("mid") is not None else None
        except (TypeError, ValueError):
            mid = None
        if mid is None or not math.isfinite(mid):
            continue
        prev = _previous_close(pair)
        fresh = q.get("freshness") or {}
        out.append({
            "symbol": sym, "name": name, "currency": "USD", "price": mid,
            "change_pct": round((mid / prev - 1) * 100, 3) if prev else None,
            # The calendar state only: "open" → True, "unknown" or absent → None, a closed state → False.
            "is_market_open": {"open": True, "unknown": None, None: None}.get(fresh.get("market_state"), False),
            "as_of": fresh.get("observed_at"), "freshness": fresh, "provider": q.get("provider"),
        })
    return {"ok": bool(out), "metals": out, "disclaimer": DISCLAIMER, "not_served": list(NOT_SERVED),
            "reason": None if out else "no streamed gold or silver quote"}
