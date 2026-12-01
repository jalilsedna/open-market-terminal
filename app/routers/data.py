"""Data store router — the terminal's persistent historical-bar warehouse.

`GET /data/catalog` lists every stored series (symbol / interval / bar count / date span);
`DELETE /data/{symbol}/{interval}` drops one. Bars are ingested via the killzone HistData
upload (`?store=true`) and reused by backtests/strategies. Research data only.
"""
from __future__ import annotations

from fastapi import APIRouter, Request

from app.permissions import require
from app.schemas import Envelope
from services import barstore

router = APIRouter(prefix="/data", tags=["Data store"])


@router.get("/catalog", response_model=Envelope)
def catalog(request: Request) -> Envelope:
    """What historical data the terminal has stored, broken down by year (newest first)."""
    rows = barstore.coverage_by_year()
    total = sum(r["bars"] for r in rows)
    return Envelope(data={"series": rows, "series_count": len(rows), "total_bars": total},
                    provider="local store", freshness="persistent")


@router.delete("/bad-bars", response_model=Envelope)
def delete_bad_bars(request: Request) -> Envelope:
    """Remove structurally-invalid / spurious-spike bars from pre-guard imports (e.g. a corrupt
    2.0 high on a ~1.13 EURUSD daily bar). New writes are guarded at save time; this cleans data
    already on disk."""
    require(request, "data.manage")
    removed = barstore.delete_bad_bars()
    return Envelope(data={"removed": removed}, provider="local store", freshness="persistent")


@router.delete("/{symbol}/{interval}", response_model=Envelope)
def delete(symbol: str, interval: str, request: Request) -> Envelope:
    """Remove an entire stored series (all years)."""
    require(request, "data.manage")
    removed = barstore.delete_series(symbol, interval)
    return Envelope(data={"symbol": symbol.upper(), "interval": interval, "removed": removed},
                    provider="local store", freshness="persistent")


@router.delete("/{symbol}", response_model=Envelope)
def delete_symbol(symbol: str, request: Request) -> Envelope:
    """Remove every stored series for one symbol — all intervals and years."""
    require(request, "data.manage")
    removed = barstore.delete_symbol(symbol)
    return Envelope(data={"symbol": symbol.upper(), "removed": removed},
                    provider="local store", freshness="persistent")
