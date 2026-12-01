"""Instrument store (SQLite-backed registry).

Public surface: add / remove / list_items. Storage in `app/db.py` — survives
restarts and (on a Railway volume) redeploys. No OpenBB — unit-tested in CI.
"""

from __future__ import annotations

from app import db
from services.degrade import UserFacingError

VALID_ASSETS = ("futures", "crypto", "forex", "equity", "etf")


def list_items(*, owner: str | None = None) -> list[dict]:
    """Stored entries (id, asset, symbol, label, meta) — no live data.

    `owner=None` is the UNION across tenants and is for SYSTEM jobs only (the sweep and the
    pre-cache warmer) — see `db.watchlist_list`. A user-facing read passes its own tenant.
    """
    return db.watchlist_list(owner=owner)


def add(
    asset: str,
    symbol: str,
    label: str | None = None,
    meta: dict | None = None,
    *,
    owner: str,
) -> dict:
    """Add an instrument for one tenant; idempotent on (owner, asset, symbol)."""
    asset = (asset or "").lower().strip()
    symbol = (symbol or "").strip()
    if asset not in VALID_ASSETS:
        raise UserFacingError(f"unknown asset {asset!r}; choose from {list(VALID_ASSETS)}")
    if not symbol:
        raise UserFacingError("symbol is required")
    item_id = f"{asset}:{symbol}"
    db.watchlist_add(item_id, asset, symbol, label or symbol, meta, owner=owner)
    rows = [r for r in db.watchlist_list(owner=owner) if r["id"] == item_id]
    return rows[0] if rows else {
        "id": item_id, "asset": asset, "symbol": symbol,
        "label": label or symbol, "meta": meta or {},
    }


def remove(item_id: str, *, owner: str) -> bool:
    """Remove by id ('asset:symbol') from ONE tenant. True if something was removed.

    Returns False for another tenant's id rather than deleting it — the scoping lives in the
    DELETE itself (`db.watchlist_remove`).
    """
    return db.watchlist_remove(item_id, owner=owner)
