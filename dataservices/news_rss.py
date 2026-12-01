"""The RSS news wire's data service (MAR-195): one cached read per feed, and a status for each feed.

A feed that fails is a named gap (`state: failed` with a short reason). A feed that answers with
no item is `empty`. Neither is a quiet news day.

Cache: a good answer lives 15 minutes (`news`). A failure or an empty answer lives 5 minutes
(`EMPTY_TTL_SECONDS`), so a dead feed is not asked again on every request.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from typing import Any

from cache import EMPTY_TTL_SECONDS
from cache.store import cached
from providers.rss import client as _rss
from providers.rss.feeds import BY_ID, FEEDS, Feed

RssError = _rss.RssError

#: The feeds sit on different hosts, so more parallel reads do not load one vendor.
_WORKERS = 12


def _not_good(value: dict[str, Any]) -> bool:
    return not value.get("ok") or not value.get("items")


@cached("news", cache_empty_for=EMPTY_TTL_SECONDS, empty_when=_not_good)
def feed_read(feed_id: str) -> dict[str, Any]:
    """One catalog feed: `{ok, items, reason}`. A failure is a value, so it is cached for 5 minutes."""
    feed = BY_ID.get(feed_id)
    if feed is None:
        return {"ok": False, "items": [], "reason": "unknown feed"}
    try:
        return {"ok": True, "items": _rss.fetch(feed.url), "reason": None}
    except RssError as exc:
        return {"ok": False, "items": [], "reason": str(exc)}
    except Exception as exc:  # noqa: BLE001 — one feed never breaks the wire
        return {"ok": False, "items": [], "reason": type(exc).__name__}


def _read(feed: Feed) -> dict[str, Any]:
    meta = {"id": feed.id, "name": feed.name, "category": feed.category, "region": feed.region,
            "tier": feed.tier}
    got = feed_read(feed.id)
    if not got["ok"]:
        return {**meta, "state": "failed", "reason": got["reason"], "items": []}
    return {**meta, "state": "ok" if got["items"] else "empty", "reason": None, "items": got["items"]}


def read_all() -> list[dict[str, Any]]:
    """Every catalog feed, in catalog order, each with its state and items."""
    # Standard library pool: a data service imports no app-level helper (test_tickstream_nq_layering).
    with ThreadPoolExecutor(max_workers=_WORKERS) as pool:
        return list(pool.map(_read, FEEDS))
