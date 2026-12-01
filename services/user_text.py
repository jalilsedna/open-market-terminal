"""Plain user text for the live price state of a quote (public version of MAR-252).

The public catalog holds only the texts that the exported price streams use.
Each entry is ``code -> (outcome, reason, kind)``. ``{name}`` marks a value that the caller fills.
Kinds: ``ok`` (healthy), ``blocked``, ``stale``, ``missing``, ``unverified``.
A code that has no entry gets the unknown text. It never raises.
"""

from __future__ import annotations

import logging
import re
from datetime import UTC, datetime
from typing import Any

logger = logging.getLogger(__name__)

UNKNOWN = "unknown"

CATALOG: dict[str, tuple[str, str, str]] = {
    "quote_live": ("Live price", "Live price at {quote_time} UTC.", "ok"),
    "quote_feed_down": (
        "Stale: feed down",
        "The price feed is down. This is the last price received.",
        "stale",
    ),
    "quote_old": (
        "Stale price",
        "Market open, but the last price is from {quote_time} UTC.",
        "stale",
    ),
    "quote_closed_print": (
        "Market closed: last price",
        "Market closed. This is the last price, not a live one.",
        "stale",
    ),
    "quote_marked_not_tradeable": (
        "Price not tradeable",
        "The source marks this price not tradeable. It is not live.",
        "stale",
    ),
    "quote_no_tradeable_flag": (
        "Price unverified",
        "The source did not say the price is tradeable.",
        "unverified",
    ),
    "quote_no_time": (
        "Price unverified",
        "The source sent no price time, so its age cannot be checked.",
        "unverified",
    ),
    "quote_future_time": (
        "Price unverified",
        "The price time is ahead of our clock, so its age cannot be checked.",
        "unverified",
    ),
    "quote_hours_unknown": (
        "Price unverified",
        "Market hours are unknown, so a closed market looks like a stalled feed.",
        "unverified",
    ),
    "quote_realtime_unconfirmed": (
        "Price unverified",
        "The feed is not yet confirmed as real time.",
        "unverified",
    ),
    "quote_listing_old": (
        "Price unverified",
        "The feed's symbol list is out of date, so the price is unconfirmed.",
        "unverified",
    ),
    "quote_none_received": ("No price", "No price has arrived yet.", "missing"),
    "retired_connection": (
        "Price rejected",
        "The price came from an old feed connection.",
        "unverified",
    ),
    "price_nonfinite": ("Price rejected", "The price is not a valid number.", "unverified"),
    "price_nonpositive": ("Price rejected", "The price is zero or negative.", "unverified"),
    "price_missing": ("Price rejected", "No price value was sent.", "missing"),
    "quote_one_sided": (
        "Price rejected",
        "Only a bid or an ask arrived, not both.",
        "unverified",
    ),
    "quote_crossed": ("Price rejected", "The bid is above the ask.", "unverified"),
    "quote_out_of_range": (
        "Price rejected",
        "The bid and ask are out of range.",
        "unverified",
    ),
}

_UNKNOWN_OUTCOME = "Unknown state"
_UNKNOWN_REASON = "This message has no plain text yet."
_LOGGED_UNKNOWN: set[str] = set()
_PLACEHOLDER = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")


def join_names(names: list[str]) -> str:
    """Join names as "A", "A and B" or "A, B and C"."""
    items = [str(n) for n in names if n is not None and str(n) != ""]
    if not items:
        return UNKNOWN
    if len(items) == 1:
        return items[0]
    return ", ".join(items[:-1]) + " and " + items[-1]


def _to_utc(ts: Any) -> datetime | None:
    """A UTC datetime for an ISO string, an epoch or a datetime, else None."""
    try:
        if ts is None or isinstance(ts, bool):
            return None
        if isinstance(ts, datetime):
            dt = ts
        elif isinstance(ts, (int, float)):
            dt = datetime.fromtimestamp(float(ts), tz=UTC)
        elif isinstance(ts, str):
            text = ts.strip()
            if text.endswith(("Z", "z")):
                text = text[:-1] + "+00:00"
            dt = datetime.fromisoformat(text)
        else:
            return None
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.astimezone(UTC)
    except (ValueError, TypeError, OverflowError, OSError):
        return None


def hhmm_utc(ts: Any) -> str:
    """Return ``HH:MM`` in UTC for an ISO string, an epoch or a datetime. Else "unknown"."""
    dt = _to_utc(ts)
    return UNKNOWN if dt is None else dt.strftime("%H:%M")


def price_time(code: str, received: Any, stamp: Any) -> str:
    """The ``{quote_time}`` of a quote state, as HH:MM UTC.

    A live price shows its receipt time. Any other state shows the time its age is measured from:
    the older of the vendor stamp and the receipt time. A missing value is skipped. None left reads
    "unknown"."""
    if code == "quote_live":
        return hhmm_utc(received)
    times = [dt for dt in (_to_utc(received), _to_utc(stamp)) if dt is not None]
    return UNKNOWN if not times else min(times).strftime("%H:%M")


def _render(template: str, values: dict[str, Any]) -> str:
    def repl(match: re.Match) -> str:
        value = values.get(match.group(1))
        if isinstance(value, (list, tuple)):
            return join_names(list(value))
        if value is None or value == "":
            return UNKNOWN
        return str(value)

    return _PLACEHOLDER.sub(repl, template)


def user_text(code: str, **values: Any) -> dict[str, str]:
    """Return ``{"code", "outcome", "reason", "kind"}`` for a catalog code."""
    entry = CATALOG.get(code)
    if entry is None:
        if code not in _LOGGED_UNKNOWN:
            _LOGGED_UNKNOWN.add(code)
            logger.warning("user_text: no plain text for code %r", code)
        return {
            "code": code,
            "outcome": _UNKNOWN_OUTCOME,
            "reason": _UNKNOWN_REASON,
            "kind": "unverified",
        }
    outcome, reason, kind = entry
    return {
        "code": code,
        "outcome": _render(outcome, values),
        "reason": _render(reason, values),
        "kind": kind,
    }
