"""Phase 5 freshness/actionability presentation contract.

See docs/freshness-contract.json — the approved contract this module implements.

Pure formatting/normalization only. This module never decides whether data IS fresh; a caller
classifies state from its own timestamps (or existing business logic) and passes it in
explicitly. `freshness_metadata()` just shapes that decision into the one dict every surface
(web/REST/MCP) renders identically — the same "compute once, render everywhere" rule the rest of
this repo follows for verdicts and factors.
"""
from __future__ import annotations

from collections.abc import Sequence
from typing import Literal

# `complete` (MAR-189, owner decision 2026-11-14): a daily series that reaches the latest completed
# session. Never live, never tradeable: the same actionability as `closed`, in its own word.
# `closed` (MAR-299): the market is closed and the value is its last print. It is not a fault.
FreshnessState = Literal["live", "closed", "complete", "stale", "unknown", "degraded"]
_VALID_STATES = frozenset({"live", "closed", "complete", "stale", "unknown", "degraded"})


def freshness_metadata(
    *,
    state: str,
    observed_at: str | None,
    age_seconds: float | None,
    provider: str | None,
    delay_seconds: float | None = None,
    available_sources: int | None = None,
    required_sources: int | None = None,
    missing_sources: Sequence[str] = (),
    tradeability_verified: bool = False,
) -> dict[str, object]:
    """Return explicit freshness presentation metadata without deriving a trading value.

    An unrecognized `state` degrades to "unknown" rather than raising — a malformed caller
    must never crash a surface (see CLAUDE.md's degrade-don't-crash rule). `tradeability_verified`
    can only ever be true when the normalized state is "live"; the caller cannot assert
    tradeability out from under a non-live classification.
    """
    safe_state: str = state if state in _VALID_STATES else "unknown"
    safe_age = (
        float(age_seconds)
        if isinstance(age_seconds, (int, float)) and not isinstance(age_seconds, bool)
        else None
    )
    safe_delay = (
        float(delay_seconds)
        if isinstance(delay_seconds, (int, float)) and not isinstance(delay_seconds, bool)
        else None
    )
    safe_available = available_sources if isinstance(available_sources, int) and not isinstance(available_sources, bool) else None
    safe_required = required_sources if isinstance(required_sources, int) and not isinstance(required_sources, bool) else None
    return {
        "state": safe_state,
        "observed_at": observed_at or None,
        "age_seconds": safe_age,
        "provider": provider or None,
        "delay_seconds": safe_delay,
        "available_sources": safe_available,
        "required_sources": safe_required,
        "missing_sources": [str(s) for s in (missing_sources or [])],
        "tradeability_verified": bool(tradeability_verified) and safe_state == "live",
    }
