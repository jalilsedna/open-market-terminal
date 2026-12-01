"""Data functions for V4 — COT / Positioning (SPEC.md §4 V4).

Thin fetch→cache wrappers over the CFTC's own Public Reporting API (`providers/cftc/cot.py`) — weekly
Commitments of Traders, the genuinely differentiated view for a futures trader. No OpenBB leg
(`docs/openbb-removal.md` §C.7).

No domain logic here; net positioning / trend / extremes are computed in `services/cot.py`.
"""

from __future__ import annotations

from cache import EMPTY_TTL_SECONDS
from cache.store import cached
from circuit import guarded
from providers.cftc import cot as cftc


# `cache_empty_for` is load-bearing: the CFTC API answers `200 []` for a code it has no reports
# for (or while answering empty), and under the 7-day `cot` TTL that empty was pinned for a week
# after the source recovered. A real contract always has history, so the 5-minute re-check costs
# nothing on a correct code.
@cached("cot", cache_empty_for=EMPTY_TTL_SECONDS)
@guarded()
def cot_history(code: str, futures_only: bool = True) -> list[dict]:
    """Full weekly COT history for a CFTC contract `code` (e.g. '088691' or 'CFTC_088691').

    The legacy report (commercial vs non-commercial), futures-only by default, dated by REPORT date.
    Cached with the weekly COT TTL."""
    return cftc.cot_history(code, futures_only=futures_only)


@cached("cot")
@guarded()
def cot_search(query: str) -> list[dict]:
    """Search CFTC contracts by name → `{code, name, commodity, category, subcategory, units}` rows.

    Lets the user discover/verify the contract `code` for an instrument."""
    return cftc.cot_search(query)
