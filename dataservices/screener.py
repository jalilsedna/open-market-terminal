"""Sector-rotation ETF history for V6 (SPEC.md §4 V6), from Twelve Data.

These eleven series reach verdict confidence through `services/analysis.py:regime()` and
`services/opportunity.py`'s `_MACRO_TRIM`.

**Where the bars come from:** `dataservices/price_history.py`, the Twelve Data daily route that serves
`market.equity_history` and `market.etf_history`. One route, one definition of a usable bar.

**The request budget (MAR-214).** One ETF read is one request and one credit of the equity budget
(`twelvedata.EQUITY_CREDITS_PER_MINUTE`, 45 a minute in this process). The sweep reads 11 ETFs, so one sweep
takes 11 credits. The sweep's real use on the box was not measured. When the budget is spent, the read
raises a typed `HistoryUnavailable` of kind `rate_limited` before any request. `services/screener.py`
turns that into a refusal of the whole sweep. A sweep with a missing ETF is never shown as complete.

A failed read raises a typed `HistoryUnavailable`. There is no second source and no silent fallback.
"""

from __future__ import annotations

from datetime import date, timedelta

from cache.store import cached
from circuit import guarded
from dataservices import price_history

#: Calendar days of daily bars to request.
#:
#: The only consumer needs 22 closes (`services/screener.py:_changes` reads `closes[-1 - 21]` for
#: the 1-month change). 120 calendar days is ~82 trading days — nearly 4× the requirement, with
#: room for holidays, halts and a thin listing. It is deliberately NOT unbounded: the OpenBB path
#: asked for the full default history and threw away everything but the last 22 bars,
#: eleven times, on a PRE-CACHED path (`app/precache.py:79`).
_LOOKBACK_DAYS = 120


@cached("eod")
@guarded()
def etf_history(symbol: str) -> list[dict]:
    """Daily OHLCV for a sector ETF (e.g. 'XLK'), oldest → newest, from Twelve Data.

    Rows are `{date, open, high, low, close, volume, _provider}` with `date` as `YYYY-MM-DD` — the shape
    `services/screener.py:_changes` reads. One request and one equity credit. It raises
    `price_history.HistoryUnavailable` with a `kind` (`rate_limited` when the budget is spent).
    """
    start_date = (date.today() - timedelta(days=_LOOKBACK_DAYS)).isoformat()
    return price_history.fetch(symbol, start_date=start_date, route="screener.etf_history")
