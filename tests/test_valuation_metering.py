"""`GET /lbo/{symbol}` + `GET /montecarlo/{symbol}` — charged for the work, not the read.

🔴 THE DEFECT THIS PINS (2026-08-14). Research·Valuation fires BOTH of these on PAGE LOAD with a
default symbol the customer never picked. Each charged a flat `backtest.run` — **3 per day on the
free tier** — while `lbo.read` and `montecarlo.read` had been `@cached` for **24 HOURS**. So one
page view spent two of three daily units re-serving day-old memos, and the second view exhausted
the allowance: a customer got one and a half visits per day to a page they are entitled to read.

Same shape as `/learning/coverage` (#1018) in a far worse ratio — that one was 1 charge against
10/day, refusing on the 11th visit; this was 2 against 3, degrading on the 2nd.

`cache.store.will_compute()` is the general form of the fix: it answers "would this `@cached`
call actually do the work?" without rebuilding the cache key by hand.
"""
from __future__ import annotations

from cache import store as cache_store


def test_will_compute_is_honest_about_an_undecorated_function():
    """Fail SAFE: something with no memo always does the work, so it always charges. A wrong
    answer in this direction over-charges; the other direction would give work away free."""
    def plain(x):
        return x

    assert cache_store.will_compute(plain, 1) is True


def test_will_compute_matches_the_decorators_own_key():
    """`will_compute` asks with the decorator's own key. That key used to be the raw (args, kwargs)
    SPLIT, so a positional guard missed a keyword call's memo and charged; it is canonical now. A VALUE mismatch still reads as a miss —
    over-charging, never under-charging."""
    cache_store.clear()

    @cache_store.cached("eod")
    def read(symbol, horizon=1):
        return symbol

    assert cache_store.will_compute(read, "AAPL", horizon=1) is True
    read("AAPL", horizon=1)
    assert cache_store.will_compute(read, "AAPL", horizon=1) is False
    assert cache_store.will_compute(read, "AAPL", horizon=2) is True   # different args = work
    assert cache_store.will_compute(read, "AAPL", 1) is False          # positional = keyword
    assert cache_store.will_compute(read, "AAPL") is False             # omitted = its default
    cache_store.clear()


