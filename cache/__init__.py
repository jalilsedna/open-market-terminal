"""cache — response cache (SPEC.md §6).

Mandatory infra, not an optimization. Cache by (endpoint, params) with
per-data-type TTLs: intraday/quote ~minutes, EOD ~daily, COT ~weekly, macro
series ~daily. Free providers throttle, so this must be wired in during Phase 0.
"""

from __future__ import annotations

import re
from datetime import date

# Per-data-type TTLs in seconds. Referenced by the cache implementation and the
# data-service wrappers so freshness policy lives in one place.
TTL_SECONDS = {
    "intraday": 60,
    "quote": 60,
    "news": 15 * 60,
    "eod": 24 * 60 * 60,
    # A bar-anchored read (the entry plan, `services/entry.py:_plan_category`) is stale when the next
    # bar prints. Its memo lives one bar period. An intraday timeframe with no entry here falls
    # back to `intraday` (60 s).
    "forecast_1h": 60 * 60,
    "forecast_4h": 4 * 60 * 60,
    "cot": 7 * 24 * 60 * 60,
    "macro": 24 * 60 * 60,
    # Fundamentals (ROADMAP H): statements/ratios change quarterly, profiles
    # rarely, estimates/calendars more often. Cached hard because Starter is
    # rate-capped.
    "profile": 7 * 24 * 60 * 60,
    "fundamentals": 24 * 60 * 60,
    "estimates": 12 * 60 * 60,
    "calendar": 6 * 60 * 60,
    # An earnings event state holds `days` to the report, counted from the UTC day of the read. It must
    # not outlive that day by much: 15 minutes bounds the drift after UTC midnight (the "eod" 24 h did
    # not, and a constituent report could stay at 3 days when it was 2). The calendar rows themselves
    # are cached in `services/event_state.py` with their absolute dates.
    "event_days": 15 * 60,
    # Static reference data (e.g. the Alpaca asset catalog) — rarely changes.
    "reference": 24 * 60 * 60,
    # Meta-labeler training coverage (GET /learning/coverage): a SYSTEM-WIDE count that is
    # byte-identical for every account and fires on Research·Strategies page load. Long enough
    # that N viewers share one computation (the point — it does one price fetch per logged
    # symbol), short enough that the "how much have we measured" number still moves within a
    # session as the sweep writes votes and trades close.
    "coverage": 15 * 60,
    # Daily Hitlist (GET /signals/hitlist) — the market-wide morning scan. `daily_hitlist`
    # itself had NO memo: only its sub-fetchers did, so every page open re-walked ~20 candidates
    # through the enrichment pool, and on a cold sub-cache that is a movers pull plus
    # several provider calls per name. The scan takes no owner and is byte-identical for every account
    # (the `coverage` precedent), so one shared memo serves every viewer. 15 minutes: long enough
    # that N viewers and a re-visit share one computation, short enough that the ranking still
    # moves within a session as today's movers move.
    "hitlist": 15 * 60,
    # The four SCREEN routes (`/brain/screen`, `/brain/{crypto,forex}/screen`,
    # `/signals/market/{asset}/screen`). Each one is a PER-SYMBOL fan-out over a whole universe —
    # a registry of tracked instruments, or the twelve crypto/FX majors — and like the hitlist it
    # had no top-level memo: only the sub-fetchers were `@cached`, so every click re-walked every
    # symbol and metering it as-found would have charged on each one. 10 minutes, matching
    # `regime`: every screen embeds the macro regime, so a longer memo would serve a ranking built
    # on a regime read the standalone view had already moved past.
    "screen": 10 * 60,
    # Synthesized risk-on/off regime — short TTL so the standalone view and the
    # brains' macro component share ONE coherent read within a monitoring window
    # (see services/analysis.regime). Long enough to span a full sweep, short
    # enough to refresh intraday as the underlying sector/USD/index data moves.
    "regime": 10 * 60,
    # One symbol's BRIEF (Today·Briefing). A brief is a full verdict — the board's factor set,
    # ~40s of cold serialized CPU — and the page fires the whole selection on LOAD, so without a
    # memo every visit and every refresh recomputed up to MAX_SYMBOLS of them. A verdict for a
    # symbol is the same answer whoever asked (the reason ONE sweep serves every tenant), so this
    # memo is shared across accounts too: two customers whose registries overlap pay once between
    # them. Short enough that the call still moves within a session.
    # ⚠️ It memoizes the BRIEF, never `opportunity()` itself — see services/briefing.py.
    "briefing": 10 * 60,
    # One symbol's DECISION BRIEF (Decide·Decision Brief + Decide·Instrument, and the same
    # composition Alice gets over MCP). The heaviest read on the surface: a dozen sections
    # including a FULL verdict, and TWO views request it on page load with a default symbol.
    # Shared across accounts — a brief for a symbol is the same answer whoever asks — so two
    # customers whose registries overlap pay once between them. Short enough that the call still
    # moves within a session.
    #
    # ⚠️ Deliberately its OWN category rather than borrowing the briefing layer's: `decision_brief`
    # must not depend on that layer in any form (a briefing must never feed a verdict — pinned by
    # tests/test_briefing.py), and a shared TTL key is a coupling between two layers that are
    # required to stay apart.
    "decision_brief": 10 * 60,
}

#: TTL for an EMPTY provider response on a fetcher that opted into `cache_empty_for` —
#: a "negative cache". Five minutes: long enough that a symbol which is *legitimately*
#: empty (an ETF has no income statement, a non-payer has no dividends) does not re-hit
#: a rate-capped provider on every call, short enough that a TRANSIENT empty cannot
#: outlive the blip that caused it.
#:
#: Why this exists (2026-08-17). A provider can answer `200` with `[]` on an out-of-entitlement or
#: unknown symbol — no exception, nothing to catch — so `@cached("profile")` pinned that
#: emptiness for **7 DAYS** and `@cached("fundamentals")` for 24h. The whole
#: fundamentals/valuation surface then reads as "insufficient fundamentals" with an empty
#: `errors` map, and a container restart is the only cure, because `reload_settings()`
#: clears the settings lru_cache and never `cache/store`. This is #1037's lesson
#: (*"`@cached` + an empty on failure is a bug wherever it appears"*) applied where the
#: literal prescription — RAISE on empty — does not fit: here empty is **ambiguous**, so
#: raising would turn every legitimate ETF read into an error.
EMPTY_TTL_SECONDS = 5 * 60


# --------------------------------------------------------------------------------------------- #
# Bars: the freshness of a bar series depends on its INTERVAL, not on the function that fetched it
# --------------------------------------------------------------------------------------------- #
#
# 🔴 WHY THIS EXISTS (2026-09-17). An intraday chart read served INTRADAY bars and was
# memoised under `eod` — 24 HOURS — beneath wrappers that declare the 60-second `intraday` TTL
# (`market.equity_intraday`, `market.fx_intraday_yf`). The outer memo expired every minute and
# re-read a payload the inner memo had pinned since the first read of the day, so the "live"
# opening-range, VWAP and Noise-Area reads, the killzone detector and the entry monitor could sit on
# the morning's bars all session while every layer above looked correctly short-lived. The
# `market.py` history fetchers had the same defect one layer up: `@cached("eod")` whatever
# `interval` the caller passed, and `entry` and `killzone` pass intraday ones through
# `custom_watchlist.FETCHERS`. A TTL must follow the data, so both layers resolve it from the
# arguments with the helpers below. Completed ranges (an explicit end in the past) cannot change
# and keep the long TTL.

#: Intervals of one trading day or longer. Anything with a minute/hour unit is intraday.
_INTRADAY_INTERVAL = re.compile(r"^\d+\s*(m|min|mins|minute|minutes|h|hr|hour|hours)$")


def is_intraday_interval(interval: object) -> bool:
    """True for `1m`/`5min`/`15m`/`1h`/`60m`/`4hour`…; False for daily-or-longer and for None."""
    return bool(_INTRADAY_INTERVAL.match(str(interval or "").strip().lower()))


def bars_category(interval: object, *, end: object = None) -> str:
    """The cache category for a bar series: `intraday` when the bars are intraday AND the range can
    still grow, `eod` otherwise. An explicit `end` before today is a completed range."""
    if not is_intraday_interval(interval):
        return "eod"
    if end:
        try:
            if date.fromisoformat(str(end)[:10]) < date.today():
                return "eod"
        except ValueError:
            pass
    return "intraday"


#: Bar period per forecast timeframe, for the memo above. Spelled out per accepted spelling rather
#: than parsed, so an unrecognised one falls through to the conservative 60 s `intraday` TTL.
_FORECAST_CATEGORY = {
    "1h": "forecast_1h", "60m": "forecast_1h", "60min": "forecast_1h", "1hour": "forecast_1h",
    "4h": "forecast_4h", "4hour": "forecast_4h", "240m": "forecast_4h", "240min": "forecast_4h",
}


def forecast_category(timeframe: object) -> str:
    """The cache category for a bar-anchored read on `timeframe` bars.

    A bar-anchored read is stale when the next bar prints. A memo must not outlive one bar period.
    Daily keeps `eod`. Anything intraday gets its own bar period, or 60 s for an unknown spelling.
    """
    if not is_intraday_interval(timeframe):
        return "eod"
    return _FORECAST_CATEGORY.get(str(timeframe).strip().lower(), "intraday")


def by_interval(position: int, *, default: str = "1d", name: str = "interval", end_name: str = "to"):
    """A `@cached` category resolver reading the interval from keyword `name` or positional
    `position` (and an optional completed-range end from keyword `end_name`)."""
    def resolve(args: tuple, kwargs: dict) -> str:
        interval = kwargs[name] if name in kwargs else (args[position] if len(args) > position else default)
        return bars_category(interval, end=kwargs.get(end_name))
    return resolve
