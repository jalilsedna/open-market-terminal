"""Guarded SentiSense reads for `services/fundamentals.py`,
`services/event_state.py` (the earnings calendar), `services/ownership.py` (smart money) and
`services/news_pulse.py` (the stock and ETF news votes).

Each function forwards to the adapter at call time and carries a circuit breaker. Only `news_documents`,
`etf_sentiment` and `etf_score_sample` are cached here (the `news` TTL), because the news pulse runs on each verdict.
The daily sweep stores its own records, and a page read makes no provider request.
"""
from __future__ import annotations

from typing import Any

from cache.store import cached
from circuit import guarded
from providers.sentisense import client as _ss

SentisenseError = _ss.SentisenseError
SentisenseStopped = _ss.SentisenseStopped
SentisenseDisabled = _ss.SentisenseDisabled


def enabled() -> bool:
    """Whether the key is set (`providers.sentisense.client.enabled`)."""
    return _ss.enabled()


@guarded()
def rating(ticker: str) -> dict[str, Any]:
    """The vendor composite (`providers.sentisense.client.rating`)."""
    return _ss.rating(ticker)


@guarded()
def metric(ticker: str, kind: str, start_ms: int, end_ms: int) -> dict[str, Any]:
    """One daily Metrics series (`providers.sentisense.client.metric`)."""
    return _ss.metric(ticker, kind, start_ms, end_ms)


@guarded()
def fundamentals_history(ticker: str) -> dict[str, Any]:
    """Quarterly statement rows (`providers.sentisense.client.fundamentals_history`)."""
    return _ss.fundamentals_history(ticker)


@guarded()
def consensus_history(ticker: str, start: str, end: str) -> dict[str, Any]:
    """Daily consensus snapshots (`providers.sentisense.client.consensus_history`)."""
    return _ss.consensus_history(ticker, start, end)


@guarded()
def estimates(ticker: str) -> dict[str, Any]:
    """Estimates and past surprises (`providers.sentisense.client.estimates`)."""
    return _ss.estimates(ticker)


@guarded()
def calendar_for(ticker: str, start: str, end: str) -> dict[str, Any]:
    """One stock's earnings rows (`providers.sentisense.client.calendar_for`)."""
    return _ss.calendar_for(ticker, start, end)


@guarded()
def calendar_next_week() -> dict[str, Any]:
    """All earnings rows of next week (`providers.sentisense.client.calendar_next_week`)."""
    return _ss.calendar_next_week()


@guarded()
def insider_trades(ticker: str) -> dict[str, Any]:
    """Form 4 rows (`providers.sentisense.client.insider_trades`)."""
    return _ss.insider_trades(ticker)


@guarded()
def institutional_quarters() -> dict[str, Any]:
    """13F quarters (`providers.sentisense.client.institutional_quarters`)."""
    return _ss.institutional_quarters()


@guarded()
def holders(ticker: str) -> dict[str, Any]:
    """13F holders (`providers.sentisense.client.holders`)."""
    return _ss.holders(ticker)


@guarded()
def etf_holdings(ticker: str) -> dict[str, Any]:
    """A fund's basket (`providers.sentisense.client.etf_holdings`)."""
    return _ss.etf_holdings(ticker)


@guarded()
def etf_aggregate(ticker: str, kind: str) -> dict[str, Any]:
    """A holdings-weighted aggregate (`providers.sentisense.client.etf_aggregate`)."""
    return _ss.etf_aggregate(ticker, kind)


@cached("news")
@guarded()
def etf_sentiment(ticker: str) -> dict[str, Any]:
    """A fund's sentiment aggregate for the ETF news vote (MAR-163). Cached, unlike `etf_aggregate`."""
    return _ss.etf_aggregate(ticker, "sentiment")


@cached("news")
@guarded()
def etf_score_sample(ticker: str, start_ms: int, end_ms: int) -> dict[str, Any]:
    """The daily SentiSense Score series of a fund, for the sample size behind its label (MAR-163).
    Cached with the `news` TTL. The caller passes a window fixed to the label's as-of day, so the
    cache key is stable for that day."""
    return _ss.metric(ticker, "sentisense", start_ms, end_ms)


@guarded()
def profile(ticker: str) -> dict[str, Any]:
    """Company profile (`providers.sentisense.client.profile`)."""
    return _ss.profile(ticker)


@guarded()
def similar(ticker: str) -> dict[str, Any]:
    """Peer list (`providers.sentisense.client.similar`)."""
    return _ss.similar(ticker)


@guarded()
def quote(ticker: str) -> dict[str, Any]:
    """Aggregate quote (`providers.sentisense.client.quote`)."""
    return _ss.quote(ticker)


@guarded()
def fundamentals_current(ticker: str) -> dict[str, Any]:
    """Trailing-twelve-month valuation (`providers.sentisense.client.fundamentals_current`)."""
    return _ss.fundamentals_current(ticker)


@guarded()
def consensus(ticker: str) -> dict[str, Any]:
    """Latest analyst consensus (`providers.sentisense.client.consensus`)."""
    return _ss.consensus(ticker)


@guarded()
def politician_filings(ticker: str) -> dict[str, Any]:
    """Congressional disclosures (`providers.sentisense.client.politician_filings`)."""
    return _ss.politician_filings(ticker)


@guarded()
def cluster_buys() -> dict[str, Any]:
    """Market-wide insider cluster buys (`providers.sentisense.client.cluster_buys`)."""
    return _ss.cluster_buys()


@guarded()
def analyst_actions(ticker: str) -> dict[str, Any]:
    """Analyst rating actions (`providers.sentisense.client.analyst_actions`)."""
    return _ss.analyst_actions(ticker)


@cached("news")
@guarded()
def news_documents(ticker: str) -> dict[str, Any]:
    """The NEWS articles of the last 24 hours (`providers.sentisense.client.news_documents`)."""
    return _ss.news_documents(ticker)
