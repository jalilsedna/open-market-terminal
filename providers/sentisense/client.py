"""SentiSense REST adapter for the owner-only Fundamental Signals section and the fundamentals dashboard.

Owner approval: FUNDAMENTAL-SIGNALS-IMPLEMENTATION-BRIEF-20261104.md. Field shapes come from the
27-request validation of 2026-11-04 (FUNDAMENTAL-SIGNALS-FIELD-REPORT-20261104.md).

Limits, each one a test in `tests/test_sentisense_client.py`:
- one fixed HTTPS host and an allowlist of read paths; no AI generation path is on the list;
- connect and read timeouts, a total deadline for one read, and a 2 MiB body cap;
- no redirect and no retry;
- a 401, 403 or 429 raises `SentisenseStopped`, so that the caller ends the sweep;
- the key is read at call time and is sent only in one header. An error never holds a URL or the key.

Each read returns `{"payload": ..., "received_at": ...}`. `received_at` is our own receipt time. It is
not a vendor clock.
"""
from __future__ import annotations

import json
import re
import time
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote as _urlquote

import httpx

from config import get_settings

BASE_URL = "https://app.sentisense.ai"
MAX_BYTES = 2 * 1024 * 1024
TOTAL_DEADLINE_S = 30.0
STOP_STATUSES = frozenset({401, 403, 429})

_KEY_HEADER = "X-SentiSense-API-Key"
_TIMEOUT = httpx.Timeout(connect=5.0, read=20.0, write=5.0, pool=5.0)
_TICKER = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{0,11}$")
_METRICS = frozenset({"sentisense", "mentions"})
_ETF_AGGREGATES = frozenset({"analyst", "insider", "sentiment"})
_ALLOWED_PATHS = (
    re.compile(r"^/api/v1/rating/[A-Z0-9.\-]+$"),
    re.compile(r"^/api/v2/metrics/entity/[A-Z0-9.\-]+/metric/(sentisense|mentions)$"),
    re.compile(r"^/api/v1/stocks/fundamentals/history$"),
    re.compile(r"^/api/v1/analyst/[A-Z0-9.\-]+/(consensus/history|estimates)$"),
    re.compile(r"^/api/v1/calendar/earnings$"),
    re.compile(r"^/api/v1/insider/trades/[A-Z0-9.\-]+$"),
    re.compile(r"^/api/v1/institutional/quarters$"),
    re.compile(r"^/api/v1/institutional/holders/[A-Z0-9.\-]+$"),
    re.compile(r"^/api/v1/etfs/[A-Z0-9.\-]+/holdings$"),
    re.compile(r"^/api/v1/etfs/[A-Z0-9.\-]+/aggregates/(analyst|insider|sentiment)$"),
    # The fundamentals dashboard (owner decision D4, 2026-11-09; shapes measured on the box that day).
    re.compile(r"^/api/v1/stocks/[A-Z0-9.\-]+/(profile|similar|quote)$"),
    re.compile(r"^/api/v1/stocks/fundamentals/current$"),
    re.compile(r"^/api/v1/analyst/[A-Z0-9.\-]+/consensus$"),
    # Smart money and analyst actions (owner, 2026-11-09; shapes measured on the box that day).
    re.compile(r"^/api/v1/politicians/filings/[A-Z0-9.\-]+$"),
    re.compile(r"^/api/v1/insider/cluster-buys$"),
    re.compile(r"^/api/v1/analyst/[A-Z0-9.\-]+/actions$"),
    # News documents for the news vote (owner decision 2026-11-12, MAR-168; shape measured on the box that day).
    re.compile(r"^/api/v1/documents/ticker/[A-Z0-9.\-]+$"),
)


class SentisenseError(RuntimeError):
    """A read failed. `reason` is a short code. It never holds a URL or a key."""

    def __init__(self, reason: str, status: int | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.status = status


class SentisenseStopped(SentisenseError):
    """A 401, 403 or 429. The caller ends the sweep and does not retry."""


class SentisenseDisabled(SentisenseError):
    """The key is not set. No request was made."""


def _key() -> str | None:
    return getattr(get_settings(), "sentisense_api_key", None) or None


def enabled() -> bool:
    """Whether the key is set. It says nothing about the plan or about access from this host."""
    return bool(_key())


def _transport() -> httpx.BaseTransport | None:
    """The transport for one read. A test seam: production uses httpx's default."""
    return None


def _ticker(ticker: str) -> str:
    value = str(ticker or "").strip().upper()
    if not _TICKER.fullmatch(value):
        raise SentisenseError("ticker_refused")
    return _urlquote(value, safe=".-")


def _read(path: str, params: dict[str, Any]) -> dict[str, Any]:
    if not any(p.fullmatch(path) for p in _ALLOWED_PATHS):
        raise SentisenseError("path_refused")
    key = _key()
    if not key:
        raise SentisenseDisabled("not_configured")
    deadline = time.monotonic() + TOTAL_DEADLINE_S
    chunks: list[bytes] = []
    size = 0
    try:
        with httpx.Client(base_url=BASE_URL, follow_redirects=False, timeout=_TIMEOUT,
                          transport=_transport()) as http, http.stream(
                "GET", path, params=params,
                headers={_KEY_HEADER: key, "Accept": "application/json",
                         "User-Agent": "market-terminal-research/1"}) as resp:
            status = resp.status_code
            if status in STOP_STATUSES:
                raise SentisenseStopped({401: "unauthorized", 403: "forbidden", 429: "rate_limited"}[status], status)
            if 300 <= status < 400:
                raise SentisenseError("redirect_refused", status)
            if status != 200:
                raise SentisenseError("http_error", status)
            for chunk in resp.iter_bytes():
                size += len(chunk)
                if size > MAX_BYTES:
                    raise SentisenseError("body_too_large", status)
                if time.monotonic() > deadline:
                    raise SentisenseError("deadline_passed", status)
                chunks.append(chunk)
    except httpx.HTTPError:
        # `from None`: httpx's text can hold the URL.
        raise SentisenseError("provider_unreachable") from None
    try:
        payload = json.loads(b"".join(chunks).decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise SentisenseError("invalid_json") from None
    return {"payload": payload, "received_at": datetime.now(UTC).isoformat(timespec="seconds")}


def rating(ticker: str) -> dict[str, Any]:
    """The vendor composite. It is shown apart and never counts as evidence."""
    return _read(f"/api/v1/rating/{_ticker(ticker)}", {})


def metric(ticker: str, kind: str, start_ms: int, end_ms: int) -> dict[str, Any]:
    """One daily Metrics series."""
    if kind not in _METRICS:
        raise SentisenseError("path_refused")
    return _read(f"/api/v2/metrics/entity/{_ticker(ticker)}/metric/{kind}", {"startTime": start_ms, "endTime": end_ms})


def fundamentals_history(ticker: str, limit: int = 8) -> dict[str, Any]:
    """Quarterly statement rows. The vendor does not mark corrected rows."""
    return _read("/api/v1/stocks/fundamentals/history", {"ticker": _ticker(ticker), "timeframe": "quarterly", "limit": limit})


def consensus_history(ticker: str, start: str, end: str, limit: int = 180) -> dict[str, Any]:
    """Daily consensus snapshots. Each row also holds the fields of the current consensus."""
    return _read(f"/api/v1/analyst/{_ticker(ticker)}/consensus/history", {"from": start, "to": end, "limit": limit})


def estimates(ticker: str) -> dict[str, Any]:
    """Estimates and past surprises, with the vendor's surprise flag."""
    return _read(f"/api/v1/analyst/{_ticker(ticker)}/estimates", {})


def calendar_for(ticker: str, start: str, end: str) -> dict[str, Any]:
    """One stock's reported and planned earnings rows."""
    return _read("/api/v1/calendar/earnings", {"ticker": _ticker(ticker), "from": start, "to": end})


def calendar_next_week() -> dict[str, Any]:
    """All earnings rows of next week, for the count inside a fund."""
    return _read("/api/v1/calendar/earnings", {"week": "next"})


def insider_trades(ticker: str, lookback_days: int = 90) -> dict[str, Any]:
    """Form 4 rows. No vendor receipt field exists."""
    return _read(f"/api/v1/insider/trades/{_ticker(ticker)}", {"lookbackDays": lookback_days})


def institutional_quarters() -> dict[str, Any]:
    """13F quarters, with `pending` and `ownershipEligibleAt`."""
    return _read("/api/v1/institutional/quarters", {})


def holders(ticker: str, limit: int = 25) -> dict[str, Any]:
    """The holders of the vendor's selected 13F quarter."""
    return _read(f"/api/v1/institutional/holders/{_ticker(ticker)}", {"limit": limit})


def etf_holdings(ticker: str) -> dict[str, Any]:
    """A fund's basket, with its own `asOfDate` and `partial`."""
    return _read(f"/api/v1/etfs/{_ticker(ticker)}/holdings", {})


def etf_aggregate(ticker: str, kind: str) -> dict[str, Any]:
    """A holdings-weighted aggregate. `computedAt` matches the request time, so it is not a data clock."""
    if kind not in _ETF_AGGREGATES:
        raise SentisenseError("path_refused")
    params = {"lookbackDays": 90} if kind == "insider" else {}
    return _read(f"/api/v1/etfs/{_ticker(ticker)}/aggregates/{kind}", params)


def profile(ticker: str) -> dict[str, Any]:
    """Company profile: name, CEO, sector, industry, employees, market cap."""
    return _read(f"/api/v1/stocks/{_ticker(ticker)}/profile", {})


def similar(ticker: str) -> dict[str, Any]:
    """The vendor's peer list."""
    return _read(f"/api/v1/stocks/{_ticker(ticker)}/similar", {})


def quote(ticker: str) -> dict[str, Any]:
    """Aggregate quote (15-minute delayed): price, market cap, P/E, EPS TTM, 52-week range."""
    return _read(f"/api/v1/stocks/{_ticker(ticker)}/quote", {})


def fundamentals_current(ticker: str) -> dict[str, Any]:
    """Trailing-twelve-month valuation: P/E, P/S, EPS and revenue TTM, quarters included."""
    return _read("/api/v1/stocks/fundamentals/current", {"ticker": _ticker(ticker)})


def consensus(ticker: str) -> dict[str, Any]:
    """The latest analyst consensus: target band, rating counts, `updatedAt`."""
    return _read(f"/api/v1/analyst/{_ticker(ticker)}/consensus", {})


def politician_filings(ticker: str) -> dict[str, Any]:
    """Congressional trade disclosures for one stock: chamber, transaction type and date, amount band."""
    return _read(f"/api/v1/politicians/filings/{_ticker(ticker)}", {})


def cluster_buys() -> dict[str, Any]:
    """Market-wide insider cluster buys: insider count, trade count, value, first and last buy date."""
    return _read("/api/v1/insider/cluster-buys", {})


def analyst_actions(ticker: str) -> dict[str, Any]:
    """Recent analyst rating actions: date, firm, from and to grade, action type."""
    return _read(f"/api/v1/analyst/{_ticker(ticker)}/actions", {})


def news_documents(ticker: str) -> dict[str, Any]:
    """The NEWS articles of the last 24 hours for one stock, at the vendor's largest page (200).

    An article has no headline and no text. It holds `published` (epoch seconds) and one sentiment label
    for each ticker it names. `totalCount` tells whether the page holds every article.
    """
    return _read(f"/api/v1/documents/ticker/{_ticker(ticker)}", {"source": "NEWS", "hours": 24, "limit": 200})
