"""Alpaca market data — the read-only REST half of the Alpaca adapter (owner decision 2026-10-28, "Alpaca first").

`data.alpaca.markets` serves US stocks/ETFs, US options, crypto, news and a stock screener; it has NO
forex and NO futures (Alpaca's docs, read 2026-10-28). This module only GETs; it never reaches the
Trading API's order endpoints, and the account read lives with the execution layer's broker adapter.

Credentials — the owner's choice of 2026-10-28 ("Paper key for data + orders"): the PAPER account's
key pair (`alpaca_api_key` / `alpaca_api_secret`) authenticates market data; Alpaca's Basic market-data
plan is the default for paper and live accounts. A live key is never read here: a key that is not a paper
key (Alpaca prints `PK…` for paper, `AK…` for live) is refused before any request.

Vendor facts this module relies on — Alpaca's docs, read 2026-10-28 (every path below re-read that day);
documented, NOT observed on this account (the probe in `providers/alpaca/probe.py` measures them):
  * auth headers `APCA-API-KEY-ID` / `APCA-API-SECRET-KEY`; host `https://data.alpaca.markets`;
  * Basic: stocks real-time from IEX only, historical SIP except the latest 15 minutes, 200 requests/min,
    30 stock WebSocket symbols; options on the "indicative" feed (OPRA needs Algo Trader Plus);
  * news `GET /v1beta1/news` (articles carry `source`, e.g. `fiscal.ai` on the proxy ETFs; `symbols` tags stocks and crypto);
    read 2026-11-25 at https://docs.alpaca.markets/reference/news-3: query `symbols` (comma list), `start`,
    `end` (RFC-3339 or YYYY-MM-DD, inclusive), `limit` 1 to 50, `sort` asc | desc (by updated date),
    `include_content`, `exclude_contentless`, `page_token`; the answer is `news` (articles with `id`,
    `headline`, `summary`, `author`, `created_at`, `updated_at`, `url`, `images`, `symbols`, `source`) and
    `next_page_token`. The page names no plan quota and no history depth for Basic;
  * screener `GET /v1beta1/screener/stocks/most-actives` (`by`, `top` <= 100) and
    `GET /v1beta1/screener/stocks/movers` (`top` <= 50; `gainers` / `losers`; stock movers show the
    previous session's until the open);
  * options `GET /v1beta1/options/snapshots/{underlying}` (`feed` `indicative` | `opra`): latest trade and
    quote, Black-Scholes greeks and implied volatility — the published schema carries NO open interest;
  * crypto `GET /v1beta3/crypto/{loc}/bars|latest/orderbooks`, `loc` `us` = Alpaca US, `us-1` = Kraken US,
    `eu-1` = Kraken EU — three DIFFERENT venues, never one series (`docs/defects.md` §7 item 55);
  * stock bars `GET /v2/stocks/{symbol}/bars` (`timeframe` e.g. `1Hour` / `4Hour`, `feed` `sip` | `iex`,
    `adjustment` `raw` | `split` | `dividend` | `all`, `limit` <= 10000, `sort`, `page_token`): `t` is the
    bar's start in UTC, and bars include pre-market and after-hours trades.

Errors leave as `AlpacaDataError` with a fixed text: the HTTP status and a hint, never a URL, a key or a
payload.
"""

from __future__ import annotations

import math
from datetime import date
from typing import Any
from urllib.parse import quote

from config import get_settings

DATA_BASE = "https://data.alpaca.markets"
_TIMEOUT = 20.0
_UA = "market-terminal/1.0"

#: Days of span one bar page is assumed to cover, at least. Box read 2026-10-31 (AAPL, 4Hour, SIP, 150 days):
#: 9 pages of 42 to 49 bars, though `limit` was 10000. Each page covered 12 to 20 days. This floor is about half.
_MIN_DAYS_PER_PAGE = 7

#: HTTP status → what the operator should DO about it (never the vendor's body).
_STATUS_HINT = {
    401: "credentials rejected — check the paper key/secret pair",
    403: "credentials accepted but this plan is not entitled to this data",
    404: "no such data endpoint",
    422: "the request was refused as invalid",
    429: "rate-limited by Alpaca — retry shortly",
}


class AlpacaDataError(RuntimeError):
    """A market-data read that failed; `status` is the HTTP status (None for a transport error)."""

    #: The text is fixed here (a status and a hint, never a URL, key or payload), so it is the surface note.
    user_facing = True

    def __init__(self, text: str, status: int | None = None) -> None:
        super().__init__(text)
        self.status = status


def configured() -> bool:
    s = get_settings()
    return bool(s.alpaca_api_key and s.alpaca_api_secret)


def paper_key() -> bool:
    """Whether the configured key is a PAPER key — the only one data code may send (owner, 2026-10-28)."""
    return (get_settings().alpaca_api_key or "").startswith("PK")


def get(path: str, params: dict[str, Any] | None = None) -> dict:
    """One authenticated GET against the data host → the decoded JSON object."""
    import httpx

    s = get_settings()
    if not configured():
        raise AlpacaDataError("Alpaca paper key/secret not set")
    if not paper_key():
        raise AlpacaDataError("Alpaca market data takes the PAPER key (PK…) only — a live key is never sent")
    headers = {"APCA-API-KEY-ID": s.alpaca_api_key or "", "APCA-API-SECRET-KEY": s.alpaca_api_secret or "",
               "User-Agent": _UA, "Accept": "application/json"}
    try:
        r = httpx.get(f"{DATA_BASE}{path}", headers=headers, params=params or {}, timeout=_TIMEOUT)
    except Exception as exc:  # noqa: BLE001 — the class only, never the transport text (it can carry the URL)
        raise AlpacaDataError(f"Alpaca data {type(exc).__name__}") from None
    if r.status_code != 200:
        hint = _STATUS_HINT.get(r.status_code)
        raise AlpacaDataError(f"Alpaca data HTTP {r.status_code}" + (f" — {hint}" if hint else ""),
                              status=r.status_code)
    try:
        body = r.json()
    except ValueError:
        raise AlpacaDataError("Alpaca data answer is not JSON", status=200) from None
    if not isinstance(body, dict):
        raise AlpacaDataError("Alpaca data answer is not an object", status=200)
    return body


def stock_bars(symbol: str, timeframe: str, *, start: str, end: str, feed: str = "sip",
               adjustment: str = "split") -> tuple[str | None, list]:
    """Every page of `GET /v2/stocks/{symbol}/bars`, oldest first → (the symbol the answer names, raw bars).

    A series longer than `_page_cap` pages raises: ending early would drop the NEWEST bars."""
    params: dict[str, Any] = {"timeframe": timeframe, "start": start, "end": end, "feed": feed,
                              "adjustment": adjustment, "limit": 10000, "sort": "asc"}
    named: str | None = None
    bars: list = []
    cap = _page_cap(start, end)
    for _ in range(cap):
        body = get(f"/v2/stocks/{quote(symbol, safe='')}/bars", params)
        named = body.get("symbol") or named
        page = body.get("bars") or []
        if not isinstance(page, list):
            raise AlpacaDataError("Alpaca data bars are not a list", status=200)
        bars.extend(page)
        token = body.get("next_page_token")
        if not token:
            return named, bars
        params = {**params, "page_token": token}
    raise AlpacaDataError(f"Alpaca data page cap ({cap}) reached")


def _page_cap(start: str, end: str) -> int:
    """Pages a bar read from `start` to `end` may follow: one per `_MIN_DAYS_PER_PAGE` days of span, plus 2."""
    days = (date.fromisoformat(end[:10]) - date.fromisoformat(start[:10])).days
    return math.ceil(max(days, 1) / _MIN_DAYS_PER_PAGE) + 2


def screener_movers(top: int) -> dict:
    """`GET /v1beta1/screener/stocks/movers` (`top` 1 to 50) → the raw answer: `gainers`, `losers`,
    `last_updated`, `market_type`. Box read 2026-11-23: HTTP 200 with those four keys."""
    return get("/v1beta1/screener/stocks/movers", {"top": int(top)})


def screener_most_actives(top: int, by: str = "volume") -> dict:
    """`GET /v1beta1/screener/stocks/most-actives` (`top` 1 to 100, `by` volume | trades) → the raw
    answer: `most_actives` and `last_updated`. Documented, not observed on this account."""
    return get("/v1beta1/screener/stocks/most-actives", {"top": int(top), "by": by})


#: The most pages one news read follows. A read that needs more raises: ending early would drop articles.
_NEWS_PAGE_CAP = 10


def news(symbols: list[str], *, start: str, end: str | None = None) -> list[dict]:
    """Every article of `GET /v1beta1/news` for `symbols` from `start`, oldest first by update time, as
    Alpaca sends them, without the article body (`include_content=false`). Pages of 50 follow
    `next_page_token`. More than `_NEWS_PAGE_CAP` pages raises. Documented 2026-11-25
    (docs.alpaca.markets/reference/news-3), not observed on this account until the first box read."""
    params: dict[str, Any] = {"symbols": ",".join(symbols), "start": start, "limit": 50, "sort": "asc",
                              "include_content": "false"}
    if end:
        params["end"] = end
    out: list[dict] = []
    for _ in range(_NEWS_PAGE_CAP):
        body = get("/v1beta1/news", params)
        page = body.get("news") or []
        if not isinstance(page, list):
            raise AlpacaDataError("Alpaca data news is not a list", status=200)
        out.extend(a for a in page if isinstance(a, dict))
        token = body.get("next_page_token")
        if not token:
            return out
        params = {**params, "page_token": token}
    raise AlpacaDataError(f"Alpaca data news page cap ({_NEWS_PAGE_CAP}) reached")
