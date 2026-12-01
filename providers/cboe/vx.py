"""The VX (Cboe VIX futures) curve read straight from Cboe — the SAME source and price basis as the OpenBB
`cboe` route it replaces (brief 76 R-Q2; `docs/openbb-removal.md` §E.6d).

**What OpenBB's route read, traced from the pinned wheel** (`openbb-cboe==1.6.1`, sha256
`3334a3a8…e399d`, the hash `requirements.lock` pinned; AGPL-3.0, so this module is written against
Cboe's endpoints and copies none of its code):

* the CURRENT curve: Cboe's delayed-quote JSON for the index symbols `UZF … UZZ` (one per calendar
  month; `UZ` + the futures month code), field `current_price` — Cboe's 4 PM Eastern level for that
  month's VX contract. Endpoint `cdn.cboe.com/api/global/delayed_quotes/quotes/_UZ<code>.json`;
* a PRIOR date's curve: the same symbols' daily history, field `close`, endpoint
  `…/delayed_quotes/charts/historical/_UZ<code>.json`, at the latest session on or before the date.

Those two fields are kept exactly: the price basis does not change.

**Which contracts — the owner's decision of 2026-10-28, replacing OpenBB's rule.** OpenBB took the
current month until its third Wednesday, then the next, and always nine months, and never compared
dates. A month that is not listed yet still answers with the FROZEN level of the contract that expired
a year earlier (`UZQ` read 2026-10-28: 15.9, last traded 2026-08-18), so OpenBB priced the back month
from a dead contract on 37–59 sessions a year and flipped the VIX structure, almost always to a false
backwardation, on 11–35 of them (Cboe's own histories, 2021-01 → 2026-10, replayed; §E.6d). Now:

* the front is the first contract NOT YET EXPIRED: CFE's rule, the Wednesday 30 days before the third
  Friday of the following month; on its expiry day a contract is already off the curve. No holiday
  calendar: a holiday-moved expiry is caught by the front's level missing, which refuses;
* the curve is the run of consecutive months, from that front, whose level is from the curve's session
  — the deepest LISTED month, at most `DEPTH`. The run must hold at least `MIN_DEPTH` months (the
  listed depth measured 8 or 9 on every complete session); a level after a gap refuses;
* the session is the newest level's, and the front is chosen from THAT date, never the wall clock — the
  same rule for a current and a dated read.

**Every other case is a refusal, never a substitute or a shorter curve** (`CboeVxUnavailable.kind`):
`transport` · `http` · `malformed` · `missing_tenor` (a front without a level for the session, a gap,
or fewer than `MIN_DEPTH` listed months) · `invalid_price` (missing, zero, negative, non-finite) ·
`stale` (a session older than `STALE_AFTER_DAYS`) · `no_session` (nothing on or before a prior date; OpenBB took the nearest LATER one). Standard
library only; the opener is injected for tests. There is no fallback to spot VIX, an ETF, a
front-month series or another source.

**Permission: UNRESOLVED, not granted** (owner, 2026-10-29: no written grant). Cboe's website terms
allow one personal non-commercial copy and ask for prior written consent for electronic storage or a
derivative work. The owner uses this terminal privately. The configured route stays; the repository
holds no consent, no session contacts Cboe or sends it a request, and no session asks the owner about
it repeatedly (§E.6d). No customer redistribution.
If the permission changes, the owner decides — nothing here switches to `none` by itself.
"""
from __future__ import annotations

import calendar
import json
import math
import urllib.error
import urllib.request
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from typing import Any

_QUOTE_URL = "https://cdn.cboe.com/api/global/delayed_quotes/quotes/_{symbol}.json"
_HISTORY_URL = "https://cdn.cboe.com/api/global/delayed_quotes/charts/historical/_{symbol}.json"
_UA = "market-terminal/1.0"
_TIMEOUT_S = 5.0

MONTH_CODES = "FGHJKMNQUVXZ"
DEPTH = 9
MIN_DEPTH = 8
ROUTE = "cboe delayed_quotes _UZ<month> (4 PM ET levels)"
PRICE_BASIS = "Cboe VX 4 PM ET level (delayed quote)"
#: The curve's session may be at most this many calendar days before the day asked about (a long
#: weekend plus a holiday); older is `stale`, never served.
STALE_AFTER_DAYS = 5

Opener = Callable[..., Any]


class CboeVxUnavailable(RuntimeError):
    def __init__(self, kind: str, detail: str) -> None:
        super().__init__(f"{kind}: {detail}")
        self.kind = kind
        self.detail = detail


def symbol_for(month: int) -> str:
    return "UZ" + MONTH_CODES[month - 1]


def _next(year: int, month: int) -> tuple[int, int]:
    return (year + 1, 1) if month == 12 else (year, month + 1)


def expiry(year: int, month: int) -> date:
    """CFE's final settlement date for the VX contract of (year, month), without holiday moves: the
    Wednesday 30 days before the third Friday of the following month."""
    ny, nm = _next(year, month)
    fridays = [week[calendar.FRIDAY] for week in calendar.monthcalendar(ny, nm) if week[calendar.FRIDAY]]
    return date(ny, nm, fridays[2]) - timedelta(days=30)


def curve_months(day: date) -> list[tuple[int, int]]:
    """The `DEPTH` (year, month) candidates for `day`, front first: the first contract not expired."""
    year, month = day.year, day.month
    while expiry(year, month) <= day:
        year, month = _next(year, month)
    out = []
    for _ in range(DEPTH):
        out.append((year, month))
        year, month = _next(year, month)
    return out


def _get(url: str, opener: Opener) -> Any:
    req = urllib.request.Request(url, headers={"User-Agent": _UA, "Accept": "application/json"})
    try:
        with opener(req, timeout=_TIMEOUT_S) as resp:  # noqa: S310 — fixed https base
            body = resp.read()
    except urllib.error.HTTPError as exc:
        raise CboeVxUnavailable("http", f"Cboe answered HTTP {exc.code}") from None
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise CboeVxUnavailable("transport", f"Cboe unreachable ({type(exc).__name__})") from None
    try:
        return json.loads(body)
    except ValueError:
        raise CboeVxUnavailable("malformed", "Cboe answer was not JSON") from None


def _get_all(urls: list[str], opener: Opener) -> list[Any]:
    """Every URL at once, answers in order (one request each — 9 or 12 in sequence took 11–17 s,
    measured 2026-10-28; OpenBB's route fetched them concurrently too). The first refusal wins."""
    with ThreadPoolExecutor(max_workers=len(urls)) as pool:
        return list(pool.map(lambda url: _get(url, opener), urls))


def _price(raw: Any, symbol: str) -> float:
    try:
        value = float(raw)
    except (TypeError, ValueError):
        value = math.nan
    if not math.isfinite(value) or value <= 0:
        raise CboeVxUnavailable("invalid_price", f"{symbol} level is missing or not a positive number")
    return value


def _check_age(session: date, day: date) -> None:
    if session > day + timedelta(days=1):
        raise CboeVxUnavailable("malformed", f"session {session} is after {day}")
    if (day - session).days > STALE_AFTER_DAYS:
        raise CboeVxUnavailable("stale", f"newest session {session} is more than "
                                         f"{STALE_AFTER_DAYS} days before {day}")


def _build(months: list[tuple[int, int]], levels: dict[str, tuple[date, Any]], session: date,
           fetched_at: str) -> list[dict]:
    """The listed run from the front: each month's level must be from `session`; the run ends at the first
    month that is not, and no later month may be from `session` again."""
    run, ended = [], None
    for year, month in months:
        symbol = symbol_for(month)
        level_session, raw = levels.get(symbol, (None, None))
        if level_session == session and ended is None:
            run.append((year, month, _price(raw, symbol)))
        elif level_session == session:
            raise CboeVxUnavailable("missing_tenor", f"{ended} has no level for {session} but {symbol} does")
        elif ended is None:
            ended = symbol
    if not run:
        raise CboeVxUnavailable("missing_tenor", f"front month {symbol_for(months[0][1])} has no level "
                                                 f"for {session}")
    if len(run) < MIN_DEPTH:
        raise CboeVxUnavailable("missing_tenor", f"only {len(run)} listed months for {session} "
                                                 f"(need {MIN_DEPTH}); stops before {ended}")
    return [{"expiration": f"{y:04d}-{m:02d}", "price": p, "symbol": symbol_for(m),
             "trading_date": session.isoformat(), "price_basis": PRICE_BASIS, "route": ROUTE,
             "fetched_at": fetched_at} for y, m, p in run]


def current_curve(*, today: date | None = None, opener: Opener = urllib.request.urlopen,
                  now: datetime | None = None) -> list[dict]:
    """The curve from the delayed quotes, one session, front first.

    All twelve month symbols are read and the contracts are chosen from the newest SESSION, never from the
    wall clock: the clock's date is not Cboe's session after 8 PM Eastern, nor on an expiry day before the
    4 PM refresh, and choosing from it would drop the expiring month from the session that still holds it.
    So a current read and a dated read of the same session build the same curve."""
    now = now or datetime.now(UTC)
    today = today or now.date()
    levels: dict[str, tuple[date, Any]] = {}
    symbols = [symbol_for(month) for month in range(1, 13)]
    payloads = _get_all([_QUOTE_URL.format(symbol=symbol) for symbol in symbols], opener)
    for symbol, payload in zip(symbols, payloads, strict=True):
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict) or str(data.get("symbol", "")).lstrip("^") != symbol:
            raise CboeVxUnavailable("malformed", f"{symbol} quote has no matching data block")
        try:
            session = datetime.fromisoformat(str(data.get("last_trade_time"))).date()
        except ValueError:
            raise CboeVxUnavailable("malformed", f"{symbol} quote has no readable time") from None
        levels[symbol] = (session, data.get("current_price"))
    session = max(s for s, _raw in levels.values())
    _check_age(session, today)
    return _build(curve_months(session), levels, session, now.isoformat())


def curve_on(day: date, *, today: date | None = None, opener: Opener = urllib.request.urlopen,
             now: datetime | None = None) -> list[dict]:
    """The curve at the latest session on or before `day`, from the daily histories.

    `day` on or after today is the current curve, as in OpenBB's route."""
    now = now or datetime.now(UTC)
    today = today or now.date()
    if day >= today:
        return current_curve(today=today, opener=opener, now=now)
    closes: dict[str, dict[date, Any]] = {}
    symbols = [symbol_for(month) for month in range(1, 13)]
    payloads = _get_all([_HISTORY_URL.format(symbol=symbol) for symbol in symbols], opener)
    for symbol, payload in zip(symbols, payloads, strict=True):
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, list):
            raise CboeVxUnavailable("malformed", f"{symbol} history has no data list")
        series: dict[date, Any] = {}
        for row in data:
            try:
                series[date.fromisoformat(str(row["date"]))] = row.get("close")
            except (KeyError, TypeError, ValueError, AttributeError):
                raise CboeVxUnavailable("malformed", f"{symbol} history row is unreadable") from None
        closes[symbol] = series
    on_or_before = [d for series in closes.values() for d in series if d <= day]
    if not on_or_before:
        raise CboeVxUnavailable("no_session", f"no session on or before {day}")
    session = max(on_or_before)
    _check_age(session, day)
    levels = {s: (session, c[session]) for s, c in closes.items() if session in c}
    return _build(curve_months(session), levels, session, now.isoformat())
