"""Equity / ETF price history over our own Twelve Data client — no OpenBB and no Yahoo.

🔑 **SLICE 2 OF THE DATA-LAYER OWNERSHIP MIGRATION** (`docs/openbb-removal.md` §C.4). The three
fetchers in `dataservices/market.py` that still went through OpenBB's EOD chain — `equity_history`,
`etf_history`, and the index leg of `proxy_history` — and the sector-ETF read in
`dataservices/screener.py` all come here. It is one adapter because it is one provider route with one
contract, and four copies of "what counts as a usable bar" is how the copies drift.

**What this module owns, and why each piece exists:**

* **Capability, declared.** `CAPABILITY` says what this route serves — which intervals, which
  adjustment, which clock. An interval it does not serve is refused BEFORE any request, as
  `unsupported_interval`, instead of asking the provider for a path that does not exist.
* **Three negatives that never collapse** (`docs/openbb-removal.md` §D.3). A read ends in exactly
  one of: rows (a successful observation); `[]` (the provider answered with no bars); or
  `HistoryUnavailable` carrying a `kind` — `not_configured`, `credentials_rejected`,
  `entitlement`, `rate_limited`, `timeout`, `provider_error`, `refused`, `malformed`,
  `unsupported_interval`, `interval_mismatch`. The layer contract upstream is unchanged:
  consumers already treat an exception as "degraded, say why" and `[]` as "no data", and the
  `market.py` circuit breaker counts both.
* **Validation, not trust.** A 200 is not a usable series. Each row needs a parseable timestamp
  and a finite positive close; open/high/low/volume are finite numbers or None — never a string, a
  NaN or a zero standing in for "missing". Duplicate timestamps keep the last one; rows before the
  requested start are dropped; the result is oldest → newest, because consumers read `[-1]` as
  latest. A non-empty payload with NO usable row is `malformed`, not `[]`.
* **The interval that came back is the interval that was asked for** — checked on the returned
  timestamps, not assumed from the request (`interval_mismatch`).
* **Diagnostics.** One structured log line per read: route, symbol, interval, outcome, rows kept
  and dropped, last bar, its age in days, duration. No URL, no key — the typed client strips both.

**One daily provider: Twelve Data (MAR-190 group 2, owner decision 2026-11-15).** The daily
`equity_history` / `etf_history` routes read Twelve Data only. The selector `equity_history_provider` was
removed. Its box value was `twelvedata`. The sector-ETF sweep (`screener.etf_history`) reads the same daily
route, one credit per ETF. The cash-index leg (`proxy_history` with a `^` symbol) has no source and raises
the typed `provider_retired` before any request. Never a fallback: a refusal stays a refusal.

**Stock and ETF intraday bars: Twelve Data only (MAR-214, owner order 2026-11-23).** The intervals are 1m, 5m,
15m, 30m, 1h and 4h. The bars are Twelve Data's regular-session bars, New York local starts. The 1h read was
checked on the box 2026-10-31 (AAPL, start aligned to 09:30). The 1m, 5m, 15m and 30m reads were not measured.
The history depth per interval and the delay of US equity bars on this plan were not measured. The answer's
`meta` proves the instrument and the interval. The bars are split-adjusted. A bar that closes less than 16
minutes before now is still forming, so it is dropped. A caller gets these bars only when it passes the source
(`memo_kwargs`): the entry plan's bar read (`services/entry._bars_for`) and `market.equity_intraday`.
Every other intraday route and caller stays `provider_retired`: Killzone, `market.futures_history` (no ETF
stand-in since MAR-119) and the deep signal evaluation.

⚠️ **WHAT IS NOT DONE HERE, ON PURPOSE.** No second provider WITHIN a read. The OpenBB chain it replaces was
`EOD_PROVIDERS` (retired). The owner's 2026-09-16 decision is that a missing entitlement is an
explicit unavailable state, never a silent substitute. **Freshness is REPORTED, not enforced:** a stale
last bar is logged with its age and passed on, because what "too old" means is the consumer's call
(`services/entry.py` already flags a days-old plan) and deciding it here would change signals.
"""

from __future__ import annotations

import logging
import math
import threading
import time
from collections import Counter
from datetime import date, datetime, timedelta
from itertools import pairwise
from typing import Any

from marketdata import provider_state
from providers.coinbase import client as coinbase
from providers.twelvedata import client as twelvedata

_log = logging.getLogger(__name__)

#: What this route serves. Read by tests and meant for the capability registry that replaces
#: `obb.coverage.commands` (`docs/openbb-removal.md` §D.6); nothing here infers it at runtime.
CAPABILITY: dict[str, Any] = {
    "provider": "twelvedata",
    # Twelve Data `time_series` 1day, `adjust=splits` (documented default, sent explicitly), exchange-local
    # session dates, identity proven by the answer's `meta`. Box read 2026-10-22 (AAPL): Grow plan,
    # 55 credits/min, no daily cap; 1 credit/request.
    "routes": {
        "daily": "time_series 1day adjust=splits",
        # The intraday source of the entry plan and of `market.equity_intraday` (MAR-214).
        "intraday": "1min|5min|15min|30min|1h|4h: time_series adjust=splits",
    },
    "assets": ("equity", "etf"),
    "adjustment": "split-adjusted, not dividend-adjusted (adjust=splits, provider-documented)",
    "clock": "daily bars: exchange trading date (completed New York sessions only)",
    "entitlement": "per-symbol on the Twelve Data plan — a configured key proves nothing",
}

#: Daily aliases callers already pass.
_DAILY = frozenset({"1d", "1day", "daily", "d"})

#: Intraday interval as callers spell it → (Twelve Data's interval name, bar length in minutes).
_INTRADAY: dict[str, tuple[str, int]] = {
    "1m": ("1min", 1), "1min": ("1min", 1),
    "5m": ("5min", 5), "5min": ("5min", 5),
    "15m": ("15min", 15), "15min": ("15min", 15),
    "30m": ("30min", 30), "30min": ("30min", 30),
    "1h": ("1h", 60), "1hour": ("1h", 60), "60m": ("1h", 60),
    "4h": ("4h", 240), "4hour": ("4h", 240),
}

def served_intervals() -> list[str]:
    """Every interval spelling this route serves — for `/doctor` and the consumer-interval test."""
    return sorted(_DAILY)


#: A daily read with no explicit start asks for this much. The OpenBB default window cannot be
#: read from this environment (the package is not installed here), so rather than inherit the
#: provider's unbounded default this is explicit: the two callers that pass no start
#: (`proxy_history`'s ETF branch and `entry_monitor`'s latest-close read) need a few weeks at most.
DEFAULT_LOOKBACK_DAYS = 365

#: A daily series whose closest two bars are further apart than this is not a daily series.
_MAX_DAILY_MIN_GAP_DAYS = 4


class HistoryUnavailable(RuntimeError):
    """A price-history read that could not be served, and WHY, as a machine-readable `kind`.

    The message is a short human reason: never a URL, a key or a raw payload.
    """

    def __init__(self, kind: str, symbol: str, detail: str) -> None:
        super().__init__(f"{symbol}: {kind} — {detail}")
        self.kind = kind
        self.symbol = symbol
        self.detail = detail


# --------------------------------------------------------------------------------------------- #
# Classification
# --------------------------------------------------------------------------------------------- #

def _classify_answer(name: str, status: int | None, transport: str) -> tuple[str, str]:
    """A provider's status / transport → (kind, reason). One table for every owned client, so two
    clients cannot drift into two meanings of "entitlement"."""
    if status == 401:
        return "credentials_rejected", f"HTTP 401 — the {name} key was rejected"
    if status in (402, 403):
        return "entitlement", f"HTTP {status} — this {name} plan does not serve this read"
    if status == 429:
        return "rate_limited", f"HTTP 429 — {name} rate limit"
    if "Timeout" in transport:
        return "timeout", f"{transport} — the provider did not answer in time"
    if status is not None:
        return "provider_error", f"HTTP {status}"
    return "provider_error", (transport or "request failed")


def _classify(exc: BaseException) -> tuple[str, str]:
    """Provider exception → (kind, short sanitized reason)."""
    from dataservices.fetch import FetchTimeout  # noqa: PLC0415

    if isinstance(exc, twelvedata.TwelveDataDisabled):
        return "not_configured", "no Twelve Data key is configured"
    if isinstance(exc, FetchTimeout):
        return "timeout", "the provider did not answer in time"
    if isinstance(exc, twelvedata.TwelveDataError):
        status = getattr(exc, "status", None)
        if status in (400, 404):   # Twelve Data's "symbol / interval not found" envelope codes
            return "refused", f"HTTP {status} — Twelve Data does not serve this symbol or interval"
        if getattr(exc, "transport", None) == "malformed":
            return "malformed", "Twelve Data answered without usable bars"
        if getattr(exc, "transport", None) == "local_budget":
            return "rate_limited", ("the terminal's own per-minute Twelve Data budget for equity reads "
                                    "is spent — no request was made")
        return _classify_answer("Twelve Data", status, getattr(exc, "transport", None) or "")
    if isinstance(exc, coinbase.CoinbaseError):
        if getattr(exc, "transport", None) == "malformed":
            return "malformed", "Coinbase Exchange answered without usable bars"
        return _classify_answer("Coinbase Exchange", getattr(exc, "status", None),
                                getattr(exc, "transport", None) or "")
    return "provider_error", type(exc).__name__


# --------------------------------------------------------------------------------------------- #
# Validation
# --------------------------------------------------------------------------------------------- #

def _num(value: Any) -> float | None:
    """A finite number, or None. Booleans are not prices."""
    if value is None or isinstance(value, bool):
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _daily_key(raw: Any) -> str | None:
    """`YYYY-MM-DD` from a daily bar's date, or None when it does not parse."""
    s = str(raw or "").strip()
    try:
        return date.fromisoformat(s[:10]).isoformat()
    except ValueError:
        return None


def _intraday_key(raw: Any) -> str | None:
    """`YYYY-MM-DD HH:MM:SS` from an intraday bar, or None when it carries no time of day."""
    s = str(raw or "").strip().replace("T", " ")
    try:
        return datetime.strptime(s[:19], "%Y-%m-%d %H:%M:%S").strftime("%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None


def normalize(payload: Any, symbol: str, *, intraday: bool, start: str | None) -> tuple[list[dict], dict]:
    """Validate a provider payload into `{date, open, high, low, close, volume}` rows.

    Returns `(rows, stats)`. Raises `HistoryUnavailable` for a payload that is not a bar list
    (`refused` for an error object,`malformed` otherwise) or a non-empty list
    with no usable bar.
    """
    if isinstance(payload, dict):
        if any(k.lower().startswith("error") for k in payload):
            raise HistoryUnavailable("refused", symbol, "the provider returned an error object")
        raise HistoryUnavailable("malformed", symbol, "expected a list of bars, got an object")
    if not isinstance(payload, list):
        raise HistoryUnavailable("malformed", symbol,
                                 f"expected a list of bars, got {type(payload).__name__}")

    today = date.today()
    by_key: dict[str, dict] = {}
    dropped = before_start = 0
    for row in payload:
        if not isinstance(row, dict):
            dropped += 1
            continue
        key = (_intraday_key if intraday else _daily_key)(row.get("date"))
        close = _num(row.get("close"))
        if key is None or close is None or close <= 0:
            dropped += 1
            continue
        if date.fromisoformat(key[:10]) > today + timedelta(days=1):
            dropped += 1            # a bar from the future is a wrong row, not an early one
            continue
        if start and key[:10] < start:
            before_start += 1
            continue
        volume = _num(row.get("volume"))
        by_key[key] = {
            "date": key,
            "open": _num(row.get("open")),
            "high": _num(row.get("high")),
            "low": _num(row.get("low")),
            "close": close,
            "volume": volume if volume is None or volume >= 0 else None,
        }

    rows = [by_key[k] for k in sorted(by_key)]
    stats = {"received": len(payload), "dropped": dropped, "before_start": before_start,
             "duplicates": len(payload) - dropped - before_start - len(rows)}
    if payload and not rows and before_start == 0:
        raise HistoryUnavailable("malformed", symbol,
                                 f"{len(payload)} rows received, none with a date and a close")
    return rows, stats


def _check_interval(rows: list[dict], symbol: str, interval: str, minutes: int | None) -> None:
    """Refuse a series whose spacing contradicts the interval that was requested."""
    if minutes is None:
        days = [date.fromisoformat(r["date"]) for r in rows]
        gaps = [(b - a).days for a, b in pairwise(days)]
        if len(gaps) >= 4 and min(gaps) > _MAX_DAILY_MIN_GAP_DAYS:
            raise HistoryUnavailable("interval_mismatch", symbol,
                                     f"asked for daily bars, closest two are {min(gaps)} days apart")
        return
    stamps = [datetime.strptime(r["date"], "%Y-%m-%d %H:%M:%S") for r in rows]
    same_day = [int((b - a).total_seconds() // 60) for a, b in pairwise(stamps)
                if a.date() == b.date() and b > a]
    if len(same_day) < 2:
        return                                  # too few bars in one session to judge spacing
    modal = Counter(same_day).most_common(1)[0][0]
    if modal != minutes:
        raise HistoryUnavailable("interval_mismatch", symbol,
                                 f"asked for {interval} bars, the series is spaced {modal} minutes")


def freshness(rows: list[dict]) -> dict:
    """The last bar and its age in calendar days — REPORTED, never enforced here."""
    if not rows:
        return {"last": None, "age_days": None}
    last = str(rows[-1]["date"])
    return {"last": last, "age_days": (date.today() - date.fromisoformat(last[:10])).days}


# --------------------------------------------------------------------------------------------- #
# The read
# --------------------------------------------------------------------------------------------- #

#: What real provider reads have OBSERVED since this process started — the only evidence `/doctor`
#: may use for entitlement, connectivity and freshness. A configured key is not evidence of any of
#: them. In-process on purpose: nothing here makes a request of its own.
_OBSERVED: dict[str, dict] = {}
_OBSERVED_LOCK = threading.Lock()

#: Outcomes that mean the provider ANSWERED (so it was reachable), whatever it answered.
_ANSWERED = frozenset({"ok", "empty", "entitlement", "credentials_rejected", "refused",
                       "malformed", "interval_mismatch"})


def _observe(route: str, symbol: str, interval: str, outcome: str, fields: dict) -> None:
    if outcome in ("unsupported_interval", provider_state.RETIRED):
        return                                  # refused before any request: observes nothing
    entry = {"at": datetime.now().astimezone().isoformat(timespec="seconds"), "route": route,
             "symbol": symbol, "interval": interval, "outcome": outcome,
             "last": fields.get("last"), "age_days": fields.get("age_days")}
    with _OBSERVED_LOCK:
        _OBSERVED["latest"] = entry
        if outcome == "ok":
            _OBSERVED["latest_ok"] = entry
            if interval in _DAILY:
                _OBSERVED["latest_ok_daily"] = entry
        if outcome in ("entitlement", "credentials_rejected"):
            _OBSERVED["latest_refusal"] = entry


def observations() -> dict[str, dict]:
    """A copy of what real reads observed since process start (keys may be absent)."""
    with _OBSERVED_LOCK:
        return {k: dict(v) for k, v in _OBSERVED.items()}


def reset_observations() -> None:
    with _OBSERVED_LOCK:
        _OBSERVED.clear()


def _diag(route: str, symbol: str, interval: str, started: float, outcome: str, *,
          source: str = "twelvedata", **fields: Any) -> None:
    ms = round((time.monotonic() - started) * 1000)
    extra = " ".join(f"{k}={v}" for k, v in fields.items())
    _log.info("price_history route=%s symbol=%s interval=%s source=%s outcome=%s ms=%s %s",
              route, symbol, interval, source, outcome, ms, extra)
    _observe(route, symbol, interval, outcome, fields)


# --------------------------------------------------------------------------------------------- #
# The daily equity/ETF provider — one per deployment, never a chain
# --------------------------------------------------------------------------------------------- #

#: The one daily equity/ETF provider (MAR-190 group 2: the selector was removed).
DAILY_PROVIDER = "twelvedata"

#: The routes the Twelve Data equity reads serve: the two history fetchers, the sector-ETF sweep and the
#: intraday read. The index leg (`proxy_history` with a `^` symbol) is not one of them.
_SWITCHABLE_ROUTES = frozenset({"equity_history", "etf_history", "screener.etf_history", "equity_intraday"})

#: A New York session's daily bar is complete after the 16:00 close, with a margin for the
#: provider's final print; before then a bar dated today is still forming and is not served.
_SESSION_COMPLETE_ET = (16, 15)
_NEW_YORK = "America/New_York"


def key_present(settings: Any) -> bool:
    """Whether the daily provider's key is set in `settings` — presence only, asked of the adapter so no
    service or data service reads a streaming provider's key (`tests/test_provider_io_layering.py`).
    `/doctor` asks this."""
    return twelvedata.key_present(settings)


def daily_provider() -> str:
    """The daily equity/ETF provider. One provider, no selector (MAR-190 group 2)."""
    return DAILY_PROVIDER


def _new_york_now() -> datetime:
    from zoneinfo import ZoneInfo  # noqa: PLC0415

    return datetime.now(ZoneInfo(_NEW_YORK))


def _twelvedata_daily(symbol: str, start: str) -> tuple[list[dict], dict]:
    return twelvedata.equity_daily(symbol, start_date=start)


def _drop_forming(rows: list[dict]) -> tuple[list[dict], int]:
    """Rows without today's New York bar while that session can still be trading."""
    now = _new_york_now()
    if (now.hour, now.minute) >= _SESSION_COMPLETE_ET:
        return rows, 0
    today = now.date().isoformat()
    kept = [r for r in rows if str(r["date"])[:10] != today]
    return kept, len(rows) - len(kept)


def fetch(symbol: str, *, start_date: str | None = None, interval: str = "1d",
          route: str = "equity_history", source: str | None = None) -> list[dict]:
    """Validated OHLCV for an equity, ETF or cash index — the instrument asked for, no other.

    `route` names the consumer-facing fetcher for diagnostics only. `source` is the intraday source the
    caller keyed its memo on (`memo_kwargs`). Without it, an intraday read stays `provider_retired`: an
    unkeyed memo could mix sources, and Killzone compares exchange-local hours. Raises
    `HistoryUnavailable`; returns `[]` only when the provider answered with no bars.
    """
    sym = (symbol or "").upper().strip()
    iv = (interval or "1d").strip().lower()
    started = time.monotonic()

    if iv not in _DAILY and iv not in _INTRADAY:
        _diag(route, sym, iv, started, "unsupported_interval")
        raise HistoryUnavailable("unsupported_interval", sym,
                                 f"interval {interval!r} is not served by this route")

    if iv in _INTRADAY and route in _SWITCHABLE_ROUTES:
        if (source or "").strip().lower() == INTRADAY_SOURCE:
            start = start_date or (date.today() - timedelta(days=DEFAULT_LOOKBACK_DAYS)).isoformat()
            return _fetch_twelvedata_intraday(sym, iv, start, route, started)

    # An intraday read without the source, and the index legs, have no route.
    if not (iv in _DAILY and route in _SWITCHABLE_ROUTES and route != "equity_intraday"):
        _diag(route, sym, iv, started, provider_state.RETIRED, source=provider_state.RETIRED)
        raise HistoryUnavailable(provider_state.RETIRED, sym, provider_state.RETIRED_REASON)

    start = start_date or (date.today() - timedelta(days=DEFAULT_LOOKBACK_DAYS)).isoformat()
    return _fetch_twelvedata_daily(sym, iv, start, route, started)


def _fetch_twelvedata_daily(sym: str, iv: str, start: str, route: str, started: float) -> list[dict]:
    """The daily read on Twelve Data: one request, the instrument PROVEN by the provider's own
    `meta`, the shared validation, no forming bar, and every row stamped `_provider` so the
    readers that already read that stamp (`bar_source`, `served_provider`) name the source."""
    source = "twelvedata"
    try:
        payload, meta = _twelvedata_daily(sym, start)
    except Exception as exc:  # noqa: BLE001 — every provider failure is classified, then raised
        kind, reason = _classify(exc)
        _diag(route, sym, iv, started, kind, source=source, reason=f'"{reason}"')
        raise HistoryUnavailable(kind, sym, reason) from None

    if why := twelvedata.equity_identity_reasons(sym, meta):
        reason = "; ".join(why)
        _diag(route, sym, iv, started, "identity_mismatch", source=source, reason=f'"{reason}"')
        raise HistoryUnavailable("identity_mismatch", sym, reason)

    try:
        rows, stats = normalize(payload, sym, intraday=False, start=start)
        _check_interval(rows, sym, iv, None)
    except HistoryUnavailable as exc:
        _diag(route, sym, iv, started, exc.kind, source=source, reason=f'"{exc.detail}"')
        raise

    rows, forming = _drop_forming(rows)
    rows = [{**r, "_provider": source} for r in rows]
    fresh = freshness(rows)
    # `truncated=True`: the span was longer than one 5000-bar request and its OLDEST bars were cut.
    _diag(route, sym, iv, started, "ok" if rows else "empty", source=source, rows=len(rows),
          dropped=stats["dropped"], forming=forming, truncated=bool(meta.get("_truncated")),
          last=fresh["last"], age_days=fresh["age_days"])
    return rows


# --------------------------------------------------------------------------------------------- #
# Stock and ETF intraday bars — Twelve Data only (MAR-190 group 2, MAR-214)
# --------------------------------------------------------------------------------------------- #

#: A bar counts as closed 16 minutes after its end. Twelve Data's delay for US stocks on this plan is not
#: measured. The margin is a 15-minute feed delay plus one minute.
_CLOSE_MARGIN = timedelta(minutes=16)

#: The regular session's close, New York time: the last bar of a day ends here.
_SESSION_CLOSE_ET = (16, 0)

#: The one stock/ETF intraday source (MAR-190 group 2: the selector was removed).
INTRADAY_SOURCE = "twelvedata"


def intraday_provider() -> str:
    """The stock/ETF intraday source. One source, no selector (MAR-190 group 2)."""
    return INTRADAY_SOURCE


def memo_kwargs(asset: str | None, interval: str) -> dict:
    """What a caller passes to `market.equity_history` / `etf_history` so their bars memo is keyed on the
    intraday source: `{"intraday_source": ...}` for a stock or ETF intraday read, else `{}`. Without the key,
    bars memoized under one source could build an entry plan under another, which the plan memo keeps 4 hours."""
    iv = (interval or "1d").strip().lower()
    if (asset or "").lower() not in ("equity", "etf") or iv not in _INTRADAY:
        return {}
    return {"intraday_source": intraday_provider()}


def _twelvedata_intraday(symbol: str, interval: str, start: str) -> tuple[list[dict], dict]:
    return twelvedata.equity_intraday(symbol, interval=interval, start_date=start)


def _fetch_twelvedata_intraday(sym: str, iv: str, start: str, route: str, started: float) -> list[dict]:
    """One Twelve Data intraday read: the instrument and interval proven by the answer's `meta`, the shared
    validation and interval check, no bar that closes within `_CLOSE_MARGIN` of now (a day's last bar ends at
    the 16:00 close), and every row stamped `_provider`."""
    source = "twelvedata"
    td_iv, minutes = _INTRADAY[iv]
    try:
        payload, meta = _twelvedata_intraday(sym, td_iv, start)
    except Exception as exc:  # noqa: BLE001 — every provider failure is classified, then raised
        kind, reason = _classify(exc)
        _diag(route, sym, iv, started, kind, source=source, reason=f'"{reason}"')
        raise HistoryUnavailable(kind, sym, reason) from None

    if why := twelvedata.equity_identity_reasons(sym, meta, interval=td_iv):
        reason = "; ".join(why)
        _diag(route, sym, iv, started, "identity_mismatch", source=source, reason=f'"{reason}"')
        raise HistoryUnavailable("identity_mismatch", sym, reason)

    try:
        rows, stats = normalize(payload, sym, intraday=True, start=start)
        _check_interval(rows, sym, iv, minutes)
    except HistoryUnavailable as exc:
        _diag(route, sym, iv, started, exc.kind, source=source, reason=f'"{exc.detail}"')
        raise

    bound = _new_york_now().replace(tzinfo=None) - _CLOSE_MARGIN

    def _end(r: dict) -> datetime:
        start_at = datetime.strptime(r["date"], "%Y-%m-%d %H:%M:%S")
        close = start_at.replace(hour=_SESSION_CLOSE_ET[0], minute=_SESSION_CLOSE_ET[1], second=0)
        return min(start_at + timedelta(minutes=minutes), close)

    closed = [r for r in rows if _end(r) <= bound]
    forming = len(rows) - len(closed)
    rows = [{**r, "_provider": source} for r in closed]
    fresh = freshness(rows)
    _diag(route, sym, iv, started, "ok" if rows else "empty", source=source, rows=len(rows),
          dropped=stats["dropped"], forming=forming, truncated=bool(meta.get("_truncated")),
          last=fresh["last"], age_days=fresh["age_days"])
    return rows
