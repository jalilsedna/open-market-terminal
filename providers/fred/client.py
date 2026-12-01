"""FRED — the Federal Reserve Bank of St. Louis's documented API, over a client this repository owns.

Replaces OpenBB's `economy.fred_series` and the FRED leg of `economy.calendar`
(`docs/openbb-removal.md` §C.6). Two endpoints, both from FRED's published API reference
(https://fred.stlouisfed.org/docs/api/fred/):

* `fred/series/observations` — one series' observations. **Vintage:** no `realtime_*` parameter is
  sent, so FRED answers with its default real-time period — the CURRENT vintage, i.e. the latest
  revision of every value, exactly what the OpenBB route returned (it too sent none, and discarded
  `realtime_start`/`realtime_end`). A revised CPI print therefore changes history on the next fetch;
  that is FRED's semantics, preserved, not introduced here.
* `fred/releases/dates` — the release calendar. OpenBB's FRED calendar **scraped the
  fred.stlouisfed.org releases web page**; this reads the documented API instead. The API carries a
  release's DATE and name, no time of day and no impact rating — so neither is invented.

Contract of `series_observations` (captured from the OpenBB route it replaces, pinned in
`tests/test_fred_fed_calendar_direct.py`): rows `{"date": "YYYY-MM-DD", <SERIES_ID>: float}`,
oldest → newest, FRED's `"."` missing marker DROPPED (never zero), `observation_start` from
`start_date`, FRED's maximum `limit` (100000).

Errors are typed and sanitized: `FredDisabled` (no key — the `*Disabled` convention `degrade.reason`
already maps), `FredError` with the HTTP `status` or the `transport` failure. The key travels only in
the query string and is never echoed.
"""
from __future__ import annotations

from typing import Any

from config import get_settings

_BASE = "https://api.stlouisfed.org/fred"
_TIMEOUT_S = 15.0
_MAX_LIMIT = 100000
_MISSING = "."


class FredDisabled(RuntimeError):
    """No FRED key configured."""


class FredError(RuntimeError):
    """A FRED request failed. The message never contains the key or the URL."""

    def __init__(self, message: str, *, status: int | None = None, transport: str | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.transport = transport


def _get(path: str, *, _timeout: float = _TIMEOUT_S, **params: Any) -> Any:
    import httpx  # noqa: PLC0415 — lazy: only needed at fetch time

    key = get_settings().fred_api_key
    if not key:
        raise FredDisabled("FRED_API_KEY not set")
    query = {k: v for k, v in params.items() if v is not None}
    query.update({"api_key": key, "file_type": "json"})
    try:
        resp = httpx.get(f"{_BASE}/{path}", params=query, timeout=_timeout)
        resp.raise_for_status()
    except httpx.HTTPStatusError as exc:
        raise FredError(f"{path}: HTTP {exc.response.status_code}", status=exc.response.status_code) from None
    except httpx.HTTPError as exc:
        raise FredError(f"{path}: {type(exc).__name__}", transport=type(exc).__name__) from None
    try:
        return resp.json()
    except ValueError:
        raise FredError(f"{path}: response was not JSON") from None


def _num(raw: Any) -> float | None:
    if raw is None or raw == _MISSING:
        return None
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    return value if value == value and value not in (float("inf"), float("-inf")) else None


def series_observations(series_id: str, *, start_date: str | None = None) -> list[dict]:
    """Observations of one FRED series, current vintage. See the module docstring for the contract."""
    sid = (series_id or "").strip().upper()
    payload = _get("series/observations", series_id=sid, observation_start=start_date, limit=_MAX_LIMIT)
    if not isinstance(payload, dict) or not isinstance(payload.get("observations"), list):
        raise FredError("series/observations: unexpected response shape")
    by_date: dict[str, float] = {}
    for obs in payload["observations"]:
        if not isinstance(obs, dict):
            continue
        day = str(obs.get("date") or "")[:10]
        value = _num(obs.get("value"))
        if len(day) == 10 and value is not None:
            by_date[day] = value
    return [{"date": day, sid: by_date[day]} for day in sorted(by_date)]


# FRED's maximum `limit` on releases/dates is 1000. The read pages with `offset` (MAR-177).
_RELEASE_DATES_PAGE = 1000
_RELEASE_DATES_MAX_PAGES = 20
# Measured on the box 2026-11-23 (MAR-177): 33 releases/dates reads with a 40 s or 60 s timeout.
# All answered. Most took 0.2-0.9 s. Ten took 12.7-16.6 s. The slowest was a 1000-row page (16.6 s).
# With a 5 s timeout, one read failed twice (10.1 s) and the calendar lost FRED. FRED is slow, not
# silent. So the timeout is 1.5 times the slowest measured answer. A transport failure is tried once more.
_RELEASE_DATES_TIMEOUT_S = 25.0


def _release_dates_page(**params: Any) -> Any:
    """One releases/dates page. A transport failure (for example a hang) is tried once more.
    An HTTP error status is not retried."""
    try:
        return _get("releases/dates", _timeout=_RELEASE_DATES_TIMEOUT_S, **params)
    except FredError as exc:
        if exc.transport is None:
            raise
    return _get("releases/dates", _timeout=_RELEASE_DATES_TIMEOUT_S, **params)


def release_dates(start_date: str, end_date: str) -> list[dict]:
    """FRED release dates in `[start_date, end_date]`, oldest first: `{date, event, release_id}`.

    `include_release_dates_with_no_data=true` is what makes FUTURE release dates appear — without it
    FRED lists only releases that already carry data, and an upcoming-events tile would be empty.
    """
    rows: list = []
    for page in range(_RELEASE_DATES_MAX_PAGES):
        payload = _release_dates_page(realtime_start=start_date, realtime_end=end_date,
                                      include_release_dates_with_no_data="true", sort_order="asc",
                                      limit=_RELEASE_DATES_PAGE, offset=page * _RELEASE_DATES_PAGE)
        if not isinstance(payload, dict) or not isinstance(payload.get("release_dates"), list):
            raise FredError("releases/dates: unexpected response shape")
        rows.extend(payload["release_dates"])
        if len(payload["release_dates"]) < _RELEASE_DATES_PAGE:
            break
    else:
        # A cut list is not shown as the full schedule (MAR-177: the 1000-row cap cut a 60-day answer).
        raise FredError(f"releases/dates: more than {_RELEASE_DATES_MAX_PAGES * _RELEASE_DATES_PAGE} rows")
    out = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        day = str(row.get("date") or "")[:10]
        name = str(row.get("release_name") or "").strip()
        if len(day) == 10 and name and start_date <= day <= end_date:
            out.append({"date": day, "event": name, "release_id": row.get("release_id")})
    return sorted(out, key=lambda r: (r["date"], r["event"]))
