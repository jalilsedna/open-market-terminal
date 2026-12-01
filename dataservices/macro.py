"""Data functions for V1 — Macro Dashboard (SPEC.md §4 V1).

Fetch → normalize to plain record-dicts → cache.

Every read here runs on a client this repository owns — Twelve Data (FX),
FRED's documented API (`providers/fred/client.py`), the BIS policy-rate dataset
(`providers/bis/client.py`, owner decision 2026-11-13) and the Federal Reserve Board's H.15 download
(`providers/fed_h15/client.py`). No OpenBB leg remains (`docs/openbb-removal.md` §C.5, §C.6); no cash-index leg
remains, and the calendar reads FRED. The index rows of the
dashboard read their tracking ETF under its own name (`services/macro.py`, MAR-119).
"""

from __future__ import annotations

from datetime import date, datetime, timedelta

from cache.store import cached
from circuit import guarded
from providers.bis import client as bis
from providers.eia import client as eia
from providers.fed_fomc import client as fed_fomc
from providers.fed_h15 import client as fed_h15
from providers.forex_factory import client as forex_factory
from providers.fred import client as fred

#: Row marker naming the provider that served a macro history row. It travels WITH the rows (the
#: `market._SERVED_BY` pattern) so the dashboard can say where a number came from without a second
#: channel that could disagree with the data.
_PROVIDER = "_provider"

def served_provider(rows: object) -> str | None:
    """The provider that served a macro history series, or None when it is not stamped."""
    if not isinstance(rows, list) or not rows or not isinstance(rows[0], dict):
        return None
    return rows[0].get(_PROVIDER)


def _stamp_provider(rows: list[dict], provider: str) -> list[dict]:
    """Copies, never in place: the rows underneath can be a SHARED cached series (`etf_history`)."""
    return [{**row, _PROVIDER: provider} for row in rows]


def fx_history(pair: str) -> list[dict]:
    """Daily OHLCV for a spot FX pair (e.g. 'EURUSD'), oldest → newest, each row stamped with the
    provider that served it (`served_provider(rows)`).

    THE validated daily read, `market.fx_history` (`docs/defects.md` §7 item 57): this used to be a
    second provider chain of its own that passed Twelve Data's weekend bars, duplicate days
    and impossible OHLC bars to the macro dashboard. Raises its typed `HistoryUnavailable`; `[]`
    when Twelve Data answered with no session bars. Cached there (`cached(version=…)`).
    """
    from dataservices import market  # noqa: PLC0415 — market imports this module

    return market.fx_history(pair)


@cached("macro")
@guarded()
def fred_series(series_id: str, *, start_date: str | None = None) -> list[dict]:
    """A FRED economic series (e.g. 'DGS10', 'UNRATE'): `{"date", <SERIES_ID>: float}` rows, oldest →
    newest, current vintage, missing observations dropped — `providers/fred/client.py`.

    `start_date` (YYYY-MM-DD) bounds the fetch to a recent window. **Pass it on any
    hot/verdict path** — without it FRED returns the entire history, and a DAILY series is
    enormous (DGS10 = ~16k rows since 1962), which — fetched per cold verdict inside the macro
    dashboard — is what stalled the scanner sweep (0 verdicts completed). Callers that genuinely
    need full history (e.g. factor_history) omit it."""
    return fred.series_observations(series_id, start_date=start_date)


@cached("macro")
@guarded()
def eia_series(route: str, series_id: str, *, start_date: str | None = None) -> list[dict]:
    """The weekly vendor rows of one EIA series on one route, oldest first, as EIA sends them
    (`providers/eia/client.py`). `eia_values` turns them into `{"date", <SERIES_ID>: float}` rows.
    Pass `start_date` (YYYY-MM-DD): without it EIA answers the oldest 5,000 rows."""
    return eia.series_data(route, series_id, start_date=start_date)


def eia_values(rows: list[dict], series_id: str) -> list[dict]:
    """`{"date", <SERIES_ID>: float}` rows of EIA vendor rows. A row with no number is dropped."""
    return eia.values(rows, series_id)


@cached("macro")
@guarded()
def bis_policy_rate(ref_area: str, *, start_date: str | None = None) -> list[dict]:
    """The daily central bank policy rate of one BIS reference area (`US`, `XM`, `GB`, `JP`, `AU`):
    `{"date", "rate": float}` rows, oldest first, keyless — `providers/bis/client.py`. One area per
    call (a multi-area request answers one area only, measured 2026-11-13). `start_date`
    (YYYY-MM-DD) bounds the fetch: pass it on a verdict path, the US series starts in 1954."""
    return bis.policy_rate(ref_area, start_date=start_date)


@cached("macro")
@guarded()
def yield_curve() -> list[dict]:
    """Latest US Treasury nominal curve from the Fed's H.15 download: one row per maturity
    `{date, maturity, maturity_years, rate}`, `rate` a decimal — `providers/fed_h15/client.py`."""
    return fed_h15.yield_curve()


@cached("macro")
@guarded()
def fomc_meetings() -> list[dict]:
    """Every FOMC meeting on the Board's calendar page, oldest first: `{start, end, projections,
    note}` — `providers/fed_fomc/client.py`."""
    return fed_fomc.meetings()


#: The provider label of an FOMC calendar row. The rates panel uses the same name for H.15.
FOMC_PROVIDER = "federal_reserve"


def fomc_calendar(days_ahead: int = 7) -> list[dict]:
    """FOMC rate decisions whose statement day is in `[today, today + days_ahead]`, soonest first.

    A row is dated on the second day of the meeting, the day of the statement. The page gives no
    time of day. The page says each date is "tentative until confirmed at the meeting immediately
    preceding it". So a meeting is confirmed only on the day after the meeting before it ends. Each
    later meeting carries `tentative: True` and says so in its `event` text. An entry with a page
    note (for example "notation vote") is not a meeting that confirms the next date. A row has no
    impact rating."""
    today = date.today()
    end = (today + timedelta(days=days_ahead)).isoformat()
    rows = []
    previous_end: str | None = None
    for m in fomc_meetings():
        tentative = previous_end is not None and previous_end >= today.isoformat()
        if not m["note"]:
            previous_end = m["end"]
        if not today.isoformat() <= m["end"] <= end:
            continue
        if m["note"]:
            event = f"FOMC {m['note']}"
        else:
            event = "FOMC rate decision, with economic projections" if m["projections"] else "FOMC rate decision"
        if tentative:
            event += " (tentative date)"
        rows.append({"date": m["end"], "event": event, "country": "US", "meeting_start": m["start"],
                     "tentative": tentative})
    return _normalize_calendar(rows, FOMC_PROVIDER)


#: The provider label of a Forex Factory calendar row.
FOREX_FACTORY_PROVIDER = "forex_factory"
#: The currencies whose Forex Factory rows the calendar shows (owner decision 2026-11-23, MAR-177).
FOREX_FACTORY_CURRENCIES = ("USD", "EUR", "GBP", "AUD", "CAD")


@guarded()
def forex_factory_week_answer() -> dict:
    """The Forex Factory file of the current week: `{rows, payload, received_at}` —
    `providers/forex_factory/client.py:week_answer`. `rows` are oldest first: `{date, event,
    currency, impact, forecast, previous}`. `payload` is the decoded file, as received.
    `received_at` is our UTC receipt time. The client requests the file at most once in 30 minutes."""
    return forex_factory.week_answer()


def forex_factory_week() -> list[dict]:
    """Every row of the Forex Factory file of the current week, oldest first (`forex_factory_week_answer`)."""
    return forex_factory_week_answer()["rows"]


def forex_factory_calendar(days_ahead: int = 7) -> dict:
    """Forex Factory rows of `FOREX_FACTORY_CURRENCIES` whose day is in `[today, today + days_ahead]`.

    Returns `{"events", "first_day", "last_day", "payload", "received_at"}`. `first_day` and
    `last_day` are the first and the last day of the whole file, for all currencies. They are the
    days that the file covers. `payload` and `received_at` are the whole file as received and our
    receipt time, for the point-in-time store (`services/macro.py`). A row's
    day is the date part of the file's own time, at the file's UTC offset. "Today" is also read at
    that offset, so the evening rows of that day stay in the window after midnight UTC. `impact` "Low", "Medium"
    or "High" is the row's `importance`. A "Holiday" row carries `holiday: True` and no rating."""
    answer = forex_factory_week_answer()
    rows = answer["rows"]
    days = [r["date"][:10] for r in rows]
    picked = []
    for r in rows:
        when = datetime.fromisoformat(r["date"])
        today = datetime.now(when.tzinfo).date()
        if r["currency"] not in FOREX_FACTORY_CURRENCIES or not today <= when.date() <= today + timedelta(
                days=days_ahead):
            continue
        rated = r["impact"] in forex_factory.RATED_IMPACTS
        picked.append({"date": r["date"], "event": r["event"], "currency": r["currency"],
                       "importance": r["impact"] if rated else None,
                       "holiday": r["impact"] == forex_factory.HOLIDAY_IMPACT,
                       "forecast": r["forecast"], "previous": r["previous"]})
    return {"events": _normalize_calendar(picked, FOREX_FACTORY_PROVIDER),
            "first_day": min(days), "last_day": max(days),
            "payload": answer["payload"], "received_at": answer["received_at"]}


# Calendar provider order of the FRED chain. FRED's US release schedule (the FRED key already used
# for the macro tiles) gives dates and release names, no impact rating (`_normalize_calendar`). The
# rated Forex Factory read is separate (`forex_factory_calendar`).
_CAL_PROVIDERS = ("fred",)


# A release that FRED lists on every calendar day of a full week, weekends included, has no
# meeting date. Measured on the box 2026-11-23 (MAR-177): "FOMC Press Release" on every day.
_PLACEHOLDER_SPAN_DAYS = 7


def _drop_every_day_releases(rows: list[dict], start: str, end: str) -> list[dict]:
    """Remove each release that has a row on every day of `[start, end]`. A row on every day is a
    placeholder, not an event date. A reader must not take it for an event today."""
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    every_day = {(first + timedelta(days=i)).isoformat() for i in range((last - first).days + 1)}
    days_by_release: dict = {}
    for r in rows:
        days_by_release.setdefault(r.get("release_id") or r.get("event"), set()).add(r.get("date"))
    placeholders = {k for k, days in days_by_release.items() if every_day <= days}
    return [r for r in rows if (r.get("release_id") or r.get("event")) not in placeholders]


def _fred_calendar(start: str, end: str) -> list[dict]:
    """FRED release dates. Date only: the API carries no time of day and no impact rating.

    The read covers one full week at minimum, so a short window also sees an every-day placeholder
    (`_drop_every_day_releases`). Rows after `end` are then removed."""
    span_end = max(date.fromisoformat(end),
                   date.fromisoformat(start) + timedelta(days=_PLACEHOLDER_SPAN_DAYS - 1)).isoformat()
    rows = _drop_every_day_releases(fred.release_dates(start, span_end), start, span_end)
    return [r for r in rows if str(r.get("date") or "") <= end]


def _normalize_calendar(records: list[dict], provider: str) -> list[dict]:
    """Make a provider's calendar rows render in the FX-style table: ensure each row has
    `event`/`country`, carry `importance` ONLY when the provider rated it, and tag the source.
    `country` is None when the provider names no country.

    🔴 **AN IMPACT RATING IS A MEASUREMENT, AND FRED DOES NOT MAKE ONE.** FRED's release schedule
    carries dates and release names, no impact. This used to write `importance="Medium"` onto
    every FRED row "so they aren't filtered out" — which let every FRED release (a weekly H.8
    table and Nonfarm Payrolls alike) through the dashboard's high/medium-impact filter under an
    amber medium-impact dot, and served the same invented rating on `GET /macro/calendar` and MCP
    as though a provider had said it. An unrated row now says so: `importance` is None and
    `importance_rated` is False. How an unrated row is PRESENTED is the renderer's decision
    (`web/app.js:_dashCalendar`); inventing the rating is nobody's.
    """
    out: list[dict] = []
    for r in records or []:
        ev = dict(r)
        if not ev.get("event"):
            ev["event"] = ev.get("name") or ev.get("release") or ev.get("event_name") or ""
        # FRED names no country, and it lists releases of other countries too ("Key ECB Interest
        # Rates", box read 2026-11-23). A row with no country from its provider has none.
        ev["country"] = ev.get("country") or None
        rating = ev.get("importance")
        ev["importance"] = None if rating is None or str(rating).strip() == "" else rating
        ev["importance_rated"] = ev["importance"] is not None
        ev["source_provider"] = provider
        out.append(ev)
    return out


def soonest_first(events: list[dict]) -> list[dict]:
    """Order calendar rows by their own `date`, soonest first; a row with no date goes last.

    🔴 **THE PROVIDER'S ORDER IS NOT TIME ORDER.** A provider can answer newest-first, so "the first N
    events" — what the React Briefing timeline and Macro catalysts show, verbatim — were the LAST
    N of the window (a week out) rather than the next ones (seen on the canary 2026-09-28). The
    legacy dashboard hid this by sorting in the browser (`web/app.js:_dashCalendar`); ordering is
    the backend's job, so every consumer (REST, MCP, both UIs) gets the same answer. The sort is
    on the date string: `YYYY-MM-DD HH:MM:SS` and `YYYY-MM-DD` compare correctly as
    ISO text, and a date-only row sorts before that day's timed rows. Stable, so rows sharing a
    time keep the provider's order."""
    return sorted(events, key=lambda ev: (not ev.get("date"), str(ev.get("date") or "")))


@guarded()
def economic_calendar(days_ahead: int = 7) -> list[dict]:
    """Upcoming economic calendar for the next `days_ahead` days. Tries the provider
    chain (FRED) and returns the first that yields events.
    Raises the last provider error
    only if *every* provider failed (so the router can surface a real reason). Rows come back
    soonest first (`soonest_first`), whatever order the provider sent."""
    today = date.today()
    end = (today + timedelta(days=days_ahead)).isoformat()
    fetchers = {"fred": _fred_calendar}
    last_err: Exception | None = None
    for prov in _CAL_PROVIDERS:
        try:
            recs = _normalize_calendar(fetchers[prov](today.isoformat(), end), prov)
        except Exception as exc:  # noqa: BLE001 — try the next provider
            last_err = exc
            continue
        if recs:
            return soonest_first(recs)
    if last_err is not None:
        raise last_err
    return []
