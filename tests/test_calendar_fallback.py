"""Economic-calendar provider fallback + normalization (no network).

The boundary is the OWNED provider read `macro._fred_calendar` (the removal of the old data library
replaced its calendar route). A rated vendor calendar was the first leg until the
vendor was retired; what these tests pin is what remains: FRED's release
schedule, its error raised when it fails, the soonest-first order, and — #1313 — no impact rating
invented for an unrated FRED release. A rated row's normalisation is kept for the next rated source.
"""
from __future__ import annotations

import pytest

from dataservices import macro


def _use(monkeypatch, by_provider):
    """Per-provider canned rows or exceptions, served through the owned fetchers."""
    def fetcher(prov):
        def fetch(start, end):
            v = by_provider.get(prov, [])
            if isinstance(v, Exception):
                raise v
            return v
        return fetch

    monkeypatch.setattr(macro, "_fred_calendar", fetcher("fred"))


def test_the_chain_is_fred_alone():
    assert macro._CAL_PROVIDERS == ("fred",)


def test_fred_serves_the_calendar(monkeypatch):
    # FRED returns releases with no country and no impact.
    _use(monkeypatch, {"fred": [{"name": "Initial Jobless Claims"}]})
    evs = macro.economic_calendar(7)
    assert len(evs) == 1
    ev = evs[0]
    assert ev["source_provider"] == "fred"
    assert ev["event"] == "Initial Jobless Claims"   # name → event
    # FRED names no country, and it lists releases of other countries too. This read "US".
    assert ev["country"] is None
    # FRED rates nothing, so nothing is invented: this used to read "Medium" and let every FRED
    # release through the dashboard's high/medium-impact filter.
    assert ev["importance"] is None and ev["importance_rated"] is False


def test_fred_never_carries_an_invented_rating_whatever_the_release(monkeypatch):
    releases = [{"name": "H.8 Assets and Liabilities of Commercial Banks"},
                {"name": "Employment Situation", "importance": ""},
                {"name": "Consumer Price Index", "importance": None}]
    out = macro._normalize_calendar(releases, "fred")
    assert [e["importance"] for e in out] == [None, None, None]
    assert all(e["importance_rated"] is False for e in out)


def test_a_provider_rating_is_carried_verbatim_and_marked_rated():
    out = macro._normalize_calendar(
        [{"event": "CPI", "country": "US", "importance": "High"},
         {"event": "Retail Sales", "country": "US", "importance": "Low"},
         {"event": "Housing Starts", "country": "US"}], "vendor")
    assert [(e["importance"], e["importance_rated"]) for e in out] == [
        ("High", True), ("Low", True), (None, False)]


def test_the_calendar_panel_serves_the_rating_provenance(monkeypatch):
    """`GET /macro/calendar` and the MCP tool read `_calendar_panel`, which trims keys by an
    explicit allow-list — a provenance field that never made the list would never reach them."""
    from services import macro as macro_svc

    monkeypatch.setattr(macro_svc.macro, "economic_calendar", lambda days_ahead=7:
                        macro._normalize_calendar([{"name": "Industrial Production"}], "fred"))
    panel = macro_svc._calendar_panel(7)
    assert panel["provider"] == "fred"
    assert panel["events"][0]["importance"] is None
    assert panel["events"][0]["importance_rated"] is False


def test_raises_when_fred_fails(monkeypatch):
    _use(monkeypatch, {"fred": RuntimeError("no key")})
    with pytest.raises(RuntimeError):
        macro.economic_calendar(7)


def test_normalize_preserves_rated_fields(monkeypatch):
    rows = [{"event": "ECB Rate", "country": "EU", "importance": "High", "consensus": "4.0"}]
    out = macro._normalize_calendar(rows, "vendor")
    assert out[0]["country"] == "EU" and out[0]["importance"] == "High"
    assert out[0]["source_provider"] == "vendor"


def test_events_come_back_soonest_first_whatever_order_the_provider_sent(monkeypatch):
    """A vendor answered newest-first; the React timeline shows the first four verbatim, so an unsorted
    answer showed the week's LAST events as the next ones (canary, 2026-09-28). The sort is the
    backend's, whatever provider sends the rows."""
    _use(monkeypatch, {"fred": [
        {"event": "Westpac", "country": "AU", "importance": "High", "date": "2026-10-05 23:30:00"},
        {"event": "Minutes", "country": "CO", "importance": "Low", "date": "2026-10-05 22:00:00"},
        {"event": "CPI", "country": "US", "importance": "High", "date": "2026-09-29 12:30:00"},
        {"event": "PMI", "country": "DE", "importance": "Medium", "date": "2026-09-30 07:55:00"},
    ]})
    assert [e["event"] for e in macro.economic_calendar(7)] == ["CPI", "PMI", "Minutes", "Westpac"]


def test_fred_date_only_rows_sort_by_day_and_an_undated_row_goes_last(monkeypatch):
    _use(monkeypatch, {"fred": [
        {"name": "No date"},
        {"name": "H.8", "date": "2026-10-02"},
        {"name": "Employment Situation", "date": "2026-10-01"},
    ]})
    assert [e["event"] for e in macro.economic_calendar(7)] == ["Employment Situation", "H.8", "No date"]


def test_rows_at_the_same_time_keep_the_providers_order():
    rows = [{"event": "A", "date": "2026-10-01 12:30:00"}, {"event": "B", "date": "2026-10-01 12:30:00"},
            {"event": "C", "date": "2026-10-01"}]
    assert [e["event"] for e in macro.soonest_first(rows)] == ["C", "A", "B"]


def test_a_failed_calendar_route_names_fred_and_no_retired_vendor(monkeypatch):
    """The degraded envelope once named a retired vendor first. That vendor serves nothing."""
    from app.routers import macro as router
    from services import macro as macro_svc

    def down(days_ahead=7):
        raise RuntimeError("FRED is down")

    monkeypatch.setattr(macro_svc, "calendar", down)
    env = router.economic_calendar(request=None, days_ahead=7)
    assert env.ok is False
    assert env.provider == "federal_reserve, forex_factory, fred"
