"""FOMC meeting dates from the Fed's calendar page, in the economic calendar (no network).

FRED lists "FOMC Press Release" on every day (box read 2026-11-23), so it gives no meeting date. The
owner chose the Board's own page (`providers/fed_fomc/client.py`, decision 2026-11-23). The fixture
below copies the page's markup (measured 2026-11-23), with fewer meetings.
"""
from __future__ import annotations

from datetime import date, timedelta

import httpx
import pytest

from providers.fed_fomc import client as fed_fomc

_REAL_DOWNLOAD = fed_fomc._download  # read before the autouse network block replaces it


def _block(year: int, rows: list[tuple[str, str]]) -> str:
    cells = "".join(
        f'<div class="row fomc-meeting" "> <div class="fomc-meeting__month col-xs-5 col-sm-3 col-md-2">'
        f'<strong>{month}</strong></div> <div class="fomc-meeting__date col-xs-4 col-sm-9 col-md-10 '
        f'col-lg-1">{days}</div> <div class="col-xs-12"><strong>Statement:</strong></div> </div>'
        for month, days in rows)
    return (f'<div class="panel panel-default"> <div class="panel-heading"><h4><a id="{year}1">{year} '
            f'FOMC Meetings</a></h4></div> {cells} </div>')


_PAGE = ("<html><p>Future Year: <a>2027</a></p>"
         + _block(2026, [("January", "27-28"), ("March", "17-18*")])
         + _block(2025, [("Apr/May", "30-1"), ("August", "22 (notation vote)"), ("December", "9-10*")])
         + _block(2027, [("January", "26-27")])
         + "<p>Each meeting date is tentative until confirmed at the meeting immediately preceding it.</p>")


def test_the_page_parses_into_meetings_oldest_first():
    rows = fed_fomc.parse(_PAGE)
    assert [(r["start"], r["end"]) for r in rows] == [
        ("2025-04-30", "2025-05-01"), ("2025-08-22", "2025-08-22"), ("2025-12-09", "2025-12-10"),
        ("2026-01-27", "2026-01-28"), ("2026-03-17", "2026-03-18"), ("2027-01-26", "2027-01-27")]
    assert [r["projections"] for r in rows] == [False, False, True, False, True, False], "'*' only"
    assert [r["note"] for r in rows] == [None, "notation vote", None, None, None, None]


@pytest.mark.parametrize("days", ["27-28 (unscheduled", "TBD", "27/28", "31-32"])
def test_an_unknown_date_cell_raises_and_is_never_guessed(days):
    with pytest.raises(fed_fomc.FedFomcError):
        fed_fomc.parse(_block(2026, [("January", days)]))


@pytest.mark.parametrize("month", ["Janvier", "Jan/Feb/Mar"])
def test_an_unknown_month_cell_raises(month):
    with pytest.raises(fed_fomc.FedFomcError):
        fed_fomc.parse(_block(2026, [(month, "27-28")]))


def test_a_changed_page_raises_instead_of_answering_empty():
    with pytest.raises(fed_fomc.FedFomcError):
        fed_fomc.parse("<html>Request Denied</html>")
    with pytest.raises(fed_fomc.FedFomcError):
        fed_fomc.parse(_block(2026, []))


def test_a_failed_download_raises_a_short_typed_error(monkeypatch):
    monkeypatch.setattr(fed_fomc, "_download", _REAL_DOWNLOAD)

    def status_503(url, **kwargs):
        return httpx.Response(503, request=httpx.Request("GET", url))

    monkeypatch.setattr(httpx, "get", status_503)
    with pytest.raises(fed_fomc.FedFomcError) as caught:
        fed_fomc.meetings()
    assert str(caught.value) == "FOMC calendar: HTTP 503" and caught.value.status == 503

    def timeout(url, **kwargs):
        raise httpx.ReadTimeout("slow")

    monkeypatch.setattr(httpx, "get", timeout)
    with pytest.raises(fed_fomc.FedFomcError) as caught:
        fed_fomc.meetings()
    assert caught.value.transport == "ReadTimeout"


# --------------------------------------------------------------------------------------------- #
# The calendar rows
# --------------------------------------------------------------------------------------------- #

def _day(offset: int) -> str:
    return (date.today() + timedelta(days=offset)).isoformat()


def _meeting(end_offset: int, *, projections: bool = False, note: str | None = None) -> dict:
    return {"start": _day(end_offset - 1), "end": _day(end_offset), "projections": projections, "note": note}


def _use_meetings(monkeypatch, meetings):
    from dataservices import macro

    monkeypatch.setattr(macro, "fomc_meetings", lambda: meetings)
    return macro


def test_a_row_is_the_statement_day_inside_the_window(monkeypatch):
    macro = _use_meetings(monkeypatch, [_meeting(-30), _meeting(3, projections=True), _meeting(50)])
    rows = macro.fomc_calendar(7)
    assert len(rows) == 1
    row = rows[0]
    assert row["date"] == _day(3) and row["meeting_start"] == _day(2)
    assert row["event"] == "FOMC rate decision, with economic projections"
    assert row["tentative"] is False, "the meeting before it has ended: the page calls it confirmed"
    assert row["source_provider"] == "federal_reserve" and row["country"] == "US"
    assert row["importance"] is None and row["importance_rated"] is False, "the page rates nothing"


def test_a_meeting_after_the_next_one_says_its_date_is_tentative(monkeypatch):
    macro = _use_meetings(monkeypatch, [_meeting(-30), _meeting(3), _meeting(40)])
    rows = macro.fomc_calendar(60)
    assert [(r["date"], r["tentative"]) for r in rows] == [(_day(3), False), (_day(40), True)]
    assert rows[1]["event"] == "FOMC rate decision (tentative date)"


def test_a_noted_row_shows_the_pages_note_not_a_rate_decision(monkeypatch):
    macro = _use_meetings(monkeypatch, [_meeting(-30), _meeting(2, note="notation vote")])
    assert [r["event"] for r in macro.fomc_calendar(7)] == ["FOMC notation vote"]


def test_no_meeting_in_the_window_is_an_empty_answer(monkeypatch):
    macro = _use_meetings(monkeypatch, [_meeting(-30), _meeting(40)])
    assert macro.fomc_calendar(7) == []


# --------------------------------------------------------------------------------------------- #
# The calendar panel: both sources, each failure visible
# --------------------------------------------------------------------------------------------- #

@pytest.fixture(autouse=True)
def _forex_factory_past_week(monkeypatch):
    """These tests are about FRED and the Fed. Forex Factory answers a file of a past week, so it
    covers no day of the window and serves no row (`tests/test_forex_factory_calendar.py`)."""
    from dataservices import macro

    monkeypatch.setattr(macro, "forex_factory_calendar",
                        lambda days_ahead=7: {"events": [], "first_day": _day(-10), "last_day": _day(-5)})


def _fred_rows(macro):
    return macro._normalize_calendar([{"name": "Employment Situation", "date": _day(4)},
                                      {"name": "H.8", "date": _day(1)}], "fred")


def test_the_panel_merges_fred_and_the_fed_soonest_first(monkeypatch):
    from services import macro as macro_svc

    macro = _use_meetings(monkeypatch, [_meeting(-30), _meeting(3)])
    monkeypatch.setattr(macro, "economic_calendar", lambda days_ahead=7: _fred_rows(macro))
    panel = macro_svc._calendar_panel(7)
    assert [e["event"] for e in panel["events"]] == ["H.8", "FOMC rate decision", "Employment Situation"]
    assert panel["provider"] == "federal_reserve, fred" and panel["unavailable"] == {}
    fomc = panel["events"][1]
    assert fomc["meeting_start"] == _day(2) and fomc["tentative"] is False


def test_a_failed_fed_page_keeps_fred_and_says_the_fed_is_unavailable(monkeypatch):
    from services import macro as macro_svc

    macro = _use_meetings(monkeypatch, [])

    def down():
        raise fed_fomc.FedFomcError("FOMC calendar: HTTP 503", status=503)

    monkeypatch.setattr(macro, "fomc_meetings", down)
    monkeypatch.setattr(macro, "economic_calendar", lambda days_ahead=7: _fred_rows(macro))
    panel = macro_svc._calendar_panel(7)
    assert [e["event"] for e in panel["events"]] == ["H.8", "Employment Situation"]
    assert panel["provider"] == "fred"
    assert set(panel["unavailable"]) == {"federal_reserve"} and panel["unavailable"]["federal_reserve"]


def test_a_failed_fred_keeps_the_fed_rows(monkeypatch):
    from services import macro as macro_svc

    macro = _use_meetings(monkeypatch, [_meeting(-30), _meeting(3)])

    def down(days_ahead=7):
        raise RuntimeError("FRED is down")

    monkeypatch.setattr(macro, "economic_calendar", down)
    panel = macro_svc._calendar_panel(7)
    assert [e["source_provider"] for e in panel["events"]] == ["federal_reserve"]
    assert set(panel["unavailable"]) == {"fred"}


def test_every_source_failing_raises_so_the_route_degrades(monkeypatch):
    from services import macro as macro_svc

    macro = _use_meetings(monkeypatch, [])

    def forex_factory_down(days_ahead=7):
        raise RuntimeError("Forex Factory is down")

    monkeypatch.setattr(macro, "forex_factory_calendar", forex_factory_down)

    def fred_down(days_ahead=7):
        raise RuntimeError("FRED is down")

    def fed_down():
        raise fed_fomc.FedFomcError("FOMC calendar: HTTP 503")

    monkeypatch.setattr(macro, "economic_calendar", fred_down)
    monkeypatch.setattr(macro, "fomc_meetings", fed_down)
    with pytest.raises(fed_fomc.FedFomcError):
        macro_svc._calendar_panel(7)


def test_the_dashboard_label_names_each_calendar_source():
    from services import macro as macro_svc

    dashboard = {"calendar": {"ok": True, "provider": "federal_reserve, fred"}}
    assert macro_svc.served_providers(dashboard) == ["federal_reserve", "fred"]


# --------------------------------------------------------------------------------------------- #
# Review findings (code-reviewer, 2026-11-23)
# --------------------------------------------------------------------------------------------- #

def test_a_month_cell_in_another_shape_raises_and_is_never_dropped():
    page = _block(2026, [("January", "27-28"), ("March", "17-18*")]).replace(
        "<strong>March</strong>", "<span>March</span>")
    with pytest.raises(fed_fomc.FedFomcError):
        fed_fomc.parse(page)


def test_a_date_cell_with_a_nested_tag_raises_and_is_never_joined_to_the_next_row():
    page = _block(2026, [("January", "<em>27-28</em>"), ("March", "17-18*")])
    with pytest.raises(fed_fomc.FedFomcError):
        fed_fomc.parse(page)


def test_a_meeting_across_the_new_year_raises_and_is_never_dated_in_one_year():
    with pytest.raises(fed_fomc.FedFomcError):
        fed_fomc.parse(_block(2026, [("Dec/Jan", "31-1")]))


def test_a_meeting_stays_tentative_on_the_statement_day_of_the_meeting_before_it(monkeypatch):
    macro = _use_meetings(monkeypatch, [_meeting(0), _meeting(40)])
    rows = macro.fomc_calendar(60)
    assert [(r["date"], r["tentative"]) for r in rows] == [(_day(0), False), (_day(40), True)]


def test_a_notation_vote_does_not_confirm_the_next_meeting(monkeypatch):
    macro = _use_meetings(monkeypatch, [_meeting(3), _meeting(-5, note="notation vote"), _meeting(40)])
    rows = macro.fomc_calendar(60)
    assert [(r["date"], r["tentative"]) for r in rows] == [(_day(3), False), (_day(40), True)]


def test_two_sources_with_no_rows_name_no_provider_and_no_failure(monkeypatch):
    from services import macro as macro_svc

    macro = _use_meetings(monkeypatch, [])
    monkeypatch.setattr(macro, "economic_calendar", lambda days_ahead=7: [])
    panel = macro_svc._calendar_panel(7)
    assert panel["events"] == [] and panel["provider"] is None and panel["unavailable"] == {}


def test_a_partial_answer_is_read_again_and_a_full_answer_is_kept(monkeypatch):
    """One failed source is cached for `EMPTY_TTL_SECONDS` only (0 here), not the 6 h calendar TTL."""
    from services import macro as macro_svc

    macro = _use_meetings(monkeypatch, [])
    calls = {"fed": 0}
    state = {"up": False}

    def fed():
        calls["fed"] += 1
        if not state["up"]:
            raise fed_fomc.FedFomcError("FOMC calendar: HTTP 503")
        return [_meeting(-30), _meeting(3)]

    monkeypatch.setattr(macro, "fomc_meetings", fed)
    monkeypatch.setattr(macro, "economic_calendar", lambda days_ahead=7: _fred_rows(macro))
    monkeypatch.setattr(macro_svc, "EMPTY_TTL_SECONDS", 0)
    assert set(macro_svc.calendar(7)["unavailable"]) == {"federal_reserve"}
    state["up"] = True
    second = macro_svc.calendar(7)
    assert calls["fed"] == 2, "the partial answer was not kept"
    assert second["unavailable"] == {} and "FOMC rate decision" in [e["event"] for e in second["events"]]
    macro_svc.calendar(7)
    assert calls["fed"] == 2, "a full answer is kept for the calendar TTL"


def test_a_dashboard_with_an_unavailable_calendar_source_counts_as_failed():
    from services import macro as macro_svc

    partial = {"calendar": {"ok": True, "unavailable": {"federal_reserve": "down"}}}
    assert macro_svc._some_panel_failed(partial) is True
    assert macro_svc._some_panel_failed({"calendar": {"ok": True, "unavailable": {}}}) is False


def test_the_route_label_names_an_unavailable_source(monkeypatch):
    from app.routers import macro as router

    monkeypatch.setattr(router.macro, "calendar", lambda days_ahead=7: {
        "events": [{}], "count": 1, "provider": "fred", "unavailable": {"federal_reserve": "down"}})
    assert router.economic_calendar(None, 7).provider == "fred — unavailable: federal_reserve"
