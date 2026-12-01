"""The owned Cboe VX adapter (`providers/cboe/vx.py`). Network-free.

⚠️ **EVERY LEVEL BELOW IS SYNTHETIC.** The contract calendar is real: the expiries are the ones the CFE
settlement file listed for 2026-10-27 (VX/X6 2026-11-18 … VX/N7 2027-07-21); the prices are not.

What is pinned: the endpoints and price field the old library route read; the owner's contract rule of
2026-10-28 (the first contract NOT expired, the run of LISTED months from it, at most 9 and at least
8); and every refusal — never a substitute, a frozen level of an expired contract, or a shorter curve.
"""
from __future__ import annotations

import io
import json
import urllib.error
from datetime import UTC, date, datetime

import pytest

from providers.cboe import vx

NOW = datetime(2026, 10, 28, 4, 35, tzinfo=UTC)
TODAY = NOW.date()
NOV_TO_JUL = ["UZX", "UZZ", "UZF", "UZG", "UZH", "UZJ", "UZK", "UZM", "UZN"]


class _Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _opener(answers: dict, seen: list | None = None):
    """Serve `answers[url_suffix]`: a dict/list (JSON), bytes (raw body) or an exception to raise."""
    def opener(req, timeout):
        assert timeout == vx._TIMEOUT_S
        assert req.get_header("User-agent") == vx._UA
        if seen is not None:
            seen.append(req.full_url)
        key = req.full_url.rsplit("/", 2)[-2] + "/" + req.full_url.rsplit("/", 1)[-1]
        answer = answers[key]
        if isinstance(answer, BaseException):
            raise answer
        return _Resp(answer if isinstance(answer, bytes) else json.dumps(answer).encode())
    return opener


def _quote(symbol: str, price, when: str = "2026-10-27T16:00:00") -> dict:
    return {"timestamp": "2026-10-28 04:34:01", "symbol": f"_{symbol}",
            "data": {"symbol": f"^{symbol}", "security_type": "index", "current_price": price,
                     "last_trade_time": when}}


def _quotes(prices: dict, when: str = "2026-10-27T16:00:00", frozen: dict | None = None) -> dict:
    """All 12 symbols: the given ones on the `when` session, the rest frozen at an old session (or at the
    session `frozen[symbol]` names — an expiring contract that did not refresh)."""
    out = {}
    for month in range(1, 13):
        s = vx.symbol_for(month)
        if s in prices:
            out[f"quotes/_{s}.json"] = _quote(s, prices[s], when)
        else:
            out[f"quotes/_{s}.json"] = _quote(s, 15.9, (frozen or {}).get(s, "2026-08-18T16:00:00"))
    return out


LISTED = {s: 19.0 + i * 0.25 for i, s in enumerate(NOV_TO_JUL)}


# --- the contract rule --------------------------------------------------------------------------------

@pytest.mark.parametrize(("year", "month", "expiry"), [
    (2026, 11, date(2026, 11, 18)), (2026, 12, date(2026, 12, 16)), (2027, 1, date(2027, 1, 20)),
    (2027, 2, date(2027, 2, 17)), (2027, 3, date(2027, 3, 17)), (2027, 4, date(2027, 4, 21)),
    (2027, 6, date(2027, 6, 16)), (2027, 7, date(2027, 7, 21)),
])
def test_expiry_matches_the_cfe_settlement_files_calendar(year, month, expiry):
    assert vx.expiry(year, month) == expiry


def test_a_holiday_moved_expiry_is_not_modelled_and_says_so():
    # VX/K7 settles 2027-05-18 in CFE's file (the third Friday of June 2027 is a holiday); the rule here
    # has no holiday calendar and computes the 19th — that day's missing front level refuses instead.
    assert vx.expiry(2027, 5) == date(2027, 5, 19)


def test_the_front_is_the_first_contract_not_yet_expired_and_expiry_day_excludes_it():
    assert vx.curve_months(date(2026, 10, 20))[0] == (2026, 10)
    assert vx.curve_months(date(2026, 10, 21))[0] == (2026, 11)   # expiry day: settled at the open
    assert vx.curve_months(TODAY) == [(2026, 11), (2026, 12)] + [(2027, m) for m in range(1, 8)]


def test_the_third_wednesday_rule_is_gone_july_2026_keeps_the_trading_july_contract():
    # Third Wednesday 2026-07-15, expiry 2026-07-22: the old library rule dropped July from the 16th.
    assert vx.curve_months(date(2026, 7, 17))[0] == (2026, 7)
    assert vx.curve_months(date(2026, 7, 22))[0] == (2026, 8)


def test_a_december_after_expiry_labels_the_next_year():
    months = vx.curve_months(date(2026, 12, 20))
    assert months[0] == (2027, 1) and months[-1] == (2027, 9)


# --- the current curve --------------------------------------------------------------------------------

def test_the_current_curve_reads_the_same_endpoints_and_field_the_old_library_read():
    seen: list = []
    points = vx.current_curve(today=TODAY, now=NOW, opener=_opener(_quotes(LISTED), seen))
    # all twelve month symbols, so the contracts are chosen from the session, not the clock
    assert sorted(u.rsplit("/", 1)[-1] for u in seen) == sorted(f"_{vx.symbol_for(m)}.json" for m in range(1, 13))
    assert all(u.startswith("https://cdn.cboe.com/api/global/delayed_quotes/quotes/") for u in seen)
    assert [p["symbol"] for p in points] == NOV_TO_JUL
    assert [p["expiration"] for p in points][:3] == ["2026-11", "2026-12", "2027-01"]
    assert [p["price"] for p in points] == list(LISTED.values())
    assert {p["trading_date"] for p in points} == {"2026-10-27"}
    assert {p["price_basis"] for p in points} == {vx.PRICE_BASIS}
    assert points[0]["fetched_at"] == NOW.isoformat()


def test_an_unlisted_ninth_month_ends_the_curve_at_eight_never_its_frozen_old_level():
    listed = {s: LISTED[s] for s in NOV_TO_JUL[:8]}
    points = vx.current_curve(today=TODAY, now=NOW, opener=_opener(_quotes(listed)))
    assert [p["symbol"] for p in points] == NOV_TO_JUL[:8]
    assert 15.9 not in [p["price"] for p in points]


def test_fewer_than_eight_listed_months_refuses():
    listed = {s: LISTED[s] for s in NOV_TO_JUL[:7]}
    with pytest.raises(vx.CboeVxUnavailable) as exc:
        vx.current_curve(today=TODAY, now=NOW, opener=_opener(_quotes(listed)))
    assert exc.value.kind == "missing_tenor"


def test_a_frozen_level_inside_the_curve_refuses_rather_than_skipping_it():
    listed = {s: LISTED[s] for s in NOV_TO_JUL if s != "UZH"}
    with pytest.raises(vx.CboeVxUnavailable) as exc:
        vx.current_curve(today=TODAY, now=NOW, opener=_opener(_quotes(listed)))
    assert exc.value.kind == "missing_tenor" and "UZH" in exc.value.detail


def test_a_front_without_a_level_for_the_session_refuses_and_names_the_gap():
    listed = {s: LISTED[s] for s in NOV_TO_JUL if s != "UZX"}
    with pytest.raises(vx.CboeVxUnavailable) as exc:
        vx.current_curve(today=TODAY, now=NOW, opener=_opener(_quotes(listed)))
    assert exc.value.kind == "missing_tenor"
    assert "UZX" in exc.value.detail and "UZZ" in exc.value.detail
    # positive control: the same fixture with the front at the session is a 9-month curve
    assert len(vx.current_curve(today=TODAY, now=NOW, opener=_opener(_quotes(LISTED)))) == 9


@pytest.mark.parametrize(("today", "served"), [(date(2026, 11, 1), True), (date(2026, 11, 2), False)])
def test_the_session_may_be_five_days_old_not_six(today, served):
    if served:
        assert len(vx.current_curve(today=today, now=NOW, opener=_opener(_quotes(LISTED)))) == 9
    else:
        with pytest.raises(vx.CboeVxUnavailable) as exc:
            vx.current_curve(today=today, now=NOW, opener=_opener(_quotes(LISTED)))
        assert exc.value.kind == "stale"


def test_a_session_after_tomorrow_is_malformed():
    with pytest.raises(vx.CboeVxUnavailable) as exc:
        vx.current_curve(today=date(2026, 10, 25), now=NOW, opener=_opener(_quotes(LISTED)))
    assert exc.value.kind == "malformed"


# The contracts come from the SESSION, never the wall clock (review B1): on an expiry day before Cboe's
# 4 PM refresh, and on the evening before it once UTC has rolled over, the session still holds the
# expiring contract.
EXPIRY = date(2026, 11, 18)          # VX/X6
DEC_TO_AUG = NOV_TO_JUL[1:] + ["UZQ"]


def test_on_an_expiry_day_before_the_refresh_the_session_keeps_the_expiring_front():
    points = vx.current_curve(today=EXPIRY, now=NOW,
                              opener=_opener(_quotes(LISTED, when="2026-11-17T16:00:00")))
    assert points[0]["symbol"] == "UZX" and points[0]["trading_date"] == "2026-11-17"
    assert len(points) == 9


def test_on_an_expiry_day_after_the_refresh_the_expired_front_is_off_the_curve():
    prices = {s: 19.0 + i * 0.2 for i, s in enumerate(DEC_TO_AUG)}
    answers = _quotes(prices, when="2026-11-18T16:00:00", frozen={"UZX": "2026-11-17T16:00:00"})
    points = vx.current_curve(today=EXPIRY, now=NOW, opener=_opener(answers))
    assert [p["symbol"] for p in points] == DEC_TO_AUG and points[0]["trading_date"] == "2026-11-18"


def test_current_and_dated_reads_of_the_same_session_build_the_same_curve():
    current = vx.current_curve(today=EXPIRY, now=NOW,
                               opener=_opener(_quotes(LISTED, when="2026-11-17T16:00:00")))
    rows = {s: {"2026-11-17": LISTED[s]} for s in NOV_TO_JUL}
    dated = vx.curve_on(date(2026, 11, 17), today=EXPIRY, now=NOW, opener=_opener(_histories(rows)))
    strip = [(p["symbol"], p["expiration"], p["price"], p["trading_date"]) for p in current]
    assert strip == [(p["symbol"], p["expiration"], p["price"], p["trading_date"]) for p in dated]


@pytest.mark.parametrize("bad", [0, -1.0, None, "n/a", float("nan")])
def test_a_missing_zero_negative_or_non_finite_level_refuses(bad):
    with pytest.raises(vx.CboeVxUnavailable) as exc:
        vx.current_curve(today=TODAY, now=NOW, opener=_opener(_quotes({**LISTED, "UZF": bad})))
    assert exc.value.kind == "invalid_price"


def test_a_quote_for_another_symbol_or_without_data_is_malformed():
    answers = _quotes(LISTED)
    answers["quotes/_UZZ.json"] = _quote("UZF", 20.0)
    with pytest.raises(vx.CboeVxUnavailable) as exc:
        vx.current_curve(today=TODAY, now=NOW, opener=_opener(answers))
    assert exc.value.kind == "malformed"
    answers["quotes/_UZZ.json"] = b"<html>not json</html>"
    with pytest.raises(vx.CboeVxUnavailable) as exc:
        vx.current_curve(today=TODAY, now=NOW, opener=_opener(answers))
    assert exc.value.kind == "malformed"


@pytest.mark.parametrize(("error", "kind"), [
    (urllib.error.HTTPError("u", 403, "Forbidden", {}, None), "http"),
    (urllib.error.URLError("down"), "transport"),
    (TimeoutError(), "transport"),
])
def test_transport_and_http_failures_are_typed_and_carry_no_url(error, kind):
    answers = _quotes(LISTED)
    answers["quotes/_UZG.json"] = error
    with pytest.raises(vx.CboeVxUnavailable) as exc:
        vx.current_curve(today=TODAY, now=NOW, opener=_opener(answers))
    assert exc.value.kind == kind and "cboe.com" not in str(exc.value)


# --- a prior date -------------------------------------------------------------------------------------

def _histories(rows: dict[str, dict[str, float]]) -> dict:
    out = {}
    for month in range(1, 13):
        s = vx.symbol_for(month)
        data = [{"date": d, "open": p, "high": p, "low": p, "close": str(p), "volume": "0.0"}
                for d, p in sorted(rows.get(s, {}).items())]
        out[f"historical/_{s}.json"] = {"timestamp": "2026-10-28 04:09:09", "data": data}
    return out


def _listed_on(day: str, symbols: list[str], base: float = 18.0) -> dict[str, dict[str, float]]:
    return {s: {day: base + i * 0.3} for i, s in enumerate(symbols)}


def test_a_prior_date_uses_the_latest_session_on_or_before_it():
    rows = _listed_on("2026-10-23", NOV_TO_JUL)
    points = vx.curve_on(date(2026, 10, 25), today=TODAY, now=NOW, opener=_opener(_histories(rows)))
    assert {p["trading_date"] for p in points} == {"2026-10-23"} and len(points) == 9


def test_a_prior_date_with_no_session_on_or_before_it_refuses_never_looks_ahead():
    rows = _listed_on("2026-10-23", NOV_TO_JUL)
    with pytest.raises(vx.CboeVxUnavailable) as exc:
        vx.curve_on(date(2026, 10, 20), today=TODAY, now=NOW, opener=_opener(_histories(rows)))
    assert exc.value.kind == "no_session"


def test_a_prior_session_too_far_back_is_stale():
    rows = _listed_on("2026-10-09", ["UZV"] + NOV_TO_JUL[:8])
    with pytest.raises(vx.CboeVxUnavailable) as exc:
        vx.curve_on(date(2026, 10, 20), today=TODAY, now=NOW, opener=_opener(_histories(rows)))
    assert exc.value.kind == "stale"


def test_on_an_expiry_day_the_expiring_month_is_off_the_curve():
    # 2026-10-21: October settled that morning and has no 4 PM level; the old library rule kept it and served 8.
    rows = _listed_on("2026-10-21", NOV_TO_JUL[:8])
    points = vx.curve_on(date(2026, 10, 21), today=TODAY, now=NOW, opener=_opener(_histories(rows)))
    assert points[0]["symbol"] == "UZX" and len(points) == 8


def test_a_dated_read_across_the_year_boundary_labels_the_next_year():
    jan_to_sep = ["UZF", "UZG", "UZH", "UZJ", "UZK", "UZM", "UZN", "UZQ", "UZU"]
    rows = _listed_on("2026-12-18", jan_to_sep)          # after the December contract's expiry (12-16)
    points = vx.curve_on(date(2026, 12, 20), today=date(2027, 1, 5), now=NOW, opener=_opener(_histories(rows)))
    assert points[0]["expiration"] == "2027-01" and points[-1]["expiration"] == "2027-09"
    assert {p["trading_date"] for p in points} == {"2026-12-18"}


def test_a_dated_gap_refuses():
    rows = _listed_on("2026-10-23", [s for s in NOV_TO_JUL if s != "UZH"])
    with pytest.raises(vx.CboeVxUnavailable) as exc:
        vx.curve_on(date(2026, 10, 23), today=TODAY, now=NOW, opener=_opener(_histories(rows)))
    assert exc.value.kind == "missing_tenor" and "UZH" in exc.value.detail


def test_a_prior_date_on_or_after_today_is_the_current_curve():
    points = vx.curve_on(TODAY, today=TODAY, now=NOW, opener=_opener(_quotes(LISTED)))
    assert [p["symbol"] for p in points] == NOV_TO_JUL


def test_a_history_row_without_a_date_is_malformed():
    answers = _histories(_listed_on("2026-10-23", NOV_TO_JUL))
    answers["historical/_UZX.json"]["data"].append({"close": "19.0"})
    with pytest.raises(vx.CboeVxUnavailable) as exc:
        vx.curve_on(date(2026, 10, 23), today=TODAY, now=NOW, opener=_opener(answers))
    assert exc.value.kind == "malformed"


# --- the surface ------------------------------------------------------------------------------------
# The route itself (`dataservices/term_structure.futures_curve` → this adapter) is pinned in
# `tests/test_term_structure_timeout.py`, so this file adds no reference into the retiring layer.

def test_every_refusal_kind_reads_as_a_stated_reason_not_a_generic_one():
    from services import degrade

    for kind in ("stale", "missing_tenor", "invalid_price", "malformed"):
        assert degrade.reason(vx.CboeVxUnavailable(kind, "x")) == degrade._BY_KIND[kind]
