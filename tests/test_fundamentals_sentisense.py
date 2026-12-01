"""The fundamentals dashboard on SentiSense.

SentiSense is the only source (the `fundamentals_source` selector was removed). The board is
built from nine reads whose field shapes were measured on the box on 2026-11-09 (AAPL). Network-free: the
data service is replaced.
"""
from __future__ import annotations

import datetime as dt

import pytest

import config
from services import fundamentals

TODAY = dt.datetime.now(dt.UTC).date()
LAST_END = TODAY - dt.timedelta(days=40)


def _quarter(i: int, revenue: float = 100.0) -> dict:
    end = LAST_END - dt.timedelta(days=91 * i)
    return {"fiscalPeriod": ["Q4", "Q3", "Q2", "Q1"][i % 4], "fiscalYear": str(2026 - i // 4),
            "filingDate": end.isoformat(), "periodEndDate": end.isoformat(), "periodMonths": 3,
            "revenue": revenue, "grossProfit": 45.0, "operatingIncome": 30.0, "netIncome": 25.0,
            "epsDiluted": 1.0, "totalEquity": 100.0, "currentAssets": 150.0, "currentLiabilities": 100.0,
            "debt": 50.0, "peRatio": None, "roe": None}


def _answers() -> dict:
    return {
        "profile": lambda: {"payload": {"ticker": "AAPL", "name": "Apple Inc.", "sector": "Technology",
                                        "industry": "Consumer Electronics", "ceo": "Tim Cook", "employees": 1,
                                        "marketCap": 1900.0}},
        "quote": lambda: {"payload": {"ticker": "AAPL", "currentPrice": 200.0, "marketCap": 2000.0,
                                      "timestamp": 1, "week52High": 260.0, "week52Low": 160.0}},
        "fundamentals_current": lambda: {"payload": {"available": True, "peTTM": 30.0, "psTTM": 8.0,
                                                     "epsTTM": 6.0, "currentPrice": 200.0, "quartersIncluded": 4}},
        "fundamentals_history": lambda: {"payload": {"periods": [_quarter(0, 110.0)] + [_quarter(i) for i in range(1, 6)]}},
        "consensus": lambda: {"payload": {"data": {"currentPrice": 200.0, "targetMean": 240.0, "numberOfAnalysts": 40,
                                                   "consensusLabel": "Buy", "updatedAt": TODAY.isoformat()}}},
        "calendar_for": lambda: {"payload": {"data": {"earnings": [
            {"earningsDate": (TODAY + dt.timedelta(days=10)).isoformat(), "confirmed": True,
             "estimatedEps": 1.5, "actualEps": None}]}}},
        "estimates": lambda: {"payload": {"data": {"estimates": [{"periodLabel": "Q1"}], "surprises": []}}},
        "similar": lambda: {"payload": [{"symbol": "MSFT", "name": "Microsoft"}]},
        "analyst_actions": lambda: {"payload": {"data": [
            {"ticker": "AAPL", "actionDate": (TODAY - dt.timedelta(days=5)).isoformat(), "firm": "Bernstein",
             "toGrade": "Buy", "fromGrade": "Buy", "actionType": "REITERATE"},
            {"ticker": "AAPL", "actionDate": (TODAY - dt.timedelta(days=200)).isoformat(), "firm": "Old",
             "toGrade": "Sell", "fromGrade": "Hold", "actionType": "DOWNGRADE"}]}},
    }


@pytest.fixture(autouse=True)
def isolated():
    fundamentals._SS_STOPPED_UNTIL = 0.0
    fundamentals._SS_CACHE.clear()
    config.get_settings.cache_clear()
    yield
    fundamentals._SS_CACHE.clear()
    config.get_settings.cache_clear()


@pytest.fixture
def vendor(monkeypatch):
    from dataservices import sentisense as ss

    calls: list[str] = []
    answers = _answers()

    def stub(name):
        def fn(*_a, **_k):
            calls.append(name)
            ans = answers[name]
            if isinstance(ans, BaseException):
                raise ans
            return ans()
        return fn

    for name in answers:
        monkeypatch.setattr(ss, name, stub(name))
    return {"calls": calls, "answers": answers}


def _on(monkeypatch):
    """SentiSense is the only source: nothing to select. Kept so the tests below read as before."""
    config.get_settings.cache_clear()


def test_the_selector_is_gone_and_the_dashboard_reads_sentisense(vendor):
    """No `fundamentals_source` setting, no typed retired answer."""
    assert "fundamentals_source" not in config.Settings.model_fields
    out = fundamentals.dashboard("AAPL")
    assert out["enabled"] is True and out["provider"] == "sentisense"
    assert vendor["calls"] != []


def test_sentisense_builds_the_board_from_the_vendor_and_labels_what_is_computed(monkeypatch, vendor):
    _on(monkeypatch)
    out = fundamentals.dashboard("aapl")
    assert out["enabled"] is True and out["provider"] == "sentisense" and out["errors"] == {}
    p = out["profile"]
    assert (p["name"], p["sector"], p["ceo"], p["market_cap"], p["price"]) == ("Apple Inc.", "Technology", "Tim Cook", 2000.0, 200.0)
    assert p["beta"] is None and out["segments"] is None and out["peers"] == [{"symbol": "MSFT", "name": "Microsoft"}]
    v = out["valuation"]
    assert (v["pe"], v["ps"], v["pb"]) == (30.0, 8.0, 20.0) and v["pe_median"] is None
    assert out["read"]["labels"]["valuation"] is None and out["read"]["labels"]["quality"] is None
    assert out["quality"]["gross_margin"] == pytest.approx(45.0 / 110.0)
    assert out["quality"]["roe"] == pytest.approx(1.0) and out["quality"]["debt_to_equity"] == pytest.approx(0.5)
    assert out["growth"]["revenue"] == pytest.approx(0.10) and out["read"]["labels"]["growth"] == "growing"
    assert out["analyst"]["upside"] == pytest.approx(0.20)
    assert out["earnings"]["days_away"] == 10 and out["earnings"]["confirmed"] is True
    assert out["analyst"]["actions"] == [{"date": (TODAY - dt.timedelta(days=5)).isoformat(), "firm": "Bernstein",
                                          "from": "Buy", "to": "Buy", "action": "REITERATE", "age_days": 5}]


def test_a_failed_actions_read_is_display_only(monkeypatch, vendor):
    _on(monkeypatch)
    vendor["answers"]["analyst_actions"] = RuntimeError("boom")
    out = fundamentals.dashboard("AAPL")
    assert "actions" in out["errors"] and out["analyst"]["actions"] is None
    assert out["analyst"]["upside"] == pytest.approx(0.20)


def test_negative_equity_gives_no_book_based_ratio(monkeypatch, vendor):
    _on(monkeypatch)
    rows = [_quarter(0, 110.0)] + [_quarter(i) for i in range(1, 6)]
    for r in rows:
        r["totalEquity"] = -50.0
    vendor["answers"]["fundamentals_history"] = lambda: {"payload": {"periods": rows}}
    out = fundamentals.dashboard("AAPL")
    assert out["valuation"]["pb"] is None and out["quality"]["roe"] is None and out["quality"]["debt_to_equity"] is None


def test_a_200_without_the_expected_key_is_an_error_and_keeps_only_the_short_ttl(monkeypatch, vendor):
    _on(monkeypatch)
    vendor["answers"]["consensus"] = lambda: {"payload": {"error": "x"}}
    out = fundamentals.dashboard("AAPL")
    assert "consensus" in out["errors"] and out["analyst"]["upside"] is None
    expires = fundamentals._SS_CACHE["AAPL"][0]
    import time
    assert expires - time.monotonic() <= fundamentals._SS_FAIL_TTL_S


def test_a_raised_read_names_its_block_and_gives_no_number(monkeypatch, vendor):
    _on(monkeypatch)
    vendor["answers"]["quote"] = RuntimeError("rate_limited")
    out = fundamentals.dashboard("AAPL")
    assert "quote" in out["errors"] and out["profile"]["price"] is None


@pytest.mark.parametrize("age,analysts", [(8, 40), (0, 2)])
def test_a_stale_or_thin_consensus_gives_no_upside(monkeypatch, vendor, age, analysts):
    _on(monkeypatch)
    vendor["answers"]["consensus"] = lambda: {"payload": {"data": {
        "currentPrice": 200.0, "targetMean": 240.0, "numberOfAnalysts": analysts, "consensusLabel": "Buy",
        "updatedAt": (TODAY - dt.timedelta(days=age)).isoformat()}}}
    out = fundamentals.dashboard("AAPL")
    assert out["analyst"]["upside"] is None and "consensus" in out["errors"]


def test_an_old_latest_quarter_gives_no_growth(monkeypatch, vendor):
    _on(monkeypatch)
    rows = [_quarter(i + 2, 110.0 if i == 0 else 100.0) for i in range(6)]
    vendor["answers"]["fundamentals_history"] = lambda: {"payload": {"periods": rows}}
    out = fundamentals.dashboard("AAPL")
    assert out["growth"]["revenue"] is None and out["read"]["labels"]["growth"] is None and "statements" in out["errors"]


def test_a_gap_inside_five_quarters_gives_no_growth_and_no_trailing_figure(monkeypatch, vendor):
    _on(monkeypatch)
    rows = [_quarter(0, 110.0)] + [_quarter(i) for i in range(2, 7)]
    vendor["answers"]["fundamentals_history"] = lambda: {"payload": {"periods": rows}}
    out = fundamentals.dashboard("AAPL")
    assert out["growth"]["revenue"] is None and out["quality"]["roe"] is None


def test_an_unconfirmed_earnings_date_raises_no_event_flag(monkeypatch, vendor):
    _on(monkeypatch)
    vendor["answers"]["calendar_for"] = lambda: {"payload": {"data": {"earnings": [
        {"earningsDate": (TODAY + dt.timedelta(days=5)).isoformat(), "confirmed": False}]}}}
    out = fundamentals.dashboard("AAPL")
    assert out["earnings"]["days_away"] is None and out["earnings"]["days_away_unconfirmed"] == 5
    assert not any("event risk" in f for f in out["read"]["flags"])


def test_a_clean_board_is_cached_and_returned_as_a_copy(monkeypatch, vendor):
    _on(monkeypatch)
    first = fundamentals.dashboard("AAPL")
    first["profile"]["name"] = "changed"
    second = fundamentals.dashboard("AAPL")
    assert second["profile"]["name"] == "Apple Inc." and len(vendor["calls"]) == 9


def test_a_vendor_stop_ends_every_further_read_for_a_minute(monkeypatch, vendor):
    from dataservices import sentisense as ss

    _on(monkeypatch)
    vendor["answers"]["profile"] = ss.SentisenseStopped("rate_limited", 429)
    out = fundamentals.dashboard("AAPL")
    assert vendor["calls"] == ["profile"] and "profile" in out["errors"] and len(out["errors"]) == 9
    fundamentals.dashboard("MSFT")
    assert vendor["calls"] == ["profile"]


def test_an_empty_statement_list_is_an_error(monkeypatch, vendor):
    _on(monkeypatch)
    vendor["answers"]["fundamentals_history"] = lambda: {"payload": {"periods": []}}
    out = fundamentals.dashboard("AAPL")
    assert "statements" in out["errors"]


def test_a_preview_answer_is_an_error(monkeypatch, vendor):
    _on(monkeypatch)
    vendor["answers"]["consensus"] = lambda: {"payload": {"isPreview": True, "data": {"targetMean": 1}}}
    out = fundamentals.dashboard("AAPL")
    assert "consensus" in out["errors"] and out["analyst"]["upside"] is None
