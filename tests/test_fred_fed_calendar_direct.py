"""Replacement of the old data library: FRED series, the H.15 yield curve and the economic calendar on
owned clients (`providers/fred/client.py`, `providers/fed_h15/client.py`).

**Contract captured from the routes they replace** (the old library's FRED and Federal Reserve plugins — read to record the
output contract, not copied):

| route | old output | new output |
|---|---|---|
| `economy.fred_series` | `{date, <SERIES_ID>: float}`, ascending, `"."` dropped, current vintage, `observation_start` from `start_date`, limit 100000 | identical |
| `fixedincome.government.yield_curve` (federal_reserve) | the Board's H.15 CSV; latest date; maturities `month_1…year_30`; `rate` = percent ÷ 100; `maturity_years` = months ÷ 12; `ND` → None | identical, same official URL |
| `economy.calendar` fred | **scraped the fred.stlouisfed.org releases web page**, date + time + release name + id | FRED's documented `releases/dates` API — date + release name + id; **no time of day** (the API has none) |

⚠️ The payloads below are CONSTRUCTED from each provider's documented shape, not recordings — offline
parity is not live parity (OPEN-VERIFY row). Network-free: the boundary is `httpx.get`.
"""
from __future__ import annotations

import builtins
import sys
from datetime import date, timedelta

import pytest


class _Resp:
    def __init__(self, status=200, json_body=None, text=""):
        self.status_code, self._json, self.text = status, json_body, text

    def raise_for_status(self):
        import httpx

        if self.status_code >= 400:
            req = httpx.Request("GET", "https://example.invalid/")
            raise httpx.HTTPStatusError("x", request=req, response=httpx.Response(self.status_code, request=req))

    def json(self):
        if self._json is None:
            raise ValueError("not json")
        return self._json


@pytest.fixture
def http(monkeypatch):
    """Route `httpx.get` by URL substring → a `_Resp` or an exception; record every call."""
    import httpx

    state: dict = {"routes": {}, "calls": []}

    def fake_get(url, params=None, timeout=None, **kw):
        state["calls"].append({"url": url, "params": dict(params or {}), "timeout": timeout})
        for needle, value in state["routes"].items():
            if needle in url:
                if isinstance(value, BaseException):
                    raise value
                return value
        raise AssertionError(f"unrouted URL {url}")

    monkeypatch.setattr(httpx, "get", fake_get)
    return state


@pytest.fixture
def keys(monkeypatch):
    import config

    monkeypatch.setenv("FRED_API_KEY", "fred-test-key")
    config.get_settings.cache_clear()
    yield
    config.get_settings.cache_clear()


@pytest.fixture(autouse=True)
def isolated():
    import circuit
    from cache import store

    store.clear()
    circuit.reset()
    yield
    store.clear()
    circuit.reset()


# --------------------------------------------------------------------------------------------- #
# FRED series
# --------------------------------------------------------------------------------------------- #

_OBS = {"observations": [
    {"realtime_start": "2026-09-17", "realtime_end": "2026-09-17", "date": "2026-09-12", "value": "4.10"},
    {"realtime_start": "2026-09-17", "realtime_end": "2026-09-17", "date": "2026-09-10", "value": "4.05"},
    {"realtime_start": "2026-09-17", "realtime_end": "2026-09-17", "date": "2026-09-11", "value": "."},
    {"realtime_start": "2026-09-17", "realtime_end": "2026-09-17", "date": "2026-09-15", "value": "4.20"},
]}


def test_fred_series_matches_the_old_contract(http, keys):
    from dataservices import macro

    http["routes"]["series/observations"] = _Resp(json_body=_OBS)
    rows = macro.fred_series("dgs10", start_date="2026-09-01")

    assert rows == [{"date": "2026-09-10", "DGS10": 4.05}, {"date": "2026-09-12", "DGS10": 4.10},
                    {"date": "2026-09-15", "DGS10": 4.20}], "ascending, '.' dropped, never zero-filled"
    params = http["calls"][0]["params"]
    assert params["series_id"] == "DGS10" and params["observation_start"] == "2026-09-01"
    assert params["limit"] == 100000 and params["file_type"] == "json"
    assert not any(k.startswith("realtime") for k in params), "current vintage: no realtime window sent"


def test_fred_series_without_a_start_asks_for_full_history(http, keys):
    from providers.fred import client as fred

    http["routes"]["series/observations"] = _Resp(json_body=_OBS)
    fred.series_observations("UNRATE")
    assert "observation_start" not in http["calls"][0]["params"]


def test_the_consumers_value_key_reads_the_new_rows(http, keys):
    """`services/macro._fred_value_key` picks the non-date column; `factor_history` reads rec[series_id]."""
    from dataservices import macro
    from services import macro as svc

    http["routes"]["series/observations"] = _Resp(json_body=_OBS)
    rows = macro.fred_series("DTWEXBGS")
    assert svc._fred_value_key(rows) == "DTWEXBGS"
    assert svc._series_change(rows, "DTWEXBGS")["value"] == 4.2


@pytest.mark.parametrize(("setup", "kind"), [
    ("nokey", "FredDisabled"), (400, 400), (429, 429), ("timeout", "ReadTimeout"), ("notjson", None),
    ("shape", None),
])
def test_fred_failures_are_typed_and_never_leak_the_key(http, monkeypatch, keys, setup, kind):
    import httpx

    from providers.fred import client as fred

    if setup == "nokey":
        import config
        monkeypatch.delenv("FRED_API_KEY", raising=False)
        config.get_settings.cache_clear()
    elif setup == "timeout":
        http["routes"]["series/observations"] = httpx.ReadTimeout("slow")
    elif setup == "notjson":
        http["routes"]["series/observations"] = _Resp(json_body=None)
    elif setup == "shape":
        http["routes"]["series/observations"] = _Resp(json_body={"error_code": 400})
    else:
        http["routes"]["series/observations"] = _Resp(status=setup)

    with pytest.raises((fred.FredError, fred.FredDisabled)) as caught:
        fred.series_observations("DGS10")
    exc = caught.value
    assert "fred-test-key" not in str(exc) and "api_key" not in str(exc)
    if kind == "FredDisabled":
        assert isinstance(exc, fred.FredDisabled)
    elif isinstance(kind, int):
        assert exc.status == kind
    elif kind:
        assert exc.transport == kind


def test_a_missing_fred_key_degrades_as_not_configured():
    from providers.fred import client as fred
    from services import degrade

    assert degrade.reason(fred.FredDisabled("FRED_API_KEY not set")) == \
        "provider not configured — add the key in Settings"


# --------------------------------------------------------------------------------------------- #
# H.15 yield curve
# --------------------------------------------------------------------------------------------- #

_H15 = "\n".join([
    '"Series Description","Market yield on U.S. Treasury securities at 1-month   constant maturity, quoted on investment basis"',
    '"Unit:","Percent:_Per_Year"',
    '"Multiplier:","1"',
    '"Currency:","NA"',
    '"Unique Identifier: ","H15/H15/RIFLGFCM01_N.B"',
    '"Time Period","RIFLGFCM01_N.B","RIFLGFCM03_N.B","RIFLGFCM06_N.B","RIFLGFCY01_N.B","RIFLGFCY02_N.B",'
    '"RIFLGFCY03_N.B","RIFLGFCY05_N.B","RIFLGFCY07_N.B","RIFLGFCY10_N.B","RIFLGFCY20_N.B","RIFLGFCY30_N.B"',
    "2026-09-14,4.30,4.25,4.10,3.95,3.60,3.55,3.60,3.75,4.02,4.45,4.49",
    "2026-09-15,4.31,4.26,4.11,3.96,3.61,3.56,3.61,3.76,4.03,4.46,ND",
    "2026-09-16,ND,ND,ND,ND,ND,ND,ND,ND,ND,ND,ND",
])


def test_yield_curve_matches_the_old_contract(http):
    from dataservices import macro
    from providers.fed_h15 import client as fed_h15

    http["routes"]["datadownload/Output.aspx"] = _Resp(text=_H15)
    rows = macro.yield_curve()

    assert [r["maturity"] for r in rows] == list(fed_h15.MATURITIES)
    assert {r["date"] for r in rows} == {"2026-09-15"}, "latest date WITH a value; an all-ND row is skipped"
    ten = next(r for r in rows if r["maturity"] == "year_10")
    assert ten["rate"] == pytest.approx(0.0403) and ten["maturity_years"] == 10.0
    assert next(r for r in rows if r["maturity"] == "month_3")["maturity_years"] == 0.25
    assert rows[-1]["rate"] is None, "ND is None, never zero"
    assert http["calls"][0]["url"] == fed_h15.URL and "rel=H15" in fed_h15.URL


def test_the_rates_panel_reads_the_new_curve_unchanged(http, monkeypatch):
    """Downstream: 2Y / 10Y / 2s10s exactly as `_rates_panel` computed them from the old rows."""
    from providers.fed_h15 import client as fed_h15
    from services import macro as svc

    rows = fed_h15.parse(_H15)
    monkeypatch.setattr(svc.macro, "yield_curve", lambda: rows)
    panel = svc._rates_panel()
    assert panel["two_year_pct"] == 3.61 and panel["ten_year_pct"] == 4.03
    assert panel["spread_2s10s_bps"] == 42.0 and panel["curve_date"] == "2026-09-15"
    assert len(panel["curve"]) == 10, "the ND 30-year point is excluded, not plotted at zero"


@pytest.mark.parametrize("text", ["", "<html>maintenance</html>", _H15.split('"Time Period"')[0],
                                  _H15.rsplit("\n", 3)[0] + "\n"])
def test_an_unusable_h15_download_raises_instead_of_returning_a_curve(text):
    from providers.fed_h15 import client as fed_h15

    with pytest.raises(fed_h15.FedH15Error):
        fed_h15.parse(text)


def test_h15_http_failures_are_typed(http):
    import httpx

    from providers.fed_h15 import client as fed_h15

    http["routes"]["datadownload/Output.aspx"] = _Resp(status=503)
    with pytest.raises(fed_h15.FedH15Error) as caught:
        fed_h15.yield_curve()
    assert caught.value.status == 503
    http["routes"]["datadownload/Output.aspx"] = httpx.ConnectTimeout("slow")
    with pytest.raises(fed_h15.FedH15Error) as caught:
        fed_h15.yield_curve()
    assert caught.value.transport == "ConnectTimeout"


# --------------------------------------------------------------------------------------------- #
# Economic calendar
# --------------------------------------------------------------------------------------------- #

_IN_1 = (date.today() + timedelta(days=1)).isoformat()
_IN_2 = (date.today() + timedelta(days=2)).isoformat()
_FRED_CAL = {"release_dates": [
    {"release_id": 50, "release_name": "Employment Situation", "date": _IN_2},
    {"release_id": 21, "release_name": "H.8 Assets and Liabilities of Commercial Banks", "date": _IN_1},
    {"release_id": 99, "release_name": "Out of window", "date": (date.today() + timedelta(days=200)).isoformat()},
]}


def test_the_calendar_is_fred_release_dates(http, keys):
    """FRED's release schedule — the calendar's one source since a rated vendor was retired."""
    from dataservices import macro

    http["routes"]["releases/dates"] = _Resp(json_body=_FRED_CAL)
    events = macro.economic_calendar(7)

    assert [e["event"] for e in events] == ["H.8 Assets and Liabilities of Commercial Banks",
                                           "Employment Situation"], "in window, date order"
    assert all(e["source_provider"] == "fred" and e["country"] is None for e in events), "a FRED release names no country"
    assert all(e["importance"] is None and e["importance_rated"] is False for e in events), "#1313"
    params = next(c["params"] for c in http["calls"] if "releases/dates" in c["url"])
    assert params["include_release_dates_with_no_data"] == "true", "without it future dates never appear"


def test_both_calendar_providers_failing_raises_the_last_reason(http, keys):
    from dataservices import macro
    from providers.fred import client as fred

    http["routes"]["economic-calendar"] = _Resp(status=403)
    http["routes"]["releases/dates"] = _Resp(status=500)
    with pytest.raises(fred.FredError):
        macro.economic_calendar(7)


# --------------------------------------------------------------------------------------------- #
# Neither the old data library nor Yahoo
# --------------------------------------------------------------------------------------------- #

def test_every_macro_read_works_with_the_removed_libraries_unimportable(http, keys, monkeypatch):
    attempts: list[str] = []
    real_import = builtins.__import__

    def refuse(name, *a, **k):
        if name.split(".")[0] in ("openbb", "yfinance"):
            attempts.append(name)
            raise ModuleNotFoundError(name)
        return real_import(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", refuse)
    for mod in ("openbb", "yfinance"):
        monkeypatch.setitem(sys.modules, mod, None)
    from dataservices import macro

    http["routes"].update({"series/observations": _Resp(json_body=_OBS),
                           "datadownload/Output.aspx": _Resp(text=_H15),
                           "releases/dates": _Resp(json_body=_FRED_CAL)})
    assert macro.fred_series("DGS10") and macro.yield_curve() and macro.economic_calendar(7)
    assert attempts == []


def test_macro_py_no_longer_reaches_the_old_data_layer():
    import ast
    import pathlib

    tree = ast.parse((pathlib.Path(__file__).resolve().parents[1] / "dataservices" / "macro.py").read_text(encoding="utf-8"))
    names = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
    imports = {n.module or "" for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
    assert "get_obb" not in names and "obb_layer.client" not in imports


def test_the_calendar_route_names_the_provider_that_served(monkeypatch):
    """`GET /macro/calendar` said a retired vendor served, whatever served — every FRED-served calendar was
    mislabelled."""
    from app.routers import macro as router

    monkeypatch.setattr(router.macro, "calendar", lambda days_ahead=7: {"events": [{}], "count": 1,
                                                                        "provider": "fred"})
    assert router.economic_calendar(None, 7).provider == "fred"
    monkeypatch.setattr(router.macro, "calendar", lambda days_ahead=7: {"events": [], "count": 0,
                                                                        "provider": None})
    assert router.economic_calendar(None, 7).provider.startswith("none")


# --------------------------------------------------------------------------------------------- #
# the 1000-row cap and the every-day "FOMC Press Release" row (box read 2026-11-23)
# --------------------------------------------------------------------------------------------- #


def _paged_get(monkeypatch, pages):
    """Serve `pages[offset // 1000]` from `fred._get` and record each offset."""
    from providers.fred import client as fred

    offsets: list = []

    def fake_get(path, **params):
        offsets.append(params["offset"])
        return {"release_dates": pages[params["offset"] // 1000]}

    monkeypatch.setattr(fred, "_get", fake_get)
    return offsets


def test_release_dates_reads_every_page_past_the_1000_row_cap(monkeypatch):
    from providers.fred import client as fred

    day = date.today().isoformat()
    full = [{"release_id": i, "release_name": f"R{i}", "date": day} for i in range(1000)]
    tail = [{"release_id": 5000, "release_name": "After the cap", "date": day}]
    offsets = _paged_get(monkeypatch, [full, tail])
    rows = fred.release_dates(day, day)
    assert offsets == [0, 1000]
    assert len(rows) == 1001 and "After the cap" in {r["event"] for r in rows}


def test_release_dates_raises_instead_of_returning_a_cut_list(monkeypatch):
    from providers.fred import client as fred

    day = date.today().isoformat()
    full = [{"release_id": i, "release_name": f"R{i}", "date": day} for i in range(1000)]
    _paged_get(monkeypatch, [full] * fred._RELEASE_DATES_MAX_PAGES)
    with pytest.raises(fred.FredError):
        fred.release_dates(day, day)


def _rows(release_id, name, days):
    return [{"date": d, "event": name, "release_id": release_id} for d in days]


@pytest.mark.parametrize("days_ahead", [1, 7, 60])
def test_a_release_listed_on_every_day_is_not_shown_as_an_event(monkeypatch, days_ahead):
    from dataservices import macro

    today = date.today()
    span = max(days_ahead, 6)
    every = [(today + timedelta(days=i)).isoformat() for i in range(span + 1)]
    weekdays = [d for d in every if date.fromisoformat(d).weekday() < 5]
    seen: dict = {}

    def fake_release_dates(start, end):
        seen["span"] = (start, end)
        return (_rows(101, "FOMC Press Release", every) + _rows(21, "H.15 Selected Interest Rates", weekdays)
                + _rows(50, "Employment Situation", [every[1]]))

    monkeypatch.setattr(macro.fred, "release_dates", fake_release_dates)
    events = macro.economic_calendar(days_ahead)
    names = {e["event"] for e in events}
    end = (today + timedelta(days=days_ahead)).isoformat()
    assert "FOMC Press Release" not in names, "an every-day row is a placeholder, not an FOMC date"
    # A short window that starts on a Saturday holds no weekday. Then the weekday-only
    # release has no row in the window, so it cannot show.
    if any(d <= end for d in weekdays):
        assert "H.15 Selected Interest Rates" in names, "a weekday-only release is real and stays"
    else:
        assert "H.15 Selected Interest Rates" not in names
    assert "Employment Situation" in names
    assert all(e["date"] <= end for e in events), "rows after the asked window are removed"
    assert seen["span"][1] >= (today + timedelta(days=6)).isoformat(), "the read covers a full week"


def test_release_dates_stops_on_an_empty_page_after_exactly_1000_rows(monkeypatch):
    from providers.fred import client as fred

    day = date.today().isoformat()
    full = [{"release_id": i, "release_name": f"R{i}", "date": day} for i in range(1000)]
    offsets = _paged_get(monkeypatch, [full, []])
    assert len(fred.release_dates(day, day)) == 1000 and offsets == [0, 1000]


def _flaky_get(monkeypatch, failures):
    """`fred._get` raises each error in `failures` once, in order, then answers one short page."""
    from providers.fred import client as fred

    calls: list = []

    def fake_get(path, **params):
        calls.append(params.get("_timeout"))
        if len(calls) <= len(failures):
            raise failures[len(calls) - 1]
        return {"release_dates": [{"release_id": 1, "release_name": "R1", "date": date.today().isoformat()}]}

    monkeypatch.setattr(fred, "_get", fake_get)
    return calls


def test_a_hung_release_dates_page_is_tried_once_more(monkeypatch):
    """Box 2026-11-23: 1 call in 14 hung past 15 s, and the 60-day calendar answered ok False."""
    from providers.fred import client as fred

    day = date.today().isoformat()
    calls = _flaky_get(monkeypatch, [fred.FredError("releases/dates: ReadTimeout", transport="ReadTimeout")])
    assert [r["event"] for r in fred.release_dates(day, day)] == ["R1"]
    assert calls == [fred._RELEASE_DATES_TIMEOUT_S] * 2, "the page timeout, one retry"


def test_two_hangs_in_a_row_raise(monkeypatch):
    from providers.fred import client as fred

    day = date.today().isoformat()
    hang = fred.FredError("releases/dates: ReadTimeout", transport="ReadTimeout")
    calls = _flaky_get(monkeypatch, [hang, hang])
    with pytest.raises(fred.FredError):
        fred.release_dates(day, day)
    assert len(calls) == 2, "one retry only"


def test_an_http_error_status_is_not_retried(monkeypatch):
    from providers.fred import client as fred

    day = date.today().isoformat()
    calls = _flaky_get(monkeypatch, [fred.FredError("releases/dates: HTTP 500", status=500)])
    with pytest.raises(fred.FredError):
        fred.release_dates(day, day)
    assert len(calls) == 1


def test_a_slow_release_dates_answer_is_waited_for(monkeypatch):
    """Box 2026-11-23 after the #2108 deploy: 33 releases/dates reads all answered. The slowest took
    16.6 s. One read failed twice at 5 s each (10.1 s), and the calendar lost FRED. FRED is slow, not
    silent: the page timeout must be longer than the slowest measured answer."""
    from providers.fred import client as fred

    slowest_measured_answer_s = 16.6
    assert fred._RELEASE_DATES_TIMEOUT_S > slowest_measured_answer_s
    calls = _flaky_get(monkeypatch, [])
    day = date.today().isoformat()
    fred.release_dates(day, day)
    assert calls == [fred._RELEASE_DATES_TIMEOUT_S], "the page read uses this timeout"
