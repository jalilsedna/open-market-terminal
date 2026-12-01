"""Replacement of the old data library: COT history and search on the CFTC's own Public Reporting API
(`providers/cftc/cot.py`).

**Contract captured from the route it replaces** (the old library's CFTC plugin, read to record the output
contract, not copied):

| | old (the library's CFTC COT call, futures only) | new |
|---|---|---|
| source | `publicreporting.cftc.gov` Legacy futures-only `6dca-aqww`, from 1995-01-01, `$order` report date ASC, `$limit` 1000000 | identical |
| filter | the code LIKE-matched against five columns (exact for a code) | `cftc_contract_market_code = '<code>'`; a free-text name is refused (no consumer passes one) |
| date | `report_date_as_yyyy_mm_dd` split at `T`, aliased `date` | identical |
| fields | lower-cased, `__`→`_`, ints; `noncomm_*`/`comm_*`/`nonrept_*` aliased to `non_commercial_*` … | identical for every field `services/cot.summarize` reads; other columns keep their CFTC names |
| search | grouped by contract, last 52 weeks, `code` = `CFTC_<code>`, `name`/`commodity`/`category`/`subcategory`/`units` | identical |

⚠️ Payloads are CONSTRUCTED in the documented SODA row shape (strings), not recordings. Network-free:
the boundary is `httpx.get`.
"""
from __future__ import annotations

import builtins
import sys

import pytest


def _socrata_row(day: str, nc_long: int, nc_short: int, c_long: int, c_short: int, oi: int) -> dict:
    """One Legacy row as SODA serves it: every value a string, date with a time part."""
    return {
        "id": f"260915088691F{day}", "market_and_exchange_names": "GOLD - COMMODITY EXCHANGE INC.",
        "report_date_as_yyyy_mm_dd": f"{day}T00:00:00.000", "yyyy_report_week_ww": "2026 Report Week 37",
        "contract_market_name": "GOLD", "cftc_contract_market_code": "088691", "cftc_market_code": "CMX",
        "open_interest_all": str(oi), "noncomm_positions_long_all": str(nc_long),
        "noncomm_positions_short_all": str(nc_short), "noncomm_postions_spread_all": "90000",
        "comm_positions_long_all": str(c_long), "comm_positions_short_all": str(c_short),
        "nonrept_positions_long_all": "30000", "nonrept_positions_short_all": "20000",
        "pct_of_oi_noncomm_long_all": "55.1", "conc_gross_le_4_tdr_long": "21.3",
        "contract_units": "(CONTRACTS OF 100 TROY OUNCES)", "futonly_or_combined": "FutOnly",
        "change_in_open_interest_all": "-1200", "empty_field": "",
    }


_ROWS = [_socrata_row("2026-09-08", 250000, 60000, 120000, 330000, 520000),
         _socrata_row("2026-09-01", 240000, 65000, 125000, 320000, 510000),
         _socrata_row("2026-09-15", 260000, 55000, 118000, 340000, 530000)]


class _Resp:
    def __init__(self, status=200, body=None):
        self.status_code, self._body = status, body

    def raise_for_status(self):
        import httpx

        if self.status_code >= 400:
            req = httpx.Request("GET", "https://example.invalid/")
            raise httpx.HTTPStatusError("x", request=req, response=httpx.Response(self.status_code, request=req))

    def json(self):
        if isinstance(self._body, Exception):
            raise self._body
        return self._body


@pytest.fixture
def http(monkeypatch):
    import httpx

    state: dict = {"resp": _Resp(body=_ROWS), "calls": []}

    def fake_get(url, params=None, headers=None, timeout=None, **kw):
        state["calls"].append({"url": url, "params": dict(params or {}), "headers": dict(headers or {})})
        if isinstance(state["resp"], BaseException):
            raise state["resp"]
        return state["resp"]

    monkeypatch.setattr(httpx, "get", fake_get)
    return state


@pytest.fixture(autouse=True)
def isolated(monkeypatch):
    import circuit
    from cache import store

    monkeypatch.delenv("CFTC_APP_TOKEN", raising=False)
    store.clear()
    circuit.reset()
    yield
    store.clear()
    circuit.reset()


def test_history_matches_the_old_contract(http):
    from dataservices import cot
    from providers.cftc import cot as cftc

    rows = cot.cot_history("CFTC_088691")
    assert [r["date"] for r in rows] == ["2026-09-01", "2026-09-08", "2026-09-15"], "report date, ascending"
    latest = rows[-1]
    assert latest["non_commercial_positions_long_all"] == 260000
    assert latest["commercial_positions_short_all"] == 340000
    assert latest["non_reportable_positions_long_all"] == 30000 and latest["open_interest_all"] == 530000
    assert latest["market_and_exchange_names"] == "GOLD - COMMODITY EXCHANGE INC."
    assert latest["pct_of_oi_noncomm_long_all"] == pytest.approx(0.551)
    assert latest["contract_units"] == "CONTRACTS OF 100 TROY OUNCES"
    assert latest["change_in_open_interest_all"] == -1200 and "empty_field" not in latest

    call = http["calls"][0]
    assert call["url"].endswith(f"/{cftc.LEGACY_FUTURES_ONLY}.json")
    assert "cftc_contract_market_code = '088691'" in call["params"]["$where"]
    assert "1995-01-01" in call["params"]["$where"] and call["params"]["$order"].endswith("ASC")


def test_summarize_is_identical_on_the_old_and_new_row_shapes(http):
    """Downstream: `services/cot.summarize` (the COT view, the positioning factor's input) on rows
    shaped the way the old library route delivered them vs the new adapter's rows."""
    from dataservices import cot
    from services import cot as svc

    new_rows = cot.cot_history("088691")
    old_rows = [{"date": r["date"], "market_and_exchange_names": r["market_and_exchange_names"],
                 "open_interest_all": r["open_interest_all"],
                 **{k: r[k] for k in (svc.NC_LONG, svc.NC_SHORT, svc.C_LONG, svc.C_SHORT, svc.NR_LONG, svc.NR_SHORT)}}
                for r in new_rows]
    assert svc.summarize(new_rows) == svc.summarize(old_rows)
    summary = svc.summarize(new_rows)
    assert summary["report_date"] == "2026-09-15" and summary["non_commercial"]["net"] == 205000
    assert summary["non_commercial"]["net_change_1w"] == 15000


def test_the_combined_report_is_a_different_dataset(http):
    from providers.cftc import cot as cftc

    cftc.cot_history("088691", futures_only=False)
    assert http["calls"][0]["url"].endswith(f"/{cftc.LEGACY_COMBINED}.json")


@pytest.mark.parametrize("bad", ["gold", "", "08;DROP", "CFTC_"])
def test_a_non_code_is_refused_before_any_request(http, bad):
    from providers.cftc import cot as cftc

    with pytest.raises(cftc.CftcError) as caught:
        cftc.cot_history(bad)
    assert caught.value.kind == "refused" and http["calls"] == []


def test_search_matches_the_old_contract(http):
    from dataservices import cot

    http["resp"] = _Resp(body=[
        {"cftc_contract_market_code": "088691", "contract_market_name": "GOLD", "commodity_name": "GOLD",
         "commodity_group_name": "NATURAL RESOURCES", "commodity_subgroup_name": "PRECIOUS METALS",
         "contract_units": "(CONTRACTS OF 100 TROY OUNCES)"},
        {"cftc_contract_market_code": "088691", "contract_market_name": "GOLD", "commodity_name": "GOLD"},
        {"cftc_contract_market_code": "08869A", "contract_market_name": "MICRO GOLD", "commodity_name": "GOLD"},
    ])
    out = cot.cot_search("gold")
    assert [r["code"] for r in out] == ["CFTC_088691", "CFTC_08869A"], "one per code, CFTC_ prefix kept"
    assert out[0] == {"code": "CFTC_088691", "name": "GOLD", "commodity": "GOLD", "category": "NATURAL RESOURCES",
                      "subcategory": "PRECIOUS METALS", "units": "CONTRACTS OF 100 TROY OUNCES"}
    where = http["calls"][0]["params"]["$where"]
    assert "'%GOLD%'" in where and "report_date_as_yyyy_mm_dd >" in where


def test_a_search_code_round_trips_into_history(http):
    """The search hands back `CFTC_<code>`; history must accept exactly that."""
    from providers.cftc import cot as cftc

    cftc.cot_history("CFTC_13874A")
    assert "= '13874A'" in http["calls"][0]["params"]["$where"]


def test_a_code_carrying_a_plus_is_accepted(http):
    from providers.cftc import cot as cftc

    cftc.cot_history("12460+")
    assert "= '12460+'" in http["calls"][0]["params"]["$where"]


def test_search_quotes_are_escaped(http):
    from providers.cftc import cot as cftc

    http["resp"] = _Resp(body=[])
    cftc.cot_search("o'hare")
    assert "O''HARE" in http["calls"][0]["params"]["$where"]


@pytest.mark.parametrize(("resp", "attr", "value"), [
    (_Resp(status=503), "status", 503), (_Resp(status=429), "status", 429),
    ("timeout", "transport", "ReadTimeout"), (_Resp(body=ValueError("x")), "kind", "malformed"),
    (_Resp(body={"error": True}), "kind", "malformed"),
])
def test_failures_are_typed(http, resp, attr, value):
    import httpx

    from providers.cftc import cot as cftc

    http["resp"] = httpx.ReadTimeout("slow") if resp == "timeout" else resp
    with pytest.raises(cftc.CftcError) as caught:
        cftc.cot_history("088691")
    assert getattr(caught.value, attr) == value


def test_the_app_token_is_a_header_never_a_query_parameter(http, monkeypatch):
    from providers.cftc import cot as cftc

    monkeypatch.setenv("CFTC_APP_TOKEN", "tok-secret")
    cftc.cot_history("088691")
    call = http["calls"][0]
    assert call["headers"] == {"X-App-Token": "tok-secret"}
    assert "tok-secret" not in str(call["params"])


def test_cot_works_with_the_removed_libraries_unimportable(http, monkeypatch):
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
    from services import cot as svc

    assert svc.positioning(code="088691")["report_date"] == "2026-09-15"
    assert attempts == []
