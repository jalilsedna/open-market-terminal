"""The BIS `WS_CBPOL` adapter: CSV parse, typed errors, no URL in a message.
Network-free: the boundary is `httpx.get`."""
from __future__ import annotations

import httpx
import pytest

from providers.bis import client as bis

# The `detail=dataonly` shape measured on stats.bis.org 2026-11-13.
CSV = """FREQ,REF_AREA,TIME_PERIOD,OBS_VALUE
D,JP,2026-11-10,1.25
D,JP,2026-11-09,1.25
D,JP,2026-09-23,0.75
D,JP,2026-09-24,1.25
D,GB,2026-11-09,4.00
D,JP,2026-11-08,
D,JP,bad-date,1.25
"""


class _Resp:
    def __init__(self, text: str, status: int = 200) -> None:
        self.text, self.status_code = text, status

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            req = httpx.Request("GET", "https://example.invalid/")
            raise httpx.HTTPStatusError("x", request=req, response=httpx.Response(self.status_code, request=req))


def _route(monkeypatch, answer, calls: list):
    def fake_get(url, *, params=None, timeout=None, headers=None):
        calls.append({"url": url, "params": params, "headers": headers})
        if isinstance(answer, Exception):
            raise answer
        return answer
    monkeypatch.setattr(httpx, "get", fake_get)


def test_parse_keeps_the_requested_area_sorted_oldest_first_and_drops_bad_rows():
    rows = bis.parse_csv(CSV, "JP")
    assert rows == [{"date": "2026-09-23", "rate": 0.75}, {"date": "2026-09-24", "rate": 1.25},
                    {"date": "2026-11-09", "rate": 1.25}, {"date": "2026-11-10", "rate": 1.25}]
    assert bis.parse_csv("", "JP") == []          # the empty body measured once for JP: no rows, no error
    assert bis.parse_csv("   \n", "JP") == []
    with pytest.raises(bis.BisError, match="unexpected CSV columns"):
        bis.parse_csv("a,b\n1,2\n", "JP")


def test_policy_rate_sends_one_area_dataonly_csv_and_our_user_agent(monkeypatch):
    calls: list = []
    _route(monkeypatch, _Resp(CSV), calls)
    rows = bis.policy_rate("jp", start_date="2026-05-01")
    assert rows[-1] == {"date": "2026-11-10", "rate": 1.25}
    assert calls[0]["url"] == "https://stats.bis.org/api/v1/data/WS_CBPOL/D.JP/all"
    assert calls[0]["params"] == {"format": "csv", "detail": "dataonly", "startPeriod": "2026-05-01"}
    assert calls[0]["headers"]["User-Agent"] == "market-terminal/1.0"
    _route(monkeypatch, _Resp(CSV), calls)
    bis.policy_rate("JP")
    assert "startPeriod" not in calls[1]["params"]


def test_http_404_is_a_typed_error_without_the_url(monkeypatch):
    _route(monkeypatch, _Resp("", 404), [])
    with pytest.raises(bis.BisError) as info:
        bis.policy_rate("ZZ")
    assert info.value.status == 404 and info.value.transport is None
    assert str(info.value) == "WS_CBPOL D.ZZ: HTTP 404"
    assert "stats.bis.org" not in str(info.value)


def test_transport_failure_is_a_typed_error_without_the_url(monkeypatch):
    _route(monkeypatch, httpx.ConnectTimeout("timed out https://stats.bis.org/secret"), [])
    with pytest.raises(bis.BisError) as info:
        bis.policy_rate("US")
    assert info.value.transport == "ConnectTimeout" and info.value.status is None
    assert str(info.value) == "WS_CBPOL D.US: ConnectTimeout"


def test_an_html_body_is_a_typed_error_and_a_header_only_csv_is_no_rows(monkeypatch):
    """Review S3: a 200 with an HTML page (an edge block) never becomes rows."""
    _route(monkeypatch, _Resp("<html><body>blocked</body></html>"), [])
    with pytest.raises(bis.BisError, match="unexpected CSV columns"):
        bis.policy_rate("US")
    _route(monkeypatch, _Resp("FREQ,REF_AREA,TIME_PERIOD,OBS_VALUE" + chr(10)), [])
    assert bis.policy_rate("US") == []


def test_a_malformed_area_is_refused_before_any_request(monkeypatch):
    calls: list = []
    _route(monkeypatch, _Resp(CSV), calls)
    with pytest.raises(bis.BisError):
        bis.policy_rate("D.JP+D.GB")
    assert calls == []


def test_macro_data_service_forwards_to_the_adapter(monkeypatch):
    from dataservices import macro

    seen = {}

    def fake(ref_area, *, start_date=None):
        seen.update(ref_area=ref_area, start_date=start_date)
        return [{"date": "2026-11-10", "rate": 3.875}]
    monkeypatch.setattr(macro.bis, "policy_rate", fake)
    assert macro.bis_policy_rate.__wrapped__.__wrapped__("US", start_date="2026-05-01") == [
        {"date": "2026-11-10", "rate": 3.875}]
    assert seen == {"ref_area": "US", "start_date": "2026-05-01"}
