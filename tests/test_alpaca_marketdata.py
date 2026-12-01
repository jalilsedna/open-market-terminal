"""Alpaca market data adapter + entitlement probe.

Network-free: `httpx.get` is replaced; nothing here reaches Alpaca.
"""
from __future__ import annotations

from datetime import UTC, datetime

import pytest

import config


class _Resp:
    def __init__(self, status: int, body: object) -> None:
        self.status_code = status
        self._body = body

    def json(self) -> object:
        if isinstance(self._body, Exception):
            raise self._body
        return self._body


@pytest.fixture
def keyed(monkeypatch):
    monkeypatch.setenv("ALPACA_API_KEY", "PKTESTKEY0001")
    monkeypatch.setenv("ALPACA_API_SECRET", "secretvalue9999")
    config.get_settings.cache_clear()
    yield
    config.get_settings.cache_clear()


def _patch_get(monkeypatch, resp):
    import httpx

    seen: list[dict] = []

    def fake(url, headers=None, params=None, timeout=None):
        seen.append({"url": url, "headers": headers, "params": params})
        if isinstance(resp, Exception):
            raise resp
        return resp
    monkeypatch.setattr(httpx, "get", fake)
    return seen


def test_unconfigured_refuses_before_any_request(monkeypatch):
    from providers.alpaca import marketdata as md

    monkeypatch.delenv("ALPACA_API_KEY", raising=False)
    monkeypatch.delenv("ALPACA_API_SECRET", raising=False)
    config.get_settings.cache_clear()
    seen = _patch_get(monkeypatch, _Resp(200, {}))
    with pytest.raises(md.AlpacaDataError, match="not set"):
        md.get("/v1beta1/news")
    assert seen == []


def test_a_read_uses_the_data_host_and_the_paper_key_headers(monkeypatch, keyed):
    from providers.alpaca import marketdata as md

    seen = _patch_get(monkeypatch, _Resp(200, {"news": []}))
    assert md.get("/v1beta1/news", {"limit": 1}) == {"news": []}
    assert seen[0]["url"] == "https://data.alpaca.markets/v1beta1/news"
    assert seen[0]["headers"]["APCA-API-KEY-ID"] == "PKTESTKEY0001"
    assert seen[0]["headers"]["User-Agent"] == "market-terminal/1.0"


@pytest.mark.parametrize("status, hint", [(401, "credentials rejected"), (403, "not entitled"), (429, "rate-limited")])
def test_an_http_refusal_is_typed_with_a_fixed_hint_and_no_payload(monkeypatch, keyed, status, hint):
    from providers.alpaca import marketdata as md

    _patch_get(monkeypatch, _Resp(status, {"message": "secretvalue9999 https://data.alpaca.markets/x"}))
    with pytest.raises(md.AlpacaDataError) as caught:
        md.get("/v2/stocks/bars")
    text = str(caught.value)
    assert caught.value.status == status and hint in text
    assert "secretvalue9999" not in text and "https://" not in text


def test_a_live_key_is_refused_before_any_request(monkeypatch):
    """Owner, 2026-10-28: market data takes the PAPER key only — a live key (AK…) is never sent."""
    from providers.alpaca import marketdata as md

    monkeypatch.setenv("ALPACA_API_KEY", "AKLIVEKEY0001")
    monkeypatch.setenv("ALPACA_API_SECRET", "livesecret")
    config.get_settings.cache_clear()
    seen = _patch_get(monkeypatch, _Resp(200, {"news": []}))
    try:
        with pytest.raises(md.AlpacaDataError, match="PAPER key"):
            md.get("/v1beta1/news")
        assert seen == [] and not md.paper_key()
    finally:
        config.get_settings.cache_clear()


def test_a_transport_error_names_its_class_never_its_text(monkeypatch, keyed):
    from providers.alpaca import marketdata as md

    _patch_get(monkeypatch, ConnectionError("https://data.alpaca.markets/?key=PKTESTKEY0001"))
    with pytest.raises(md.AlpacaDataError) as caught:
        md.get("/v2/stocks/bars")
    assert str(caught.value) == "Alpaca data ConnectionError" and caught.value.status is None


def test_a_non_json_or_non_object_answer_is_refused(monkeypatch, keyed):
    from providers.alpaca import marketdata as md

    _patch_get(monkeypatch, _Resp(200, ValueError("bad")))
    with pytest.raises(md.AlpacaDataError, match="not JSON"):
        md.get("/v2/stocks/bars")
    _patch_get(monkeypatch, _Resp(200, ["a"]))
    with pytest.raises(md.AlpacaDataError, match="not an object"):
        md.get("/v2/stocks/bars")


def test_the_probe_measures_every_gap_it_names_and_only_gets_data():
    from providers.alpaca import probe

    rows = probe._probes(datetime(2026, 10, 28, 15, 0, tzinfo=UTC))
    paths = [p for _c, _g, p, _q in rows]
    assert all(p.startswith(("/v2/stocks/", "/v1beta1/", "/v1beta3/crypto/")) for p in paths)
    assert "/v1beta1/news" in paths and "/v1beta1/screener/stocks/most-actives" in paths
    assert not any("orders" in p or "account" in p for p in paths)   # data only: no Trading API
    sip = next(q for c, _g, _p, q in rows if "SIP" in c)
    assert sip["feed"] == "sip" and sip["end"] == "2026-10-28T14:40:00Z"   # outside the 15-min lock


def test_the_probe_reports_shape_never_content():
    from providers.alpaca import probe

    body = {"bars": {"SPY": [{"t": "2026-10-27T04:00:00Z", "o": 1, "c": 2},
                             {"t": "2026-10-28T04:00:00Z", "o": 3, "c": 4}]}}
    assert probe._shape(body) == (2, "2026-10-28T04:00:00Z", ["c", "o", "t"])
    news = {"news": [{"headline": "secret scoop", "created_at": "2026-10-28T10:00:00Z", "source": "benzinga"}]}
    n, newest, fields = probe._shape(news)
    assert (n, newest) == (1, "2026-10-28T10:00:00Z") and "secret scoop" not in str(fields)
    assert probe._symbols_served({"bars": {"ETH/USD": [{"t": "x"}], "BNB/USD": []}}) == ["ETH/USD"]
    # A 200 with none of the known containers is an unexpected shape (a FAILURE), never an empty answer.
    assert probe._shape({"message": "something else"}) is None
    assert probe._shape({"bars": {}}) == (0, None, [])


def test_the_probe_summary_and_exit_code_keep_ok_empty_and_failed_apart(monkeypatch, keyed, capsys):
    from providers.alpaca import marketdata as md
    from providers.alpaca import probe

    answers = iter([{"bars": {"SPY": [{"t": "2026-10-28T04:00:00Z"}]}}, {"bars": {}}, {"message": "?"}])

    def fake_get(path, params=None):
        try:
            return next(answers)
        except StopIteration:
            raise md.AlpacaDataError("Alpaca data HTTP 403 — not entitled", status=403) from None
    monkeypatch.setattr(md, "get", fake_get)
    rc = probe.main()
    out = capsys.readouterr().out
    assert rc == 2 and "1 ok · 1 empty · 8 failed" in out and "unexpected answer shape" in out

    monkeypatch.setattr(md, "get", lambda path, params=None: {"bars": {}})
    assert probe.main() == 3            # every row empty: never exit 0
