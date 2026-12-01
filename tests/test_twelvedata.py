"""Twelve Data provider — pure normalization + the FX/crypto fallback wiring. No network:
the HTTP boundary (`_get`) and the config are monkeypatched.
"""
from __future__ import annotations

import pytest

from providers.twelvedata import client as td

# this file pins the Twelve Data daily FX read.
pytestmark = pytest.mark.usefixtures("fx_daily_on_twelvedata")


def test_pair_normalization():
    assert td._pair("EURUSD") == "EUR/USD"
    assert td._pair("EUR/USD") == "EUR/USD"       # already-formatted passthrough
    assert td._pair("BTC-USD") == "BTC/USD"
    assert td._pair("XAUUSD") == "XAU/USD"         # spot gold
    assert td._pair("ETHUSDT") == "ETH/USDT"       # longest-suffix wins (USDT, not USD)
    assert td._pair("eurusd=x") == "EUR/USD"


_PAYLOAD = {  # Twelve Data returns newest-first; volume may be absent (spot FX)
    "status": "ok",
    "values": [
        {"datetime": "2026-07-22", "open": "1.10", "high": "1.12", "low": "1.09", "close": "1.11"},
        {"datetime": "2026-07-21", "open": "1.08", "high": "1.10", "low": "1.07", "close": "1.09",
         "volume": "5"},
    ],
}


def test_history_normalizes_and_sorts_ascending(monkeypatch):
    monkeypatch.setattr(td, "enabled", lambda: True)
    monkeypatch.setattr(td, "_get", lambda path, **k: _PAYLOAD)
    rows = td.history("EURUSD", asset="forex")
    assert [r["date"] for r in rows] == ["2026-07-21", "2026-07-22"]   # ascending
    assert rows[0]["close"] == 1.09 and rows[1]["high"] == 1.12
    assert rows[0]["volume"] == 5.0 and rows[1]["volume"] == 0.0        # absent → 0


def test_history_keyless_returns_empty(monkeypatch):
    monkeypatch.setattr(td, "enabled", lambda: False)
    called = {"n": 0}
    monkeypatch.setattr(td, "_get", lambda *a, **k: called.__setitem__("n", called["n"] + 1))
    assert td.history("EURUSD") == []
    assert called["n"] == 0                                             # never hits the network


def test_history_error_degrades_to_empty(monkeypatch):
    monkeypatch.setattr(td, "enabled", lambda: True)
    def _boom(*a, **k):
        raise RuntimeError("twelvedata error 429: out of credits")
    monkeypatch.setattr(td, "_get", _boom)
    assert td.history("BTC-USD", asset="crypto") == []                 # clean fallback, no raise


def test_check_reports_ok_and_error(monkeypatch):
    monkeypatch.setattr(td, "enabled", lambda: True)
    monkeypatch.setattr(td, "_get", lambda path, **k: {"symbol": "EUR/USD"})
    assert td.check()["ok"] is True
    monkeypatch.setattr(td, "_get", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("bad key")))
    r = td.check()
    assert r["ok"] is False and "bad key" in r["reason"]


#: Twelve Data's own `meta` for one EURGBP daily request, read on the box 2026-11-16.
EURGBP_META = {"symbol": "EUR/GBP", "interval": "1day", "currency_base": "Euro",
               "currency_quote": "British Pound", "type": "Physical Currency"}


def test_a_gbp_quoted_pair_proves_its_identity():
    """`QUOTE_NAMES` had no GBP, so every GBP-quoted pair failed identity, whatever Twelve
    Data answered. `/track-record` named EURGBP unpriced on the box."""
    assert td.identity_reasons("EURGBP", EURGBP_META, interval="1d", exchange=None) == []
    wrong = {**EURGBP_META, "currency_quote": "US Dollar"}
    assert td.identity_reasons("EURGBP", wrong, interval="1d", exchange=None) == [
        "identity: quote currency 'US Dollar', expected 'British Pound'"]


#: The same box read for the AUD and NZD quotes.
AUD_NZD_META = {
    "EURAUD": {"symbol": "EUR/AUD", "interval": "1day", "currency_base": "Euro",
               "currency_quote": "Australian Dollar", "type": "Physical Currency"},
    "AUDNZD": {"symbol": "AUD/NZD", "interval": "1day", "currency_base": "Australian Dollar",
               "currency_quote": "New Zealand Dollar", "type": "Physical Currency"},
}


@pytest.mark.parametrize("pair", sorted(AUD_NZD_META))
def test_aud_and_nzd_quoted_pairs_prove_their_identity(pair):
    assert td.identity_reasons(pair, AUD_NZD_META[pair], interval="1d", exchange=None) == []


def test_the_eurgbp_daily_read_is_served(monkeypatch):
    from dataservices import market

    bar = {"date": "2026-10-15", "open": 0.83, "high": 0.84, "low": 0.82, "close": 0.835}
    monkeypatch.setattr(market.twelvedata, "series", lambda *a, **k: ([bar], EURGBP_META))
    assert [r["close"] for r in market.fx_history("EURGBP")] == [0.835]


def test_fx_daily_reads_twelvedata_and_crypto_daily_reads_coinbase(monkeypatch):
    from dataservices import market

    # Daily FX has no other leg (§7 item 57): Twelve Data serves it, its answer's meta proving
    # the instrument and its bars validated (the full contract: tests/test_fx_history_validation.py).
    fx_meta = {"symbol": "EUR/USD", "interval": "1day", "currency_quote": "US Dollar"}
    bar = {"date": "2026-10-15", "open": 1.0, "high": 1.1, "low": 0.9, "close": 1.0}
    monkeypatch.setattr(market.twelvedata, "series", lambda *a, **k: ([bar], fx_meta))
    assert market.fx_history("EURUSD")[0]["close"] == 1.0

    # Daily crypto is Coinbase Exchange direct, never Twelve Data, verified by the
    # product record (the full contract: tests/test_crypto_usd_venue.py), every price finite (§7
    # item 60: tests/test_crypto_non_finite.py), dated as a daily bar is (§7 item 62:
    # tests/test_crypto_daily_integrity.py) — and only its COMPLETED days served: the newest bar is
    # forming (§7 item 65: test_crypto_completed_readers.py).
    monkeypatch.setattr(market.twelvedata, "series", lambda *a, **k: pytest.fail("Twelve Data asked"))
    sol = {"date": "2026-10-15", "open": 9, "high": 9, "low": 9, "close": 9}
    forming = {**sol, "date": "2026-10-16", "close": 9.5, "high": 9.5}
    monkeypatch.setattr(market.coinbase, "product", lambda symbol: {
        "id": "SOL-USD", "base_currency": "SOL", "quote_currency": "USD", "status": "online"})
    monkeypatch.setattr(market.coinbase, "daily_candles", lambda *a, **k: [sol, forming])
    assert [r["close"] for r in market.crypto_history("SOL-USD")] == [9]


def test_fx_intraday_is_twelvedata(monkeypatch):
    """A retired vendor's intraday chart was tried first; Twelve Data serves alone."""
    from cache.store import clear
    from dataservices import market

    clear()
    monkeypatch.setattr(market.twelvedata, "history",
                        lambda *a, **k: [{"date": "d", "close": 2.0}])
    rows = market.fx_intraday_yf("XAGUSD", interval="15m")
    assert rows[0]["close"] == 2.0 and rows[0]["_provider"] == "twelvedata"


# --- US equity daily (the `equity_history_provider = "twelvedata"` route) --------------------- #

#: The shape the box answered on 2026-10-22 for AAPL (a live coverage audit),
#: newest first as requested (`order=DESC`).
_AAPL_META = {"symbol": "AAPL", "interval": "1day", "currency": "USD", "exchange": "NASDAQ",
              "mic_code": "XNGS", "exchange_timezone": "America/New_York", "type": "Common Stock"}
_AAPL = {"meta": _AAPL_META, "status": "ok", "values": [
    {"datetime": "2026-10-21", "open": "339.35999", "high": "345.25", "low": "338.82999",
     "close": "343.98999", "volume": "35577700"},
    {"datetime": "2026-10-20", "open": "339.85999", "high": "343.059998", "low": "338.70001",
     "close": "339.5", "volume": "35851400"},
]}


def test_equity_daily_asks_once_for_split_adjusted_daily_bars_of_the_ticker_as_given(monkeypatch):
    seen: list = []
    monkeypatch.setattr(td, "_EQUITY_SPENT", [])
    monkeypatch.setattr(td, "enabled", lambda: True)
    monkeypatch.setattr(td, "_get", lambda path, **k: seen.append((path, k)) or _AAPL)
    rows, meta = td.equity_daily("aapl", start_date="2026-10-13")
    assert seen == [("time_series", {"symbol": "AAPL", "interval": "1day", "adjust": "splits",
                                     "start_date": "2026-10-13", "outputsize": 5000, "order": "DESC"})]
    assert [r["date"] for r in rows] == ["2026-10-20", "2026-10-21"]          # ascending
    assert rows[-1]["close"] == 343.98999 and meta == {**_AAPL_META, "_truncated": False}
    # A six-letter ticker is a ticker, never split into a currency pair the way `_pair` would.
    td.equity_daily("GOOGLE", start_date="2026-10-13")
    assert seen[-1][1]["symbol"] == "GOOGLE"


def test_equity_daily_is_strict_keyless_errors_and_unparseable_rows(monkeypatch):
    monkeypatch.setattr(td, "_EQUITY_SPENT", [])
    monkeypatch.setattr(td, "enabled", lambda: False)
    with pytest.raises(td.TwelveDataDisabled):
        td.equity_daily("AAPL", start_date="2026-10-13")
    monkeypatch.setattr(td, "enabled", lambda: True)
    monkeypatch.setattr(td, "_get", lambda *a, **k: (_ for _ in ()).throw(
        td.TwelveDataError("twelvedata error 429: limit", status=429)))
    with pytest.raises(td.TwelveDataError) as caught:
        td.equity_daily("AAPL", start_date="2026-10-13")
    assert caught.value.status == 429
    bad = {"meta": _AAPL_META, "values": [*_AAPL["values"], {"datetime": "2026-10-19", "close": "x"}]}
    monkeypatch.setattr(td, "_get", lambda *a, **k: bad)
    with pytest.raises(td.TwelveDataError) as caught:
        td.equity_daily("AAPL", start_date="2026-10-13")
    assert caught.value.transport == "malformed"         # a silently shorter series is a repair


def test_equity_identity_is_proven_by_the_answer_not_the_request():
    assert td.equity_identity_reasons("AAPL", _AAPL_META) == []
    assert td.equity_identity_reasons("SPY", {**_AAPL_META, "symbol": "SPY", "type": "ETF"}) == []
    for change, word in [({"symbol": "AAPL.L"}, "served"), ({"interval": "1week"}, "interval"),
                         ({"currency": "EUR"}, "currency"), ({"exchange_timezone": "Europe/London"},
                                                             "timezone"),
                         ({"type": "Depositary Receipt"}, "type")]:
        reasons = td.equity_identity_reasons("AAPL", {**_AAPL_META, **change})
        assert len(reasons) == 1 and word in reasons[0], (change, reasons)
    assert len(td.equity_identity_reasons("AAPL", {})) == 5


def test_equity_daily_keeps_a_missing_volume_missing_and_flags_a_cut_span(monkeypatch):
    monkeypatch.setattr(td, "_EQUITY_SPENT", [])
    monkeypatch.setattr(td, "enabled", lambda: True)
    no_volume = {"meta": _AAPL_META, "values": [{**_AAPL["values"][0], "volume": None},
                                                 _AAPL["values"][1]]}
    monkeypatch.setattr(td, "_get", lambda *a, **k: no_volume)
    rows, meta = td.equity_daily("AAPL", start_date="2026-10-13")
    assert rows[-1]["volume"] is None and rows[0]["volume"] == 35851400.0     # never a 0.0 filler
    full = {"meta": _AAPL_META, "values": [{**_AAPL["values"][0], "datetime": f"d{i:05d}"}
                                           for i in range(td._MAX_OUTPUT)]}
    monkeypatch.setattr(td, "_get", lambda *a, **k: full)
    assert td.equity_daily("AAPL", start_date="2005-01-01")[1]["_truncated"] is True


def test_equity_reads_cannot_spend_more_than_their_share_of_the_minute(monkeypatch):
    """Equity reads share the key's 55/min with the validated FX/crypto reads: past their share
    they are refused before any request, and the minute rolls."""
    monkeypatch.setattr(td, "_EQUITY_SPENT", [])
    for i in range(td.EQUITY_CREDITS_PER_MINUTE):
        assert td._take_equity_credit(now=100.0 + i * 0.1) is True
    assert td._take_equity_credit(now=105.0) is False
    assert td._take_equity_credit(now=160.5) is True                   # the first credit aged out
    asked: list = []
    monkeypatch.setattr(td, "enabled", lambda: True)
    monkeypatch.setattr(td, "_take_equity_credit", lambda now=None: False)
    monkeypatch.setattr(td, "_get", lambda *a, **k: asked.append(a))
    with pytest.raises(td.TwelveDataError) as caught:
        td.equity_daily("AAPL", start_date="2026-10-13")
    assert caught.value.transport == "local_budget" and asked == []
