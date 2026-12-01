"""The OANDA v20 pricing-stream adapter (`providers/oanda/stream.py`), its data service and the worker
driven through it (`services/oanda_stream.py`).

Network-free: the adapter is exercised through `httpx.MockTransport` with recorded frame shapes, the
worker through a fake connector. Every clock in the freshness tests is frozen, so they run the same on
any day of the week. Frame shapes follow developer.oanda.com pricing-df (read 2026-11-14).
"""
from __future__ import annotations

import json
import threading
import time
import types
from datetime import UTC, datetime

import httpx
import pytest

from dataservices import oanda_quotes as ods
from providers.oanda import stream as oanda
from services import oanda_stream

#: Saturday 08:45Z: FX and metals closed.
SATURDAY = datetime(2026, 8, 22, 8, 45, 2, tzinfo=UTC).timestamp()
#: Tuesday 14:00Z: FX week open.
TUESDAY = datetime(2026, 9, 22, 14, 0, 0, tzinfo=UTC).timestamp()

PRICE_LINE = json.dumps({
    "type": "PRICE", "time": "2026-11-13T21:59:58.123456789Z", "instrument": "GBP_USD",
    "tradeable": True, "status": "tradeable",
    "bids": [{"price": "1.31501", "liquidity": 10000000}, {"price": "1.31499", "liquidity": 10000000}],
    "asks": [{"price": "1.31515", "liquidity": 10000000}],
    "closeoutBid": "1.31499", "closeoutAsk": "1.31517",
})
HEARTBEAT_LINE = '{"time":"2026-11-13T22:00:03.163791738Z","type":"HEARTBEAT"}'
#: A weekend snapshot: the book is empty and the price is not tradeable (pricing-df: bids "can be empty").
CLOSED_LINE = json.dumps({
    "type": "PRICE", "time": "2026-11-13T21:59:59.000000000Z", "instrument": "XAU_USD",
    "tradeable": False, "bids": [], "asks": [], "closeoutBid": "4101.10", "closeoutAsk": "4101.90",
})


# --- frames ---------------------------------------------------------------------------- #
def test_a_price_line_becomes_a_quote_with_top_of_book_and_a_real_time():
    f = oanda.parse_line(PRICE_LINE.encode())
    assert f["type"] == "price" and f["instrument"] == "GBP_USD" and f["symbol"] == "GBPUSD"
    assert f["bid"] == 1.31501 and f["ask"] == 1.31515 and f["tradeable"] is True
    assert f["mid"] == pytest.approx(1.31508)
    assert f["time"] == pytest.approx(datetime(2026, 11, 13, 21, 59, 58, 123456, tzinfo=UTC).timestamp())


def test_the_mid_is_the_exact_decimal_midpoint_with_no_float_tail():
    """A float sum gave 1.0971700000000002 for 1.09715 and 1.09719 (board)."""
    f = oanda.parse_line(_line([{"price": "1.09715"}], [{"price": "1.09719"}]))
    assert f["mid"] == 1.09717 and repr(f["mid"]) == "1.09717"
    f = oanda.parse_line(_line([{"price": "4101.10"}], [{"price": "4101.95"}]))
    assert repr(f["mid"]) == "4101.525"


def test_an_empty_book_falls_back_to_the_closeout_prices_and_keeps_not_tradeable():
    f = oanda.parse_line(CLOSED_LINE)
    assert f["symbol"] == "XAUUSD" and f["bid"] == 4101.10 and f["ask"] == 4101.90
    assert f["tradeable"] is False


def _line(bids: list, asks: list, *, tradeable: object = True) -> str:
    return json.dumps({"type": "PRICE", "time": "2026-11-13T21:59:58.000000000Z",
                       "instrument": "GBP_USD", "tradeable": tradeable, "bids": bids, "asks": asks,
                       "closeoutBid": "1.3205", "closeoutAsk": "1.3207"})


@pytest.mark.parametrize(("raw", "code"), [
    ("NaN", "price_nonfinite"), ("Infinity", "price_nonfinite"), ("-Infinity", "price_nonfinite"),
    ("abc", "price_nonfinite"), ("0", "price_nonpositive"), ("-1.3204", "price_nonpositive"),
])
def test_an_unusable_top_of_book_refuses_the_side_and_never_takes_the_closeout(raw, code):
    """A present but unusable top-of-book price is refused. The closeout does not fill it."""
    f = oanda.parse_line(_line([{"price": raw}], [{"price": "1.3206"}]))
    assert f["bid"] is None and f["ask"] == 1.3206 and f["mid"] is None
    assert f["price_problems"] == [code]
    f = oanda.parse_line(_line([{"price": "1.3204"}], [{"price": raw}]))
    assert f["bid"] == 1.3204 and f["ask"] is None and f["price_problems"] == [code]


def test_an_empty_book_on_a_tradeable_price_never_takes_the_closeout():
    """The closeout is not the tradeable top of book, so a live market gets no price."""
    f = oanda.parse_line(_line([], [{"price": "1.3206"}]))
    assert f["bid"] is None and f["ask"] == 1.3206 and f["price_problems"] == []
    f = oanda.parse_line(_line([], []))
    assert f["bid"] is None and f["ask"] is None and f["mid"] is None


@pytest.mark.parametrize(("tradeable", "stored"), [(False, False), (None, None), ("yes", None)])
def test_an_empty_book_takes_the_closeout_only_when_not_marked_tradeable(tradeable, stored):
    f = oanda.parse_line(_line([], [], tradeable=tradeable))
    assert f["bid"] == 1.3205 and f["ask"] == 1.3207 and f["price_problems"] == []
    assert f["tradeable"] is stored


def test_an_unusable_closeout_on_an_empty_book_names_its_problem():
    line = json.dumps({"type": "PRICE", "time": "2026-11-13T21:59:58.000000000Z",
                       "instrument": "XAU_USD", "tradeable": False, "bids": [], "asks": [],
                       "closeoutBid": "NaN", "closeoutAsk": "0"})
    f = oanda.parse_line(line)
    assert f["bid"] is None and f["ask"] is None
    assert f["price_problems"] == ["price_nonfinite", "price_nonpositive"]


def test_a_heartbeat_line_is_a_heartbeat_with_its_time():
    f = oanda.parse_line(HEARTBEAT_LINE)
    assert f["type"] == "heartbeat" and f["time"] == pytest.approx(
        datetime(2026, 11, 13, 22, 0, 3, 163791, tzinfo=UTC).timestamp())


@pytest.mark.parametrize("line", ["", "   ", "not json", "[1,2]", '{"type":"ORDER"}', "x" * 9000])
def test_other_lines_are_dropped(line):
    assert oanda.parse_line(line) is None


@pytest.mark.parametrize("raw,expected", [
    ("1763114400.000000123", 1763114400.000000123),
    ("2026-11-14T10:00:00Z", datetime(2026, 11, 14, 10, 0, tzinfo=UTC).timestamp()),
    ("2026-11-14T10:00:00.5Z", datetime(2026, 11, 14, 10, 0, 0, 500000, tzinfo=UTC).timestamp()),
    ("nan", None), ("", None), (None, None), (True, None), ("2026-11-14T10:00:00", None),
    ("2026-11-14T10:00:00.12ab56789Z", None), ("-5", None),
])
def test_parse_time_accepts_both_vendor_formats_and_refuses_the_rest(raw, expected):
    got = oanda.parse_time(raw)
    assert got == (pytest.approx(expected) if expected is not None else None)


def test_the_symbol_map_round_trips_and_refuses_other_shapes():
    assert oanda.instrument_for("GBPUSD") == "GBP_USD"
    assert oanda.instrument_for("xau/usd") == "XAU_USD"
    assert oanda.symbol_for("EUR_USD") == "EURUSD"
    assert [oanda.symbol_for(x) for x in ("EURUSD", "SPX500_USD", "", None)] == [None] * 4
    with pytest.raises(ValueError):
        oanda.instrument_for("US30")
    assert [ods.instrument_for(s) for s in ods.DEFAULT_SYMBOLS] == [
        "GBP_USD", "EUR_USD", "USD_JPY", "AUD_USD", "XAU_USD",
        "USD_CAD", "USD_CHF", "NZD_USD", "XAG_USD"]


# --- the connector --------------------------------------------------------------------- #
def _settings(monkeypatch, **kw):
    base = {"oanda_api_token": "T", "oanda_account_id": "101-004-1234567-001", "oanda_env": "practice"}
    base.update(kw)
    monkeypatch.setattr(oanda, "get_settings", lambda: types.SimpleNamespace(**base))


@pytest.mark.parametrize("kw,reason", [
    ({"oanda_api_token": ""}, "no OANDA_API_TOKEN"),
    ({"oanda_api_token": "", "oanda_account_id": ""}, "no OANDA_API_TOKEN"),
    ({"oanda_account_id": None}, "no OANDA_ACCOUNT_ID"),
    ({"oanda_env": "demo"}, "OANDA_ENV must be practice or live"),
])
def test_connector_refuses_with_a_fixed_reason_token_first(monkeypatch, kw, reason):
    _settings(monkeypatch, **kw)
    with pytest.raises(oanda.OandaStreamUnavailable) as exc:
        ods.connector()
    assert str(exc.value) == reason


def test_connector_picks_the_stream_host_from_the_env(monkeypatch):
    _settings(monkeypatch)
    assert ods.connector().host == "https://stream-fxpractice.oanda.com"
    _settings(monkeypatch, oanda_env="LIVE")
    assert ods.connector().host == "https://stream-fxtrade.oanda.com"


def _transport(status: int, lines: list[str], seen: list[httpx.Request]) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        body = "\n".join(lines).encode() + b"\n"
        return httpx.Response(status, content=iter([body[:40], body[40:]]))
    return httpx.MockTransport(handler)


def test_the_session_sends_the_documented_request_and_yields_parsed_frames(monkeypatch):
    _settings(monkeypatch)
    seen: list[httpx.Request] = []
    conn = ods.connector(transport=_transport(200, [PRICE_LINE, HEARTBEAT_LINE, "", CLOSED_LINE], seen))
    session = conn.open(["GBP_USD", "XAU_USD"])
    frames = list(session.events())
    req = seen[0]
    assert req.method == "GET"
    assert req.url.host == "stream-fxpractice.oanda.com"
    assert req.url.path == "/v3/accounts/101-004-1234567-001/pricing/stream"
    assert req.url.params["instruments"] == "GBP_USD,XAU_USD"
    assert req.headers["Authorization"] == "Bearer T"
    assert req.headers["Accept-Datetime-Format"] == "RFC3339"
    assert [f["type"] for f in frames] == ["price", "heartbeat", "price"]
    assert frames[0]["symbol"] == "GBPUSD" and frames[2]["symbol"] == "XAUUSD"


def test_a_refused_request_names_only_the_status(monkeypatch):
    _settings(monkeypatch)
    conn = ods.connector(transport=_transport(401, ['{"errorMessage":"Insufficient authorization"}'], []))
    with pytest.raises(oanda.OandaStreamHTTPError) as exc:
        conn.open(["GBP_USD"])
    assert str(exc.value) == "OANDA HTTP 401" and exc.value.status == 401


def test_a_transport_failure_is_not_wrapped(monkeypatch):
    _settings(monkeypatch)

    def boom(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("read timed out", request=request)
    conn = ods.connector(transport=httpx.MockTransport(boom))
    with pytest.raises(httpx.ReadTimeout):
        conn.open(["GBP_USD"])


# --- the worker ------------------------------------------------------------------------ #
@pytest.fixture
def s(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "t.db"))
    import config

    config.get_settings.cache_clear()
    oanda_stream.stop()
    yield oanda_stream
    oanda_stream.stop()
    config.get_settings.cache_clear()


class _FakeSession:
    def __init__(self, frames, on_end=None, lines=None):
        self.frames, self.on_end, self.closed, self.lines = frames, on_end, 0, lines or []

    def events(self, on_raw=None, on_line=None):
        for line in self.lines:
            if on_line is not None:
                on_line(line)
        for frame in self.frames:
            if on_raw is not None:
                on_raw(7)
            yield frame
        if self.on_end:
            self.on_end()

    def close(self):
        self.closed += 1


def test_disabled_by_default_is_safe(s):
    assert s.enabled() is False
    s.start()
    st = s.status()
    assert st["connected"] is False and st["reason"] == "streaming disabled (oanda_stream:enabled=false)"
    assert st["provider"] == "oanda-stream" and st["symbols"] == list(ods.DEFAULT_SYMBOLS)
    assert s.quote("GBPUSD") is None


def test_the_worker_publishes_the_adapter_reason_when_unconfigured(s, monkeypatch):
    def refuse(*a, **k):
        raise ods.OandaStreamUnavailable(oanda.NO_TOKEN)
    monkeypatch.setattr(ods, "connector", refuse)
    w = s._Worker()
    w._run()
    assert s.status()["reason"] == "no OANDA_API_TOKEN" and s.status()["connected"] is False


def test_the_worker_stores_frames_and_reconnects_after_the_vendor_ends_the_stream(s, monkeypatch):
    opened: list[list[str]] = []
    w = s._Worker()
    frames = [oanda.parse_line(PRICE_LINE), oanda.parse_line(HEARTBEAT_LINE), oanda.parse_line(CLOSED_LINE)]

    class Conn:
        def open(self, instruments):
            opened.append(list(instruments))
            if len(opened) == 2:           # the second connect: the test ends the worker here
                w.stop_event.set()
                raise RuntimeError("stop")
            return _FakeSession(frames)
    monkeypatch.setattr(ods, "connector", lambda *a, **k: Conn())
    monkeypatch.setattr(s, "_RECONNECT_BACKOFF_S", 0)
    w._run()
    assert opened == [[ods.instrument_for(x) for x in ods.DEFAULT_SYMBOLS]] * 2
    lt = s.latest()
    assert lt["reason"] == "stream ended; retrying" and lt["connected"] is False
    assert set(lt["ticks"]) == {"GBPUSD", "XAUUSD"} and lt["count"] == 2
    assert lt["ticks"]["GBPUSD"]["bid"] == 1.31501 and lt["ticks"]["XAUUSD"]["tradeable"] is False
    assert lt["heartbeat"]["received_at"] is not None and lt["heartbeat"]["age_seconds"] >= 0
    assert lt["provider"] == "oanda-stream"


def test_a_vendor_refusal_is_published_with_the_status_and_a_longer_backoff(s, monkeypatch):
    waits: list[float] = []
    w = s._Worker()

    class Conn:
        def open(self, instruments):
            raise ods.OandaStreamHTTPError(401)
    monkeypatch.setattr(ods, "connector", lambda *a, **k: Conn())

    def wait(t):
        waits.append(t)
        w.stop_event.set()
        return True
    monkeypatch.setattr(w.stop_event, "wait", wait)
    w._run()
    assert s.status()["reason"] == "refused (OANDA HTTP 401); retrying"
    assert waits == [s._REFUSED_BACKOFF_S] and s._REFUSED_BACKOFF_S > s._RECONNECT_BACKOFF_S


def test_a_transport_error_names_the_class_and_the_session_is_closed(s, monkeypatch):
    w = s._Worker()
    sess = _FakeSession([oanda.parse_line(PRICE_LINE)], on_end=lambda: (_ for _ in ()).throw(TimeoutError()))

    class Conn:
        def open(self, instruments):
            return sess
    monkeypatch.setattr(ods, "connector", lambda *a, **k: Conn())
    monkeypatch.setattr(w.stop_event, "wait", lambda t: w.stop_event.set() or True)
    w._run()
    assert s.status()["reason"] == "disconnected (TimeoutError); retrying"
    assert sess.closed == 1


# --- freshness: the one rule ----------------------------------------------------------- #
def _at(s, monkeypatch, now: float) -> None:
    monkeypatch.setattr(s.time, "time", lambda: now)


def _put(s, symbol: str, *, ts, received_at, tradeable=True, connected=True) -> None:
    with s._lock:
        s._ticks[symbol] = {"bid": 1.3, "ask": 1.3002, "mid": 1.3001, "ts": ts,
                            "received_at": received_at, "tradeable": tradeable,
                            "gen": s._generation["n"]}
        s._state["connected"] = connected


def _fr(s, symbol: str) -> dict:
    return s.latest()["ticks"][symbol]["freshness"]


@pytest.mark.parametrize("symbol", ["GBPUSD", "XAUUSD"])
def test_a_weekend_snapshot_is_closed_never_live(s, monkeypatch, symbol):
    _at(s, monkeypatch, SATURDAY)
    friday = SATURDAY - 36 * 3600
    _put(s, symbol, ts=friday, received_at=SATURDAY - 1, tradeable=False)
    f = _fr(s, symbol)
    assert f["state"] == "closed" and f["tradeability_verified"] is False
    assert f["tradeable"] is False and f["provider_age_seconds"] == pytest.approx(129600.0)
    assert f["age_seconds"] == 1.0 and f["age_basis"] == "receipt"
    assert "not tradeable" in f["reason"]


def test_a_closed_calendar_is_closed_even_when_the_vendor_says_tradeable(s, monkeypatch):
    _at(s, monkeypatch, SATURDAY)
    _put(s, "EURUSD", ts=SATURDAY - 1, received_at=SATURDAY - 1, tradeable=True)
    f = _fr(s, "EURUSD")
    assert f["state"] == "closed" and f["market_state"] != "open" and "market closed" in f["reason"]


def test_a_fresh_tradeable_quote_on_an_open_market_is_live(s, monkeypatch):
    _at(s, monkeypatch, TUESDAY)
    _put(s, "GBPUSD", ts=TUESDAY - 0.4, received_at=TUESDAY - 0.4)
    f = _fr(s, "GBPUSD")
    assert f["state"] == "live" and f["tradeability_verified"] is True
    assert f["age_seconds"] == 0.4 and f["provider_age_seconds"] == 0.4
    assert f["provider"] == "oanda-stream" and f["observed_at"].endswith("Z")
    assert f["received_at"].endswith("Z")


def test_an_old_vendor_stamp_with_a_fresh_receipt_is_stale(s, monkeypatch):
    _at(s, monkeypatch, TUESDAY)
    _put(s, "GBPUSD", ts=TUESDAY - 120, received_at=TUESDAY - 1)
    f = _fr(s, "GBPUSD")
    assert f["state"] == "stale" and "vendor's price time is 120s old" in f["reason"]


def test_a_quiet_feed_goes_stale_by_receipt(s, monkeypatch):
    _at(s, monkeypatch, TUESDAY)
    _put(s, "GBPUSD", ts=TUESDAY - 20.5, received_at=TUESDAY - 20.5)
    f = _fr(s, "GBPUSD")
    assert f["state"] == "stale"
    assert f["reason"] == "market open but the vendor's price time is 20s old (received 20s ago)"


def test_a_disconnected_stream_is_stale(s, monkeypatch):
    _at(s, monkeypatch, TUESDAY)
    _put(s, "GBPUSD", ts=TUESDAY - 1, received_at=TUESDAY - 1, connected=False)
    f = _fr(s, "GBPUSD")
    assert f["state"] == "stale" and "disconnected" in f["reason"]


def test_not_tradeable_on_an_open_market_is_not_live(s, monkeypatch):
    _at(s, monkeypatch, TUESDAY)
    _put(s, "USDJPY", ts=TUESDAY - 1, received_at=TUESDAY - 1, tradeable=False)
    assert _fr(s, "USDJPY")["state"] == "closed"


def test_a_missing_tradeable_flag_is_unknown_never_live(s, monkeypatch):
    """Missing is not zero (AGENTS rule 5): a frame without `tradeable` is not a tradeable price."""
    _at(s, monkeypatch, TUESDAY)
    _put(s, "USDJPY", ts=TUESDAY - 1, received_at=TUESDAY - 1, tradeable=None)
    f = _fr(s, "USDJPY")
    assert f["state"] == "unknown" and f["tradeability_verified"] is False and f["tradeable"] is None
    assert "no tradeable flag" in f["reason"]


@pytest.mark.parametrize("symbol", ["USDJPY", "XAUUSD", "AUDUSD", "EURUSD"])
def test_every_streamed_pair_resolves_the_forex_calendar(s, monkeypatch, symbol):
    _at(s, monkeypatch, TUESDAY)
    _put(s, symbol, ts=TUESDAY - 1, received_at=TUESDAY - 1)
    f = _fr(s, symbol)
    assert f["state"] == "live" and f["market_state"] == "open"


@pytest.mark.parametrize("ts", [None, float("nan"), TUESDAY + 60])
def test_a_missing_or_implausible_vendor_time_is_unknown(s, monkeypatch, ts):
    _at(s, monkeypatch, TUESDAY)
    _put(s, "AUDUSD", ts=ts, received_at=TUESDAY - 1)
    f = _fr(s, "AUDUSD")
    assert f["state"] == "unknown" and f["tradeability_verified"] is False and f["age_seconds"] is None


def test_quote_reads_either_symbol_form_and_carries_the_provider(s, monkeypatch):
    _at(s, monkeypatch, TUESDAY)
    monkeypatch.setattr(s, "enabled", lambda: True)
    _put(s, "GBPUSD", ts=TUESDAY - 1, received_at=TUESDAY - 1)
    q = s.quote("GBP/USD")
    assert q["symbol"] == "GBPUSD" and q["bid"] == 1.3 and q["ask"] == 1.3002
    assert q["provider"] == "oanda-stream" and q["freshness"]["state"] == "live"
    assert s.quote("EURUSD") is None


# --- the router ------------------------------------------------------------------------ #
def test_the_routes_degrade_cleanly_when_off(s, monkeypatch):
    from fastapi.testclient import TestClient

    from app.main import app

    def refuse(*a, **k):                 # network-free also on a machine that holds real OANDA values
        raise ods.OandaStreamUnavailable(oanda.NO_TOKEN)
    monkeypatch.setattr(ods, "connector", refuse)
    # No `with`: the lifespan does not run. The MCP session manager runs once per process, and a
    # second lifespan in the same xdist worker raises (full local suite, 2026-11-14).
    c = TestClient(app)
    if True:
        r = c.get("/oanda/stream/status")
        assert r.status_code == 200
        body = r.json()
        assert body["provider"] == "oanda-stream" and body["data"]["enabled"] is False
        assert body["data"]["connected"] is False
        r = c.get("/oanda/stream/latest")
        assert r.status_code == 200 and r.json()["data"]["ticks"] == {}
        # Keyless local dev: the admin gate is open. The switch starts the worker, which publishes
        # the adapter's refusal: no request leaves the process.
        r = c.post("/oanda/stream/toggle", json={"enabled": True})
        assert r.status_code == 200 and r.json()["data"]["enabled"] is True
        deadline = time.time() + 5
        while time.time() < deadline and s.status()["reason"] != "no OANDA_API_TOKEN":
            time.sleep(0.02)
        assert s.status()["reason"] == "no OANDA_API_TOKEN"
        r = c.post("/oanda/stream/toggle", json={"enabled": False})
        assert r.json()["data"]["enabled"] is False and r.json()["data"]["reason"] == "stopped"


# --- raw frame and byte counters ------------------------------------------------ #
def test_the_session_reports_each_raw_line_length(monkeypatch):
    _settings(monkeypatch)
    lines = [PRICE_LINE, HEARTBEAT_LINE, "", CLOSED_LINE]
    conn = ods.connector(transport=_transport(200, lines, []))
    seen: list[int] = []
    frames = list(conn.open(["GBP_USD"]).events(on_raw=seen.append))
    assert seen == [len(line.encode("utf-8")) for line in lines]
    assert [f["type"] for f in frames] == ["price", "heartbeat", "price"]


def test_status_counts_raw_frames_and_bytes_across_a_stop(s):
    before = s.status()["raw"]
    s._count_raw(10, now=100.0)
    s.stop()
    s._count_raw(5, now=200.0)
    after = s.status()["raw"]
    assert after["frames"] == before["frames"] + 2
    assert after["bytes"] == before["bytes"] + 15
    assert after["since"] == (before["since"] if before["since"] is not None else 100.0)


def test_the_worker_passes_its_counter_to_the_session(s, monkeypatch):
    before = s.status()["raw"]
    w = s._Worker()
    frames = [oanda.parse_line(PRICE_LINE), oanda.parse_line(HEARTBEAT_LINE)]
    opened: list[int] = []

    class Conn:
        def open(self, instruments):
            opened.append(1)
            if len(opened) == 2:
                w.stop_event.set()
                raise RuntimeError("stop")
            return _FakeSession(frames)
    monkeypatch.setattr(ods, "connector", lambda *a, **k: Conn())
    monkeypatch.setattr(s, "_RECONNECT_BACKOFF_S", 0)
    w._run()
    after = s.status()["raw"]
    assert after["frames"] == before["frames"] + 2
    assert after["bytes"] == before["bytes"] + 14


# --- the raw recording ---------------------------------------------------------- #
def test_the_session_gives_each_line_to_on_line(monkeypatch):
    _settings(monkeypatch)
    lines = [PRICE_LINE, HEARTBEAT_LINE, "", CLOSED_LINE]
    conn = ods.connector(transport=_transport(200, lines, []))
    seen: list[str] = []
    frames = list(conn.open(["GBP_USD"]).events(on_line=seen.append))
    assert seen == lines
    assert [f["type"] for f in frames] == ["price", "heartbeat", "price"]


def _roomy_disk(path):
    import collections
    usage = collections.namedtuple("usage", "total used free")
    return usage(1000 << 30, 100 << 30, 900 << 30)


def _built_recorder(monkeypatch, tmp_path):
    from dataservices import oanda_recording as orc
    from marketdata.lineage import new_run_id
    from marketdata.recorder import Recorder

    # A roomy fake disk: the CI runner /tmp has under 10 GiB free, so the real disk guard halts.
    rec = Recorder(tmp_path, orc.lineage(["EUR_USD"], new_run_id()), disk_usage=_roomy_disk)
    rec.open()
    out = orc.OandaRecorder(rec)
    built: list[list[str]] = []
    monkeypatch.setattr(oanda_stream.orec, "build", lambda syms: built.append(list(syms)) or out)
    return rec, out, built


def _wait_open(w, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline and w.recording_state() != "open":
        time.sleep(0.005)
    assert w.recording_state() == "open"


def test_the_worker_records_lines_and_connect_marks(s, monkeypatch, tmp_path):
    from marketdata.recorder import decode_payload
    from marketdata.replay import iter_records

    rec, out, built = _built_recorder(monkeypatch, tmp_path)
    w = s._Worker()
    opened: list[int] = []
    pump_wait = ["a", "b", "c"]

    class Conn:
        def open(self, instruments):
            opened.append(1)
            if len(opened) == 1:
                _wait_open(w)                  # the recorder opens beside the stream
            if len(opened) == 3:
                w.stop_event.set()
                raise RuntimeError("stop")
            return _FakeSession([], lines=pump_wait[:1] if len(opened) == 1 else pump_wait[1:])
    monkeypatch.setattr(ods, "connector", lambda *a, **k: Conn())
    monkeypatch.setattr(s, "_RECONNECT_BACKOFF_S", 0)
    w._run()
    assert built == [list(ods.DEFAULT_SYMBOLS)]
    got = [r for r in iter_records(rec.feed_dir) if r.get("kind") != "lineage"]
    seq = [decode_payload(r["payload"]) if r["kind"] == "raw" else r["mark"] for r in got]
    assert seq == ["start", "a", "disconnect", "reconnect", "b", "c", "disconnect", "stop"]
    assert [r["detail"]["reason"] for r in got if r.get("mark") == "disconnect"] == ["stream ended; retrying"] * 2
    assert s.status()["recording"] is None          # the worker ended: no recorder is live


def test_a_disabled_stream_builds_no_recorder(s, monkeypatch):
    def boom(syms):
        raise AssertionError("build must not run")
    monkeypatch.setattr(oanda_stream.orec, "build", boom)
    s.start()
    assert s.status()["recording"] is None


def test_status_shows_the_recording_block(s, monkeypatch, tmp_path):
    rec, out, _ = _built_recorder(monkeypatch, tmp_path)
    started = threading.Event()
    release = threading.Event()

    class Conn:
        def open(self, instruments):
            started.set()
            release.wait(5)
            raise RuntimeError("stop")
    monkeypatch.setattr(ods, "connector", lambda *a, **k: Conn())
    s.set_enabled(True)
    try:
        assert started.wait(5)
        block = s.status()["recording"]
        assert block is not None
        deadline = time.time() + 5
        while time.time() < deadline and block["state"] != "open":
            time.sleep(0.01)
            block = s.status()["recording"]
        assert {"state", "open_error", "unrecorded_before_open", "recorded", "dropped", "halted",
                "failure", "bytes_by_date"} <= set(block)
        assert block["state"] == "open" and block["open_error"] is None
        assert block["recorded"] == 0 and block["failure"] is None and block["bytes_by_date"] == {}
    finally:
        release.set()
        s.stop()
    assert s.status()["recording"] is None


def test_a_recorder_fault_never_stops_the_stream(s, monkeypatch):
    class Broken:
        feed_dir = "x"

        def offer(self, *a):
            raise RuntimeError("disk")

        def mark(self, *a, **k):
            raise RuntimeError("disk")

        def pump(self):
            raise RuntimeError("disk")

        def close(self, *a):
            raise RuntimeError("disk")

        def status(self):
            raise RuntimeError("disk")
    monkeypatch.setattr(oanda_stream.orec, "build", lambda syms: Broken())
    w = s._Worker()
    opened: list[int] = []

    class Conn:
        def open(self, instruments):
            opened.append(1)
            if len(opened) == 2:
                w.stop_event.set()
                raise RuntimeError("stop")
            return _FakeSession([oanda.parse_line(PRICE_LINE)], lines=[PRICE_LINE])
    monkeypatch.setattr(ods, "connector", lambda *a, **k: Conn())
    monkeypatch.setattr(s, "_RECONNECT_BACKOFF_S", 0)
    w._run()
    assert "GBPUSD" in s.latest()["ticks"]


class _FakeRec:
    """An `OandaRecorder` stand-in that keeps what it is given."""

    def __init__(self, feed_dir, on_close=None):
        self.recorder = types.SimpleNamespace(feed_dir=feed_dir)
        self.lines: list[str] = []
        self.marks: list[tuple[str, dict]] = []
        self.closed = False
        self.on_close = on_close

    def offer(self, line, recv_ns):
        self.lines.append(line)

    def mark(self, kind, recv_ns, **detail):
        self.marks.append((str(kind), detail))

    def pump(self):
        return 0

    def close(self, reason="x"):
        self.closed = True
        if self.on_close:
            self.on_close()

    def status(self):
        return {"recorded": len(self.lines), "marks": len(self.marks), "dropped": 0, "discarded": 0,
                "halted": None, "failure": None}


def test_a_busy_recorder_is_retried_and_the_stream_does_not_wait(s, monkeypatch, tmp_path):
    from marketdata.recorder import RecorderBusy

    fake = _FakeRec(tmp_path)
    tries: list[int] = []

    def build(syms):
        tries.append(1)
        if len(tries) <= 2:
            raise RecorderBusy("busy")
        return fake
    monkeypatch.setattr(oanda_stream.orec, "build", build)
    monkeypatch.setattr(s, "_OPEN_RETRY_FAST_S", 0.01)
    w = s._Worker()
    seen_state: list[str | None] = []
    opened: list[int] = []

    def on_end():
        seen_state.append(w.recording_state())     # the first session ends while the recorder opens
        _wait_open(w)

    class Conn:
        def open(self, instruments):
            opened.append(1)
            if len(opened) == 3:
                w.stop_event.set()
                raise RuntimeError("stop")
            if len(opened) == 1:
                return _FakeSession([], on_end=on_end, lines=["x1", "x2"])
            return _FakeSession([], lines=["y1"])
    monkeypatch.setattr(ods, "connector", lambda *a, **k: Conn())
    monkeypatch.setattr(s, "_RECONNECT_BACKOFF_S", 0)
    w._run()
    assert seen_state == ["opening"] and len(tries) == 3
    assert fake.lines == ["y1"]
    kinds = [k for k, _ in fake.marks]
    assert kinds == ["start", "disconnect", "reconnect", "disconnect"]
    assert fake.marks[0][1]["unrecorded_before_open"] == 2
    assert "unrecorded_before_open" not in fake.marks[2][1]
    assert fake.closed and w.recording_status()["state"] == "stopped"
    assert w.recording_status()["unrecorded_before_open"] == 2


def test_restart_keeps_recording(s, monkeypatch, tmp_path):
    from marketdata.recorder import RecorderBusy

    lock_held = threading.Event()
    built: list[_FakeRec] = []

    def build(syms):
        if lock_held.is_set():
            raise RecorderBusy("the old run holds the lock")
        lock_held.set()
        rec = _FakeRec(tmp_path, on_close=lock_held.clear)
        built.append(rec)
        return rec
    monkeypatch.setattr(oanda_stream.orec, "build", build)
    monkeypatch.setattr(s, "_OPEN_RETRY_FAST_S", 0.01)
    release = threading.Event()

    class Conn:
        def open(self, instruments):
            release.wait(5)
            raise RuntimeError("stop")
    monkeypatch.setattr(ods, "connector", lambda *a, **k: Conn())
    s.set_enabled(True)
    try:
        deadline = time.time() + 5
        while time.time() < deadline and (s.status()["recording"] or {}).get("state") != "open":
            time.sleep(0.01)
        assert (s.status()["recording"] or {}).get("state") == "open"
        s.restart()                                # stop returns before the old close runs
        deadline = time.time() + 5
        while time.time() < deadline and not (len(built) == 2 and s.status()["recording"]
                                              and s.status()["recording"]["state"] == "open"):
            time.sleep(0.01)
        block = s.status()["recording"]
        assert len(built) == 2 and built[0].closed and block["state"] == "open"
    finally:
        release.set()
        s.stop()


def test_status_keeps_counters_when_storage_report_fails(s, monkeypatch, tmp_path):
    fake = _FakeRec(tmp_path)
    fake.lines = ["a", "b", "c"]
    monkeypatch.setattr(oanda_stream.orec, "build", lambda syms: fake)
    release = threading.Event()

    class Conn:
        def open(self, instruments):
            release.wait(5)
            raise RuntimeError("stop")

    def boom(feed_dir):
        raise OSError("disk")
    monkeypatch.setattr(ods, "connector", lambda *a, **k: Conn())
    monkeypatch.setattr("marketdata.recorder.storage_report", boom)
    s.set_enabled(True)
    try:
        deadline = time.time() + 5
        while time.time() < deadline and (s.status()["recording"] or {}).get("state") != "open":
            time.sleep(0.01)
        block = s.status()["recording"]
        assert block["state"] == "open" and block["recorded"] == 3 and block["halted"] is None
        assert block["bytes_by_date"] is None
    finally:
        release.set()
        s.stop()


def test_a_failed_recording_thread_start_shows_stopped_with_the_error(s, monkeypatch):
    w = s._Worker()

    class NoStart:
        def __init__(self, *a, **k):
            pass

        def start(self):
            raise RuntimeError("can't start new thread")
    monkeypatch.setattr(oanda_stream.threading, "Thread", NoStart)
    w._start_recording()
    block = w.recording_status()
    assert block["state"] == "stopped" and block["open_error"] == "RuntimeError"


def test_a_line_after_the_recorder_closes_is_counted_never_queued(s, monkeypatch, tmp_path):
    seen_at_close: list[object] = []
    w = s._Worker()
    fake = _FakeRec(tmp_path, on_close=lambda: seen_at_close.append(w._rec))
    monkeypatch.setattr(oanda_stream.orec, "build", lambda syms: fake)
    w._start_recording()
    _wait_open(w)
    w._offer("in")
    w._stop_recording()
    w._offer("late")
    assert seen_at_close == [None]                 # the stream cannot reach the recorder at close
    assert fake.lines == ["in"]
    block = w.recording_status()
    assert block["state"] == "stopped" and block["recorded"] == 1
    assert block["unrecorded_before_open"] == 0 and block["unrecorded_after_close"] == 1
