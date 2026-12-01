"""Real-time stream worker — the tick store + degrade-safe config. No network, no SDK: the
socket never opens in these tests; we exercise the store, the kv config, and the clean
degradation when streaming is off / unkeyed / SDK-absent."""
from __future__ import annotations

import pytest

from services import stream


@pytest.fixture
def stream_env(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "t.db"))
    import config

    config.get_settings.cache_clear()
    stream.stop()                       # reset module state
    yield stream
    stream.stop()
    config.get_settings.cache_clear()


def test_update_and_latest(stream_env):
    s = stream_env
    s._update("EUR/USD", 1.2345, ts=100, generation=s._generation["n"])
    s._update("BTC/USD", None, ts=100, generation=s._generation["n"])  # None price → ignored
    lt = s.latest()
    assert lt["ticks"]["EUR/USD"]["price"] == 1.2345
    assert lt["ticks"]["EUR/USD"]["freshness"]["age_seconds"] >= 0
    assert lt["ticks"]["EUR/USD"]["freshness"]["observed_at"].endswith("Z")
    assert "BTC/USD" not in lt["ticks"]
    assert lt["count"] == 1


def test_disabled_by_default_is_safe(stream_env):
    s = stream_env
    assert s.enabled() is False
    s.start()                           # no-op when disabled
    st = s.status()
    assert st["connected"] is False and "disabled" in st["reason"]


def test_symbols_default_and_override(stream_env):
    s = stream_env
    assert "EUR/USD" in s.symbols() and "XAU/USD" in s.symbols()
    s.set_symbols(["btc/usd", " eth/usd "])
    assert s.symbols() == ["BTC/USD", "ETH/USD"]


def test_worker_degrades_without_key(stream_env, monkeypatch):
    s = stream_env
    monkeypatch.delenv("TWELVEDATA_API_KEY", raising=False)
    import config

    config.get_settings.cache_clear()
    s._Worker()._run()                  # synchronous; no key → degrade + return (no socket)
    st = s.status()
    assert st["connected"] is False and "TWELVEDATA_API_KEY" in st["reason"]


def test_subscribe_status_records_accepted_and_rejected(stream_env):
    """Twelve Data's subscribe reply is captured so a never-ticking symbol is explainable."""
    s = stream_env
    w = s._Worker()
    w._on_event({
        "event": "subscribe-status", "status": "error",
        "success": [{"symbol": "EUR/USD"}, {"symbol": "XAU/USD"}],
        "fails": [{"symbol": "US30"}, {"symbol": "SPY"}],
    })
    for snap in (s.latest(), s.status()):
        assert snap["accepted"] == ["EUR/USD", "XAU/USD"]
        assert snap["rejected"] == ["US30", "SPY"]


def test_stop_clears_subscribe_status(stream_env):
    s = stream_env
    s._Worker()._on_event({"event": "subscribe-status", "success": [], "fails": [{"symbol": "US30"}]})
    assert s.status()["rejected"] == ["US30"]
    assert s.status()["rejected_detail"] == [{"symbol": "US30"}]
    s.stop()
    assert s.status()["rejected"] == []
    assert s.status()["rejected_detail"] == []


def test_subscribe_status_keeps_the_vendors_fields_for_a_rejected_symbol(stream_env, caplog):
    """Box 2026-11-05: Twelve Data rejected GBP/USD and nothing kept why. Its docs show no field
    shape for a `fails` item, so every scalar field it sends is kept as sent, not a guessed name."""
    s = stream_env
    s._Worker()._on_event({
        "event": "subscribe-status", "status": "error",
        "success": [{"symbol": "EUR/USD", "exchange": "PHYSICAL CURRENCY"}],
        "fails": [{"symbol": "GBP/USD", "msg": "not available on your plan", "code": 400}],
    })
    st = s.status()
    assert st["rejected"] == ["GBP/USD"]                      # unchanged shape
    assert st["rejected_detail"] == [
        {"symbol": "GBP/USD", "msg": "not available on your plan", "code": 400}]
    assert "not available on your plan" in caplog.text        # the log line names it too
    assert "rejected_detail" not in s.latest()                # latest() keeps its key set


def test_rejected_detail_keeps_scalars_only_and_bounds_text(stream_env):
    s = stream_env
    s._Worker()._on_event({"event": "subscribe-status", "success": [], "fails": [
        {"symbol": "GBP/USD", "msg": "x" * 500, "nested": {"a": 1}, "ok": False, "n": None,
         "f": 1.5},
        "not-a-dict",
        {"msg": "no symbol"},
    ]})
    detail = s.status()["rejected_detail"]
    assert detail == [{"symbol": "GBP/USD", "msg": "x" * 200, "ok": False, "n": None, "f": 1.5}]
    assert detail[0]["ok"] is False and detail[0]["n"] is None


def test_rejected_detail_drops_non_finite_floats_so_the_status_serializes(stream_env):
    """Starlette renders with json.dumps(allow_nan=False): a kept NaN would make /stream/status 500."""
    import json

    s = stream_env
    s._Worker()._on_event({"event": "subscribe-status", "success": [], "fails": [
        {"symbol": "GBP/USD", "a": float("nan"), "b": float("inf"), "c": float("-inf"), "d": 2.5},
    ]})
    st = s.status()
    assert st["rejected"] == ["GBP/USD"]
    assert st["rejected_detail"] == [{"symbol": "GBP/USD", "d": 2.5}]   # dropped, not None
    json.dumps(st, allow_nan=False)                                     # must not raise


def test_price_event_still_updates_after_status(stream_env):
    """A subscribe-status event must not disturb the price path."""
    s = stream_env
    w = s._Worker()
    w._on_event({"event": "subscribe-status", "success": [{"symbol": "EUR/USD"}], "fails": []})
    w._on_event({"event": "price", "symbol": "EUR/USD", "price": 1.2345, "timestamp": 100},
                generation=s._generation["n"])
    assert s.latest()["ticks"]["EUR/USD"]["price"] == 1.2345


#: Tuesday 2026-09-22 14:00Z — FX week and US cash session both open. Freshness is only LIVE
#: while the instrument's market is open, so every "fresh" case runs on a frozen open clock
#: (tests/test_stream_tick_freshness.py covers the closed and unverifiable cases).
_OPEN_NOW = 1_790_085_600.0


def _open_clock(s, monkeypatch) -> float:
    monkeypatch.setattr(s.time, "time", lambda: _OPEN_NOW)
    return _OPEN_NOW


def test_live_tick_matches_normalized_symbol_when_enabled(stream_env, monkeypatch):
    """live_tick bridges 'EURUSD' (plan form) to a streamed 'EUR/USD' tick, when fresh."""
    s = stream_env
    now = _open_clock(s, monkeypatch)
    s.set_enabled(True)                 # enable so live_tick reads the store
    try:
        s._set_state(True, "streaming")
        s._update("EUR/USD", 1.2345, ts=now - 1, generation=s._generation["n"])
        got = s.live_tick("EURUSD")
        # `_update` stamps our receipt now, and the provider stamp (1 s) is current → receipt age
        assert got is not None and got["price"] == 1.2345 and got["age_s"] == 0.0
        assert s.live_tick("GBPUSD") is None        # not on the stream → None
    finally:
        s.set_enabled(False)


def test_live_tick_none_when_disabled_or_stale(stream_env, monkeypatch):
    s = stream_env
    now = _open_clock(s, monkeypatch)
    s._set_state(True, "streaming")
    s._update("EUR/USD", 1.2345, ts=now - 1, generation=s._generation["n"])
    assert s.live_tick("EURUSD") is None            # streaming disabled → None
    s.set_enabled(True)
    try:
        s._update("EUR/USD", 1.2345, ts=now - 1, generation=s._generation["n"])
        assert s.live_tick("EURUSD", max_age_s=0) is None   # event older than 0s → stale → None
    finally:
        s.set_enabled(False)


# --- Phase 5 freshness contract: `latest()["freshness"]` (docs/freshness-contract.json) ---

def test_latest_freshness_unknown_when_no_tick_ever_received(stream_env):
    """No tick at all is UNKNOWN, never a guessed 'live' or 'stale' — the failure rule from
    the freshness contract: a missing observation resolves to unknown, not a fake reading."""
    s = stream_env
    fr = s.latest()["freshness"]
    assert fr["state"] == "unknown"
    assert fr["age_seconds"] is None
    assert fr["observed_at"] is None
    assert fr["tradeability_verified"] is False


def test_latest_freshness_live_when_connected_and_fresh(stream_env, monkeypatch):
    s = stream_env
    now = _open_clock(s, monkeypatch)
    s._set_state(True, "streaming")
    s._update("EUR/USD", 1.2345, ts=now - 1, generation=s._generation["n"])
    fr = s.latest()["freshness"]
    assert fr["state"] == "live"
    assert fr["provider"] == "twelvedata-ws"
    assert fr["observed_at"] is not None
    assert fr["age_seconds"] is not None and fr["age_seconds"] >= 0
    assert fr["tradeability_verified"] is True


def test_latest_freshness_stale_when_disconnected_with_an_old_tick(stream_env, monkeypatch):
    """A tick exists but the worker has since disconnected: NOT a fresh 'live' read."""
    s = stream_env
    now = _open_clock(s, monkeypatch)
    s._set_state(True, "streaming")
    s._update("EUR/USD", 1.2345, ts=now - 1, generation=s._generation["n"])
    s._set_state(False, "disconnected (WSTimeout); retrying")
    fr = s.latest()["freshness"]
    assert fr["state"] == "stale"
    assert fr["tradeability_verified"] is False


def test_latest_freshness_stale_when_tick_older_than_live_window(stream_env, monkeypatch):
    s = stream_env
    now = _open_clock(s, monkeypatch)
    s._set_state(True, "streaming")
    old = now - (s._LIVE_MAX_AGE_S + 5)                  # stamped AND received 25 s ago
    with s._lock:
        s._ticks["EUR/USD"] = {"price": 1.2345, "ts": old, "received_at": old, "gen": s._generation["n"]}
    fr = s.latest()["freshness"]
    assert fr["state"] == "stale"


def test_latest_pre_existing_keys_unchanged_shape_alongside_new_freshness_key(stream_env):
    """The freshness key is additive — every key/value this endpoint returned before this PR
    keeps its exact shape; a consumer that only reads the old keys sees no difference."""
    s = stream_env
    s._update("EUR/USD", 1.2345, ts=100, generation=s._generation["n"])
    lt = s.latest()
    assert set(lt) == {"connected", "reason", "since", "symbols", "ticks", "count",
                        "accepted", "rejected", "freshness"}
    assert lt["ticks"]["EUR/USD"]["price"] == 1.2345
    assert lt["count"] == 1
    assert isinstance(lt["freshness"], dict)


def test_latest_measures_each_tick_age_server_side(stream_env, monkeypatch):
    """Each quote tile receives its own measured age from the backend, never from a browser clock.

    History: this first asserted receipt age with `observed_at` = our receipt (the 2026-08-22
    defect: an unbounded receipt clock let a re-sent old print read current), then provider-stamp
    age only (the 2026-09-26 F1 defect: Twelve Data stamps to the minute, so a fresh quote read
    stale ~40 s of every 60). The rule: receipt age while the stamp is within
    `_STAMP_CURRENT_S`, else the stamp's age. `observed_at` is always the provider's stamp."""
    s = stream_env
    monkeypatch.setattr(s.time, "time", lambda: 1_000.0)   # 1970-01-01 Wed 18:16 CT — FX open
    with s._lock:
        s._ticks["EUR/USD"] = {"price": 1.2345, "ts": 950.0, "received_at": 987.6, "gen": s._generation["n"]}
        s._ticks["XAU/USD"] = {"price": 4608.0, "ts": 940.0, "received_at": 975.0, "gen": s._generation["n"]}
        s._ticks["GBP/USD"] = {"price": 1.3300, "ts": 930.0, "received_at": 995.0, "gen": s._generation["n"]}
    ticks = s.latest()["ticks"]
    assert ticks["EUR/USD"]["freshness"]["age_seconds"] == 12.4     # stamp 50 s: current
    assert ticks["XAU/USD"]["freshness"]["age_seconds"] == 25.0     # stamp 60 s: current
    assert ticks["GBP/USD"]["freshness"]["age_seconds"] == 70.0     # stamp 70 s: a re-send
    assert ticks["GBP/USD"]["freshness"]["age_basis"] == "provider_stamp"
    assert ticks["GBP/USD"]["freshness"]["state"] == "stale"
    assert ticks["EUR/USD"]["freshness"]["provider_age_seconds"] == 50.0
    assert ticks["EUR/USD"]["freshness"]["observed_at"] == "1970-01-01T00:15:50Z"
    assert ticks["EUR/USD"]["freshness"]["received_at"] == "1970-01-01T00:16:27.600000Z"
    assert ticks["EUR/USD"]["freshness"]["state"] == "stale"
    assert ticks["EUR/USD"]["freshness"]["tradeability_verified"] is False


def test_latest_unverifiable_tick_time_stays_unverifiable(stream_env):
    s = stream_env
    with s._lock:
        s._ticks["EUR/USD"] = {"price": 1.2345, "ts": None, "received_at": None}
    tick = s.latest()["ticks"]["EUR/USD"]
    assert tick["freshness"]["age_seconds"] is None
    assert tick["freshness"]["observed_at"] is None
    assert tick["freshness"]["state"] == "unknown"


def test_a_failed_heartbeat_closes_the_old_socket_before_a_reconnect(stream_env, monkeypatch):
    """Each failed socket is disconnected before the next one opens, so no old socket stays
    subscribed."""
    import threading

    s = stream_env
    opened = []

    class _Ws:
        def __init__(self, n):
            self.n, self.disconnects = n, 0

        def connect(self):
            if self.n == 3:
                worker.stop_event.set()          # the third socket ends the test run

        def heartbeat(self):
            raise ConnectionError("socket dropped")

        def disconnect(self):
            self.disconnects += 1

    class _Conn:
        def open(self, syms, on_event):
            ws = _Ws(len(opened) + 1)
            opened.append(ws)
            return ws

    class _Event(threading.Event):
        def wait(self, timeout=None):            # no real sleep in a test
            return self.is_set()

    monkeypatch.setattr(s.tds, "connector", lambda: _Conn())
    worker = s._Worker()
    worker.stop_event = _Event()
    worker._run()
    assert len(opened) == 3
    assert [w.disconnects for w in opened] == [1, 1, 1], "every socket is closed exactly once"
    assert worker._ws is None or worker._ws is opened[-1]


def test_a_disconnect_error_does_not_stop_the_reconnect(stream_env):
    """A broken socket that also fails to disconnect is dropped, and stop() stays safe."""
    s = stream_env

    class _Bad:
        def disconnect(self):
            raise OSError("already closed")

    w = s._Worker()
    w._ws = _Bad()
    w._close_socket()
    assert w._ws is None
    w.stop()                                     # nothing left to close: no error
