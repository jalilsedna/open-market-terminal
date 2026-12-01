"""The Twelve Data quote-stream adapter (`providers/twelvedata/stream.py`) and the worker driven
through it (handoff §7 item 28: the SDK, the key and the socket moved out of `services/`, refactor
only).

Network-free: `twelvedata` is a stub module and the worker's adapter is a fake, so nothing here needs
`requirements-stream.txt` or a provider key. The worker tests pin the published `(connected, reason)`
sequence byte-for-byte — it is what `/stream/status` shows, and this change must not move it.
"""
from __future__ import annotations

import builtins
import sys
import types

import pytest

from providers.twelvedata import stream as tds
from services import stream


class WebSocketConnectionClosedException(Exception):
    """Same class NAME as websocket-client's dropped socket: the reason string carries it."""


class _SdkSocket:
    """What `TDClient(...).websocket(...)` returns, recording every call."""

    def __init__(self, error=None):
        self.error = error
        self.calls: list[str] = []

    def connect(self):
        self.calls.append("connect")
        if self.error is not None:
            raise self.error

    def heartbeat(self):
        self.calls.append("heartbeat")

    def disconnect(self):
        self.calls.append("disconnect")


def _stub_sdk(sock):
    """A `twelvedata` module whose TDClient records how it was built and what it was asked for."""
    built: list[tuple[str, object]] = []

    class TDClient:
        def __init__(self, apikey):
            built.append(("apikey", apikey))

        def websocket(self, symbols, on_event):
            built.append(("websocket", (list(symbols), on_event)))
            return sock
    return types.SimpleNamespace(TDClient=TDClient), built


# --- the adapter ------------------------------------------------------------ #
def test_connector_refuses_without_a_key_before_looking_for_the_sdk(monkeypatch):
    monkeypatch.setattr(tds, "get_settings", lambda: types.SimpleNamespace(twelvedata_api_key=""))
    monkeypatch.setitem(sys.modules, "twelvedata", None)         # also missing: key wins
    with pytest.raises(tds.TwelveDataStreamUnavailable) as exc:
        tds.connector()
    assert str(exc.value) == "no TWELVEDATA_API_KEY"


def test_connector_refuses_without_the_sdk(monkeypatch):
    monkeypatch.setattr(tds, "get_settings", lambda: types.SimpleNamespace(twelvedata_api_key="K"))
    monkeypatch.setitem(sys.modules, "twelvedata", None)         # `from twelvedata import` fails
    with pytest.raises(tds.TwelveDataStreamUnavailable) as exc:
        tds.connector()
    assert str(exc.value) == ("streaming SDK not installed — "
                              "pip install -r requirements-stream.txt")


def test_session_builds_like_the_old_worker_and_connects_only_when_asked(monkeypatch):
    sock = _SdkSocket()
    sdk, built = _stub_sdk(sock)
    monkeypatch.setattr(tds, "get_settings", lambda: types.SimpleNamespace(twelvedata_api_key="K"))
    monkeypatch.setitem(sys.modules, "twelvedata", sdk)

    def on_event(event):
        return None

    s = tds.connector().open(["EUR/USD", "XAU/USD"], on_event)
    assert built == [("apikey", "K"), ("websocket", (["EUR/USD", "XAU/USD"], on_event))]
    assert sock.calls == []                       # built, not connected: stop() can still reach it
    s.connect()
    s.heartbeat()
    s.disconnect()
    assert sock.calls == ["connect", "heartbeat", "disconnect"]


def test_an_sdk_error_is_raised_unwrapped_so_its_class_name_survives(monkeypatch):
    sdk, _ = _stub_sdk(_SdkSocket(error=WebSocketConnectionClosedException("closed")))
    monkeypatch.setattr(tds, "get_settings", lambda: types.SimpleNamespace(twelvedata_api_key="K"))
    monkeypatch.setitem(sys.modules, "twelvedata", sdk)
    s = tds.connector().open(["EUR/USD"], lambda e: None)
    with pytest.raises(WebSocketConnectionClosedException):
        s.connect()


# --- the worker, driven through a fake adapter ------------------------------ #
class _StopEvent:
    """A `threading.Event` stand-in: `wait()` answers from a script instead of sleeping, and
    records each timeout it was asked for (10 s heartbeat, 15 s backoff)."""

    def __init__(self, answers):
        self.answers = list(answers)
        self.waits: list[float] = []
        self._set = False

    def is_set(self):
        return self._set

    def set(self):
        self._set = True

    def wait(self, timeout):
        self.waits.append(timeout)
        stop = self.answers.pop(0) if self.answers else True       # an exhausted script stops
        self._set = self._set or stop
        return self._set


class _FakeSession:
    def __init__(self, log, connect_error=None, heartbeat_error=None):
        self.log = log
        self.connect_error = connect_error
        self.heartbeat_error = heartbeat_error

    def connect(self):
        self.log.append("connect")
        if self.connect_error is not None:
            raise self.connect_error

    def heartbeat(self):
        self.log.append("heartbeat")
        if self.heartbeat_error is not None:
            raise self.heartbeat_error

    def disconnect(self):
        self.log.append("disconnect")


@pytest.fixture
def worker(tmp_path, monkeypatch):
    """A worker on a throwaway kv, its published `(connected, reason)` states recorded."""
    monkeypatch.setenv("DB_PATH", str(tmp_path / "t.db"))
    import config

    config.get_settings.cache_clear()
    stream.stop()
    published: list[tuple[bool, str]] = []
    real_set_state = stream._set_state

    def record(connected, reason):
        real_set_state(connected, reason)
        published.append((connected, reason))

    monkeypatch.setattr(stream, "_set_state", record)
    w = stream._Worker()
    w.published = published
    yield w
    monkeypatch.undo()
    stream.stop()
    config.get_settings.cache_clear()


def _adapter(monkeypatch, sessions):
    """Install a fake `tds.connector()` whose `open()` hands out `sessions` in order (an exception
    instance in the list is raised by that `open()` instead)."""
    opened: list[tuple[list[str], object]] = []

    def open_session(symbols, on_event):
        opened.append((list(symbols), on_event))
        nxt = sessions.pop(0)
        if isinstance(nxt, BaseException):
            raise nxt
        return nxt

    monkeypatch.setattr(stream.tds, "connector",
                        lambda: types.SimpleNamespace(open=open_session))
    return opened


def test_connect_heartbeat_stop_publishes_the_same_states(worker, monkeypatch):
    log: list[str] = []
    opened = _adapter(monkeypatch, [_FakeSession(log)])
    worker.stop_event = _StopEvent([False, False, True])
    worker._run()
    (syms, on_event), = opened
    assert syms == stream.symbols() and on_event.func == worker._on_event
    assert on_event.keywords["connection"].gen == stream._generation["n"]
    assert log == ["connect", "heartbeat", "heartbeat", "disconnect"]
    assert worker.stop_event.waits == [10, 10, 10]
    assert worker.published == [(True, "streaming")]


@pytest.mark.parametrize("reason", [tds.NO_KEY, tds.NO_SDK])
def test_an_unconfigured_adapter_publishes_its_reason_verbatim(worker, monkeypatch, reason):
    def unavailable():
        raise tds.TwelveDataStreamUnavailable(reason)

    monkeypatch.setattr(stream.tds, "connector", unavailable)
    worker._run()
    assert worker.published == [(False, reason)]
    assert stream.status()["connected"] is False and stream.status()["reason"] == reason


def test_an_open_failure_names_the_exception_then_backs_off_and_reconnects(worker, monkeypatch):
    log: list[str] = []
    _adapter(monkeypatch, [WebSocketConnectionClosedException("401"), _FakeSession(log)])
    worker.stop_event = _StopEvent([False, False, True])         # back off, heartbeat once, stop
    worker._run()
    assert worker.published == [
        (False, "disconnected (WebSocketConnectionClosedException); retrying"),
        (True, "streaming"),
    ]
    assert worker.stop_event.waits == [15, 10, 10]
    assert log == ["connect", "heartbeat", "disconnect"]


def test_a_dropped_socket_mid_session_reads_disconnected_and_stops_during_backoff(worker,
                                                                                monkeypatch):
    log: list[str] = []
    _adapter(monkeypatch, [_FakeSession(log, heartbeat_error=WebSocketConnectionClosedException())])
    worker.stop_event = _StopEvent([False, True])                 # heartbeat raises, then stop in backoff
    worker._run()
    assert worker.published == [
        (True, "streaming"),
        (False, "disconnected (WebSocketConnectionClosedException); retrying"),
    ]
    assert worker.stop_event.waits == [10, 15]
    # the dropped socket is closed before the backoff, so it never stays subscribed.
    assert log == ["connect", "heartbeat", "disconnect"]


def test_a_connect_failure_names_the_exception(worker, monkeypatch):
    log: list[str] = []
    _adapter(monkeypatch, [_FakeSession(log, connect_error=TimeoutError())])
    worker.stop_event = _StopEvent([True])
    worker._run()
    assert worker.published == [(False, "disconnected (TimeoutError); retrying")]


def test_stop_disconnects_the_session_the_worker_holds(worker):
    log: list[str] = []
    worker._ws = _FakeSession(log)
    worker.stop()
    assert log == ["disconnect"] and worker.stop_event.is_set()


def test_the_worker_no_longer_imports_twelvedata_at_all(worker, monkeypatch):
    """A full session runs with `import twelvedata` impossible: the SDK is the adapter's."""
    real_import = builtins.__import__

    def no_twelvedata(name, *a, **k):
        if name.split(".")[0] == "twelvedata":
            raise AssertionError("services/stream.py imported twelvedata")
        return real_import(name, *a, **k)

    _adapter(monkeypatch, [_FakeSession([])])
    worker.stop_event = _StopEvent([True])
    monkeypatch.setattr(builtins, "__import__", no_twelvedata)
    try:
        worker._run()
    finally:
        monkeypatch.setattr(builtins, "__import__", real_import)
    assert worker.published == [(True, "streaming")]
