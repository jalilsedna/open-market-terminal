"""The TickStream feed owner and the process-wide connection budget.

Network-free: a scripted fake transport (each session is a list of frames and an end reason) and,
for the redaction case, the real `transport.run_session` over a fake connect. No socket, no key,
no install. Nothing here starts the feed in the app — that is pinned at the bottom.
"""
from __future__ import annotations

import ast
import json
import threading
from pathlib import Path

import pytest

from dataservices import tickstream_feed as tf
from providers.tickstream import transport as tst

REPO = Path(__file__).resolve().parents[1]
NOW_S = 1_790_000_000
_NS = 1_000_000_000


def _trade(sym="NQ", ts=NOW_S):
    return json.dumps({"type": "tick", "symbol": sym, "price": 21000.25, "size": 1,
                       "side": "buy", "exch": "CME", "ts": ts})


def _book(sym="NQ", ts=NOW_S):
    return json.dumps({"type": "book", "symbol": sym, "bids": [[21000.0, 3]],
                       "asks": [[21000.25, 2]], "imbalance": 0.2, "ts": ts})


def _error(code):
    return json.dumps({"type": "error", "error": {"code": code, "message": "x"}})


class FakeTransport:
    """`sessions`: one (frames, end_reason) per connection; a TransportError instance raises."""

    NOT_CONFIGURED = tst.NOT_CONFIGURED

    def __init__(self, sessions, *, installed=True, keyed=True, stop_after_last=False):
        self.sessions = list(sessions)
        self.installed, self.keyed = installed, keyed
        self.stop_after_last = stop_after_last
        self.calls = []

    def client_installed(self):
        return self.installed

    def configured(self):
        return self.keyed

    def run_session(self, symbols, channels, *, on_message, on_tick, stop):
        self.calls.append((list(symbols), tuple(channels)))
        if not self.sessions:
            stop.set()
            return tst.STOPPED
        item = self.sessions.pop(0)
        if isinstance(item, Exception):
            raise item
        frames, end = item
        for i, raw in enumerate(frames):
            on_tick(NOW_S * _NS + i)
            reason = on_message(raw, NOW_S * _NS + i)
            if reason:
                return reason
        if self.stop_after_last and not self.sessions:
            stop.set()                                 # the owner's stop, as `FeedOwner.stop` sets it
        return end


class NoBackoff:
    def next_delay(self):
        return 1.0

    def reset(self):
        pass


def _owner(sessions, *, budget=None, waits=None, installed=True, keyed=True, stop_after_last=False,
           **kw):
    budget = budget or tf.ConnectionBudget()
    waits = [] if waits is None else waits

    def wait(delay):
        waits.append(delay)
        return False
    transport = FakeTransport(sessions, installed=installed, keyed=keyed, stop_after_last=stop_after_last)
    return tf.FeedOwner(["NQ"], transport=transport, budget=budget, clock_ns=lambda: NOW_S * _NS,
                        backoff=NoBackoff(), wait=wait, **kw), budget


def _run(owner):
    owner.start()
    owner.thread.join(timeout=10)
    assert not owner.thread.is_alive()


# --- the budget --------------------------------------------------------------------------- #

def test_the_roles_always_leave_a_vendor_slot_free_for_a_restart():
    assert sum(tf.ROLE_LIMITS.values()) < tf.VENDOR_CONNECTIONS
    with pytest.raises(ValueError):
        tf.ConnectionBudget({"feed": 2, "observation": 1})


def test_each_role_holds_at_most_its_limit_and_release_frees_it_once():
    b = tf.ConnectionBudget()
    feed = b.acquire("feed")
    with pytest.raises(tf.BudgetRefused, match="feed connection is already held"):
        b.acquire("feed")
    with pytest.raises(tf.BudgetRefused, match="unknown connection role"):
        b.acquire("observation")                       # the NQ collector's role went out
    feed.release()
    feed.release()                                     # idempotent: never frees a slot twice
    assert b.snapshot()["held"] == {"feed": 0}
    b.acquire("feed").release()


def test_a_slot_refusal_holds_every_new_lease_until_the_dead_slot_can_have_cleared():
    t = [100.0]
    b = tf.ConnectionBudget(clock=lambda: t[0])
    b.hold_off()
    with pytest.raises(tf.BudgetRefused, match="slot to be released"):
        b.acquire("feed")
    t[0] += tf.SLOT_RELEASE_S
    b.acquire("feed").release()
    assert b.snapshot()["refusals"] == {"hold_off": 1}


# --- start refusals ----------------------------------------------------------------------- #

@pytest.mark.parametrize("kw, reason", [({"keyed": False}, tst.NOT_CONFIGURED),
                                        ({"installed": False}, "websocket-client not installed")])
def test_an_unready_feed_refuses_to_start_and_takes_no_lease(kw, reason):
    owner, budget = _owner([], **kw)
    with pytest.raises(tf.BudgetRefused, match=reason):
        owner.start()
    assert owner.thread is None and budget.snapshot()["held"]["feed"] == 0


def test_a_second_feed_in_the_process_is_refused_by_the_budget():
    budget = tf.ConnectionBudget()
    held = budget.acquire("feed")
    owner, _ = _owner([], budget=budget)
    with pytest.raises(tf.BudgetRefused, match="already held"):
        owner.start()
    held.release()


@pytest.mark.parametrize("bad", [[], ["nq"], ["NQ;ES"], ["TOOLONGX"], [f"R{i}" for i in range(17)]])
def test_the_root_set_is_bounded_and_well_formed(bad):
    with pytest.raises(ValueError):
        tf.validate_symbols(bad)


# --- fan-out, generations, overflow ------------------------------------------------------- #

def test_every_subscriber_gets_every_frame_with_its_generation():
    owner, budget = _owner([([_trade(), _book()], "closed by server")], stop_after_last=True)
    a, b = owner.subscribe("a"), owner.subscribe("b")
    _run(owner)
    for sub in (a, b):
        frames = [e for e in sub.drain() if e["event"] == "frame"]
        assert [f["parsed"]["kind"] for f in frames] == ["trade", "book"]
        assert {f["generation"] for f in frames} == {1}
        assert frames[0]["raw"] == _trade()            # exactly as received
    st = owner.status()
    assert st["frames"] == {"trade": 1, "book": 1}
    assert st["subscriptions"] == {"NQ:ticks": "receiving", "NQ:book": "receiving"}
    assert budget.snapshot()["held"]["feed"] == 0       # the lease left with the thread


def test_book_is_asked_for_every_futures_root_one_frame_each():
    """The renewed plan serves a book for every futures root (box probe 2026-11-26). One frame
    for each root, so a refusal of one root cannot take the others. A level symbol has no book."""
    asked = tf.channel_symbols(["NQ", "GC", "6E"], ("SPY",))
    assert asked == {"ticks": ["NQ", "GC", "6E", "SPY"], "book": ["NQ", "GC", "6E"]}
    sent = [json.loads(f) for f in tst.subscribe_frames(["NQ", "GC"], tf.channel_symbols(["NQ", "GC"]))]
    assert [(f["channel"], f["symbols"]) for f in sent] == [
        ("ticks", ["NQ", "GC"]), ("book", ["NQ"]), ("book", ["GC"])]
    assert tf.PRIMARY_BOOK_ROOTS == frozenset({"NQ"})


def test_every_root_has_a_book_subscription():
    transport = FakeTransport([([], "closed by server")], stop_after_last=True)
    owner = tf.FeedOwner(["NQ", "GC"], transport=transport, budget=tf.ConnectionBudget(),
                         clock_ns=lambda: NOW_S * _NS, backoff=NoBackoff(), wait=lambda d: False)
    _run(owner)
    assert set(owner.status()["subscriptions"]) == {"NQ:ticks", "NQ:book", "GC:ticks", "GC:book"}


def test_a_reconnect_is_a_new_generation_and_subscriptions_start_over():
    owner, _ = _owner([([_trade()], "socket error (OSError)"), ([], "closed by server")],
                      max_failed_sessions=1)
    sub = owner.subscribe("s")
    _run(owner)
    events = [(e["event"], e["generation"]) for e in sub.drain()]
    assert events[:4] == [("connecting", 1), ("frame", 1), ("disconnected", 1), ("connecting", 2)]
    st = owner.status()
    assert st["generation"] == 2
    assert st["subscriptions"] == {"NQ:ticks": "requested", "NQ:book": "requested"}
    assert st["continuity"].startswith("unproven")


def test_an_overflowing_subscriber_is_counted_and_marked_untrusted_never_silently():
    owner, _ = _owner([([_trade(), _trade(), _trade()], "closed by server")])
    small, roomy = owner.subscribe("small", maxlen=2), owner.subscribe("roomy")
    _run(owner)
    snap = small.snapshot()
    assert snap["dropped"] >= 1 and snap["untrusted_since_generation"] == 1
    assert roomy.snapshot()["dropped"] == 0
    assert len([e for e in roomy.drain() if e["event"] == "frame"]) == 3


# --- bounded retries, refusals, stop ------------------------------------------------------ #

def test_sessions_without_data_stop_for_operator_attention_and_release_the_slot():
    owner, budget = _owner([([], "closed by server")] * 3, max_failed_sessions=3)
    _run(owner)
    st = owner.status()
    assert st["phase"] == "ended" and st["end_reason"].startswith(tf.NEEDS_OPERATOR)
    assert budget.snapshot()["held"]["feed"] == 0


def test_a_too_many_connections_refusal_waits_out_the_dead_slot_and_holds_the_budget():
    waits = []
    owner, budget = _owner([([_error("too_many_connections")], "closed by server"),
                            ([_trade()], "closed by server")], waits=waits, max_failed_sessions=5)
    _run(owner)
    assert waits[0] >= tf.SLOT_RELEASE_S
    assert owner.status()["error_codes"] == {"too_many_connections": 1}
    assert budget.snapshot()["refusals"] == {}
    with pytest.raises(tf.BudgetRefused, match="slot to be released"):
        budget.acquire("feed")


def test_a_refused_slot_outlives_an_owner_that_ends_on_the_refusal():
    """Review F1: the session that hits the retry cap is the refused one; the hold-off must still be
    recorded, or the next lease after this owner ends connects at once against the refusal."""
    owner, budget = _owner([([_error("too_many_connections")], "closed by server")],
                           max_failed_sessions=1)
    _run(owner)
    st = owner.status()
    assert st["needs_operator"] is True and st["end_reason"].startswith(tf.NEEDS_OPERATOR)
    with pytest.raises(tf.BudgetRefused, match="slot to be released"):
        budget.acquire("feed")


def test_a_session_with_data_and_no_refusal_sets_no_hold_off():
    owner, budget = _owner([([_trade()], "closed by server")], stop_after_last=True)
    _run(owner)
    assert budget.snapshot()["hold_off_s"] == 0 and owner.status()["needs_operator"] is False
    budget.acquire("feed").release()


def test_a_missing_key_at_connect_ends_the_feed_without_retrying():
    owner, budget = _owner([tst.TransportError(tst.NOT_CONFIGURED)])
    _run(owner)
    assert owner.status()["end_reason"] == tst.NOT_CONFIGURED
    assert len(owner.transport.calls) == 1 and budget.snapshot()["held"]["feed"] == 0


def test_stop_ends_the_feed_tells_subscribers_and_releases_the_slot():
    gate = threading.Event()

    class Blocking(FakeTransport):
        def run_session(self, symbols, channels, *, on_message, on_tick, stop):
            gate.set()
            stop.wait(10)
            return tst.STOPPED
    budget = tf.ConnectionBudget()
    owner = tf.FeedOwner(["NQ", "ES"], transport=Blocking([]), budget=budget,
                         backoff=NoBackoff(), wait=lambda d: False)
    sub = owner.subscribe("s")
    owner.start()
    assert gate.wait(5)
    assert budget.snapshot()["held"]["feed"] == 1
    owner.stop()
    assert owner.status()["end_reason"] == tst.STOPPED
    assert sub.drain()[-1]["event"] == "ended"
    assert budget.snapshot()["held"]["feed"] == 0


def test_no_key_or_secret_url_reaches_the_status_or_a_subscriber(caplog):
    secret = "SECRET-KEY-0123456789"

    class Real(FakeTransport):
        def run_session(self, symbols, channels, *, on_message, on_tick, stop):
            def connect(url):
                raise OSError(f"cannot reach {url}")   # an exception that quotes the URL
            return tst.run_session(symbols, channels, on_message=on_message, on_tick=on_tick,
                                   stop=stop, connect=connect, timeout_exc=TimeoutError,
                                   key_reader=lambda: secret)
    budget = tf.ConnectionBudget()
    owner = tf.FeedOwner(["NQ"], transport=Real([]), budget=budget, backoff=NoBackoff(),
                         max_failed_sessions=2, wait=lambda d: False)
    sub = owner.subscribe("s")
    owner.start()
    owner.thread.join(timeout=10)
    blob = json.dumps(owner.status()) + json.dumps(sub.drain(), default=str) + caplog.text
    assert secret not in blob and "key=" not in blob
    assert owner.status()["end_reason"].startswith(tf.NEEDS_OPERATOR)


# --- not activation ----------------------------------------------------------------------- #

def test_only_the_feed_runtime_builds_a_feed_owner():
    """The feed runtime (`dataservices/tickstream_runtime.py`) is the ONE
    builder, and it starts only when the operator sets `tickstream_feed_roots` (activation)."""
    skip = {".venv", ".git", "node_modules", ".claude", "web", "tests"}
    users = []
    for p in REPO.rglob("*.py"):
        if set(p.relative_to(REPO).parts) & skip or p.relative_to(REPO).as_posix() == "dataservices/tickstream_feed.py":
            continue
        for node in ast.walk(ast.parse(p.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Attribute) and node.attr == "FeedOwner":
                users.append(p.relative_to(REPO).as_posix())
            elif isinstance(node, ast.Name) and node.id == "FeedOwner":
                users.append(p.relative_to(REPO).as_posix())
    assert set(users) == {"dataservices/tickstream_runtime.py"}
