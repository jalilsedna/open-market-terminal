"""Freshness classified from EVENT time, fail closed (marketdata/event_freshness.py).

Network-free and clock-free: every instant is an explicit integer, and every threshold is the
caller's (the owner windows in `dataservices/tickstream_state.py` are used as examples, never as
defaults).
"""
from __future__ import annotations

import ast
import inspect
import os
from pathlib import Path

import pytest

from dataservices.tickstream_state import BOOK_LIVE_WINDOW_S, TRADE_STALE_AFTER_S
from marketdata import event_freshness as ef
from services import freshness as presentation

REPO = Path(__file__).resolve().parents[1]
S = ef.SECONDS
NOW = 1_800_000_000 * 1_000_000_000          # an arbitrary instant, ns


def classify(**over):
    kw = {"event_ns": NOW - 2 * S, "now_ns": NOW, "threshold_s": BOOK_LIVE_WINDOW_S,
          "session_open": True, "delay_class": "realtime", "identity_declared": True, "faults": ()}
    kw.update(over)
    return ef.classify(**kw)


# --- live needs every condition ------------------------------------------------------------------ #

def test_a_fresh_realtime_declared_event_in_an_open_session_is_live():
    f = classify()
    assert (f.state, f.reasons, f.age_s) == ("live", (), 2.0)


@pytest.mark.parametrize("over, state, reason", [
    ({"delay_class": "delayed"}, "stale", "vendor_delayed"),
    ({"delay_class": None}, "unknown", "entitlement_unknown"),
    ({"delay_class": "15min"}, "unknown", "entitlement_unknown"),       # not a class this rule knows
    ({"session_open": None}, "unknown", "session_unknown"),
    ({"session_open": False}, "closed", "session_closed"),
    ({"event_ns": NOW - 6 * S}, "stale", "event_age_over_threshold"),
    ({"identity_declared": False}, "degraded", "identity_not_declared"),
    ({"faults": ("disconnected",)}, "degraded", "disconnected"),
])
def test_each_missing_condition_alone_prevents_live(over, state, reason):
    f = classify(**over)
    assert f.state == state and f.reasons == (reason,), f


def test_tickstream_records_today_are_never_live_because_the_vendor_sends_no_delay_class():
    """`FeedMeta.delay_class` is None on every TickStream record (providers/tickstream/canonical.py):
    without the caller's entitlement the answer is `unknown`, never a guessed `live`."""
    assert classify(delay_class=None).state == "unknown"


# --- event time, never receipt time --------------------------------------------------------------- #

def test_age_comes_from_event_time_and_there_is_no_receipt_input_to_freshen_it():
    assert set(inspect.signature(ef.classify).parameters) == {
        "event_ns", "now_ns", "threshold_s", "session_open", "delay_class", "identity_declared", "faults"}
    f = classify(event_ns=NOW - 31 * S, threshold_s=TRADE_STALE_AFTER_S)
    assert f.state == "stale" and f.age_s == 31.0


def test_the_threshold_is_inclusive_and_is_the_callers():
    assert classify(event_ns=NOW - 5 * S, threshold_s=5).state == "live"
    assert classify(event_ns=NOW - 5 * S - 1, threshold_s=5).state == "stale"
    assert classify(event_ns=NOW - 20 * S, threshold_s=TRADE_STALE_AFTER_S).state == "live"


@pytest.mark.parametrize("bad", [0, -1, float("nan"), float("inf"), None, True, "5"])
def test_a_missing_or_nonsense_threshold_is_a_programming_error(bad):
    with pytest.raises(ValueError):
        classify(threshold_s=bad)


@pytest.mark.parametrize("bad", [None, True, 1.8e18, "1800000000000000000"])
def test_a_nonsense_clock_is_a_programming_error(bad):
    with pytest.raises(ValueError):
        classify(now_ns=bad)


@pytest.mark.parametrize("event", [None, 0, -5, True, 1.5e18, "1800000000"])
def test_an_unusable_event_time_is_unknown_never_fresh(event):
    f = classify(event_ns=event)
    assert (f.state, f.age_s) == ("unknown", None) and "no_event_time" in f.reasons


def test_an_event_ahead_of_the_clock_is_never_live_and_has_no_age():
    """A vendor stamp is truncated, so it is never legitimately AHEAD of the true time: ahead means
    the clocks disagree. No tolerance is chosen here (review N1)."""
    assert classify(event_ns=NOW).state == "live" and classify(event_ns=NOW).age_s == 0.0
    for ahead in (1, 1_000, S):
        f = classify(event_ns=NOW + ahead)
        assert (f.state, f.age_s, f.reasons) == ("degraded", None, ("future_event_time",)), ahead


# --- precedence and reasons ---------------------------------------------------------------------- #

def test_every_failing_condition_is_named_and_the_worst_state_wins():
    f = classify(event_ns=NOW - 60 * S, session_open=None, delay_class=None,
                 identity_declared=False, faults=("out_of_order", "duplicate", "out_of_order"))
    assert f.state == "degraded"
    assert f.reasons == ("duplicate", "out_of_order", "identity_not_declared",
                         "event_age_over_threshold", "session_unknown", "entitlement_unknown")


def test_stale_outranks_an_unknown_entitlement_and_unknown_event_time_outranks_stale():
    assert classify(event_ns=NOW - 60 * S, delay_class=None).state == "stale"
    assert classify(event_ns=None, session_open=False).state == "unknown"


def test_a_closed_session_is_closed_at_any_event_age():
    f = classify(session_open=False, event_ns=NOW - 3 * 86_400 * S)
    assert f.state == "closed"
    assert "session_closed" in f.reasons and "event_age_over_threshold" in f.reasons


def test_a_closed_session_with_a_vendor_delayed_feed_is_stale():
    f = classify(session_open=False, delay_class="delayed")
    assert f.state == "stale" and "session_closed" in f.reasons


def test_a_closed_session_with_a_fault_is_degraded():
    f = classify(session_open=False, faults=("disconnected",))
    assert f.state == "degraded" and "session_closed" in f.reasons


def test_a_vendor_delayed_feed_is_stale_with_its_reason():
    f = classify(delay_class="delayed", session_open=None)
    assert f.state == "stale" and "vendor_delayed" in f.reasons


@pytest.mark.parametrize("faults", [("",), ("  ",), ("two words",), ("Disconnected",), ("a/b",),
                                    (None, "a"), (3,), "disconnected", b"disconnected"])
def test_a_fault_must_be_a_stable_snake_case_reason_in_a_collection(faults):
    with pytest.raises(ValueError):
        classify(faults=faults)


def test_a_fault_outranks_a_missing_event_time():
    f = classify(event_ns=None, faults=("disconnected",))
    assert f.state == "degraded" and f.reasons == ("disconnected", "no_event_time")


@pytest.mark.parametrize("value", [1, "yes", None])
def test_only_true_declares_the_contract(value):
    assert classify(identity_declared=value).state == "degraded"


@pytest.mark.parametrize("value", [0, 1, "open", "closed"])
def test_only_true_and_false_are_a_known_session(value):
    f = classify(session_open=value)
    assert f.state == "unknown" and f.reasons == ("session_unknown",)


def test_the_states_are_exactly_the_presentation_vocabulary():
    """One vocabulary: `services/freshness.py` renders these and degrades anything else to unknown."""
    assert set(ef.STATES) == set(presentation._VALID_STATES)
    for over in ({}, {"delay_class": "delayed"}, {"event_ns": None}, {"session_open": False},
                 {"faults": ("x",)}):
        state = classify(**over).state
        assert presentation.freshness_metadata(state=state, observed_at=None, age_seconds=None,
                                               provider=None)["state"] == state


def test_the_result_carries_no_actionability():
    """Another rule owns `actionable`; this rule only says how fresh."""
    f = classify()
    assert not hasattr(f, "actionable") and set(f.as_dict()) == {"state", "reasons", "age_s"}


# --- default OFF ---------------------------------------------------------------------------------- #

def test_only_the_quote_facade_the_owner_quote_and_the_futures_cache_use_the_freshness_rule():
    """Default OFF: its callers are the futures quote facade (SHADOW, behind
    `futures_live_quotes`), the owner's latest quote (behind `futures_quote_source`) and the
    futures cache (used by nothing yet). No other surface label reads it."""
    skip = {".venv", ".git", "node_modules", ".claude", "web", "tests", "__pycache__"}
    users = []
    for root, dirs, files in os.walk(REPO):
        dirs[:] = [d for d in dirs if d not in skip]
        for name in files:
            path = Path(root) / name
            rel = path.relative_to(REPO).as_posix()
            if not name.endswith(".py") or rel == "marketdata/event_freshness.py":
                continue
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"), filename=rel)):
                names = []
                if isinstance(node, ast.Import):
                    names = [a.name for a in node.names]
                elif isinstance(node, ast.ImportFrom):
                    base = ("." * node.level) + (node.module or "")
                    names = [base] + [f"{base}.{a.name}" for a in node.names]
                elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                    names = [node.value]                       # importlib.import_module("…")
                if any(n == "marketdata.event_freshness" or n.startswith("marketdata.event_freshness.")
                       or (n.startswith(".") and n.rstrip(".").endswith("event_freshness")) for n in names):
                    users.append(rel)
    assert sorted(set(users)) == ["dataservices/futures_quote.py", "dataservices/tickstream_quote.py",
                                  "marketdata/futures_cache.py"]
