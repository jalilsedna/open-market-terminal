"""Futures cache keys and entries that keep identity, provenance, original timestamps
and freshness through cache reads (marketdata/futures_cache.py). Network-free and clock-free.
"""
from __future__ import annotations

import ast
import os
from pathlib import Path

import pytest

from marketdata import futures_cache as fc

REPO = Path(__file__).resolve().parents[1]
S = 1_000_000_000
T0 = 1_800_000_000 * S


def put(cache, kind="quote", value=None, *, contract="NQZ6", identity="declared", gen=1,
        event_ns=T0, received_ns=T0 + 150_000_000, now_ns=T0 + S, ttl_s=60, params=None, **kw):
    args = dict(provider="tickstream", root="NQ", contract=contract, identity=identity,
                selection_policy="vendor_declared_front", schema_version=1, params=params,
                event_ns=event_ns, received_ns=received_ns, connection_generation=gen,
                now_ns=now_ns, ttl_s=ttl_s)
    args.update(kw)
    return cache.put(kind, {"bid": "21000.25", "ask": "21000.5"} if value is None else value, **args)


def get(cache, kind="quote", *, contract="NQZ6", now_ns=T0 + 2 * S, params=None, **kw):
    args = dict(provider="tickstream", root="NQ", contract=contract,
                selection_policy="vendor_declared_front", schema_version=1, params=params,
                now_ns=now_ns, threshold_s=5, session_open=True, delay_class=None)
    args.update(kw)
    return cache.get(kind, **args)


# --- keys ---------------------------------------------------------------------------------------- #

def test_the_key_names_the_exact_contract_and_everything_that_changes_the_answer():
    base = dict(provider="tickstream", root="NQ", contract="NQZ6", selection_policy="vendor_declared_front",
                schema_version=1, params={"depth": 1, "side": "both"})
    k = fc.key("quote", **base)
    assert k == fc.key("quote", **{**base, "params": {"side": "both", "depth": 1}})  # order-free
    for change in ({"contract": "NQH7"}, {"provider": "other"}, {"root": "ES"},
                   {"selection_policy": "calendar_front"}, {"schema_version": 2},
                   {"params": {"depth": 2, "side": "both"}}):
        assert fc.key("quote", **{**base, **change}) != k, change
    assert fc.key("candle", **base) != k
    assert "NQZ6" in k                                          # readable: the contract is in the key


def test_parameters_must_be_json_never_silently_stringified():
    with pytest.raises(ValueError):
        fc.key("quote", provider="tickstream", root="NQ", contract="NQZ6",
               selection_policy="vendor_declared_front", schema_version=1, params={"at": object()})


# --- what a read returns ------------------------------------------------------------------------- #

def test_a_read_returns_the_original_timestamps_and_provenance_unchanged():
    c = fc.FuturesCache()
    assert put(c) == (True, None)
    r = get(c)
    assert r["hit"] is True and r["value"] == {"bid": "21000.25", "ask": "21000.5"}
    assert (r["event_ns"], r["received_ns"], r["stored_ns"]) == (T0, T0 + 150_000_000, T0 + S)
    assert r["provenance"] == {"provider": "tickstream", "root": "NQ", "contract": "NQZ6",
                               "identity": "declared", "selection_policy": "vendor_declared_front",
                               "schema_version": 1, "connection_generation": 1}


def test_freshness_is_recomputed_from_the_event_time_at_every_read_never_refreshed_by_a_hit():
    c = fc.FuturesCache()
    put(c)
    first, later = get(c, now_ns=T0 + 2 * S), get(c, now_ns=T0 + 7 * S)
    assert first["freshness"]["age_s"] == 2.0 and later["freshness"]["age_s"] == 7.0
    assert "event_age_over_threshold" in later["freshness"]["reasons"]
    assert later["freshness"]["state"] == "stale"


def test_an_event_time_ahead_of_the_reader_is_future_with_no_tolerance():
    """The rule keeps no clock-skew tolerance."""
    c = fc.FuturesCache()
    put(c, event_ns=T0 + 3 * S, now_ns=T0 + 3 * S)
    r = get(c, now_ns=T0 + 2 * S)
    assert r["freshness"]["state"] == "degraded" and "future_event_time" in r["freshness"]["reasons"]


def test_a_read_cannot_mutate_what_is_cached():
    c = fc.FuturesCache()
    value = {"levels": [1, 2]}
    put(c, value=value)
    value["levels"].append(3)
    got = get(c)["value"]
    got["levels"].append(4)
    assert get(c)["value"] == {"levels": [1, 2]}


# --- what is never cached ------------------------------------------------------------------------ #

@pytest.mark.parametrize("identity, contract", [
    ("unverified", "NQZ6"), ("ambiguous", "NQZ6"), ("unknown", "NQZ6"), ("unavailable", "NQZ6"),
    ("declared", None), ("declared", ""), ("resolved", None),
])
def test_a_value_without_an_exact_contract_is_never_cached(identity, contract):
    c = fc.FuturesCache()
    assert put(c, identity=identity, contract=contract) == (False, "no_exact_contract")
    assert c.stats()["entries"] == 0


def test_a_resolved_identity_is_as_exact_as_a_declared_one():
    c = fc.FuturesCache()
    assert put(c, identity="resolved") == (True, None)


@pytest.mark.parametrize("bad", [{"event_ns": None}, {"event_ns": 0}, {"ttl_s": 0}, {"ttl_s": -1},
                                 {"received_ns": "x"}, {"now_ns": 1.5}])
def test_unusable_times_are_refused_or_rejected(bad):
    c = fc.FuturesCache()
    if "ttl_s" in bad or "now_ns" in bad:
        with pytest.raises(ValueError):
            put(c, **bad)
    else:
        assert put(c, **bad) == (False, "no_event_time" if "event_ns" in bad else "bad_received_time")


# --- expiry, roll, reconnect, invalidation ------------------------------------------------------- #

def test_an_entry_expires_after_its_ttl_and_is_dropped():
    c = fc.FuturesCache()
    put(c, ttl_s=10, now_ns=T0)
    assert get(c, now_ns=T0 + 10 * S)["hit"] is True
    r = get(c, now_ns=T0 + 10 * S + 1)
    assert (r["hit"], r["reason"]) == (False, "expired") and c.stats()["entries"] == 0


def test_a_roll_drops_the_old_contracts_live_state_and_refuses_late_live_values():
    c = fc.FuturesCache()
    put(c, "quote")
    put(c, "candle", value={"o": 1}, params={"interval": "1h", "start_s": 1})
    c.note_roll("NQ", "NQH7")
    assert get(c, "quote") == {"hit": False, "reason": "miss"}           # the old front's quote is gone
    assert get(c, "candle", params={"interval": "1h", "start_s": 1})["hit"] is True  # closed history stays
    assert put(c, "quote", now_ns=T0 + 2 * S) == (False, "not_front_contract")    # a late old-front quote
    assert put(c, "quote", contract="NQH7", now_ns=T0 + 2 * S) == (True, None)
    assert get(c, "quote", contract="NQH7")["provenance"]["contract"] == "NQH7"


def test_a_reconnect_drops_live_state_of_older_generations_and_refuses_it_after():
    c = fc.FuturesCache()
    put(c, "book", gen=1)
    put(c, "candle", value={"o": 1}, gen=1, params={"interval": "1h", "start_s": 1})
    c.note_reconnect("NQ", 2)
    assert get(c, "book")["hit"] is False
    assert get(c, "candle", params={"interval": "1h", "start_s": 1})["hit"] is True
    assert put(c, "book", gen=1, now_ns=T0 + 2 * S) == (False, "stale_generation")
    assert put(c, "book", gen=None, now_ns=T0 + 2 * S) == (False, "stale_generation")
    assert put(c, "book", gen=2, now_ns=T0 + 2 * S) == (True, None)


def test_invalidation_by_root_or_everything():
    c = fc.FuturesCache()
    put(c)
    put(c, root="ES", contract="ESZ6")
    c.invalidate("NQ")
    assert get(c)["hit"] is False and get(c, root="ES", contract="ESZ6")["hit"] is True
    c.invalidate()
    assert c.stats()["entries"] == 0


def test_the_cache_is_bounded_oldest_out():
    c = fc.FuturesCache(max_entries=2)
    for i in range(3):
        put(c, params={"i": i}, now_ns=T0 + i)
    assert get(c, params={"i": 0})["hit"] is False
    assert get(c, params={"i": 1})["hit"] is True and get(c, params={"i": 2})["hit"] is True
    assert c.stats() == {"entries": 2, "evicted": 1, "refused": {}}


def test_a_roll_keeps_accepting_old_front_history():
    """Review N9: a closed NQZ6 candle is still true of NQZ6 after the roll to NQH7."""
    c = fc.FuturesCache()
    c.note_roll("NQ", "NQH7")
    assert put(c, "candle", value={"o": 1}, params={"interval": "1h", "start_s": 1}) == (True, None)


def test_a_late_lower_reconnect_notice_never_moves_the_generation_back():
    """Review N1: a delayed notice for generation 2 after 3 drops nothing and changes nothing."""
    c = fc.FuturesCache()
    c.note_reconnect("NQ", 3)
    put(c, "book", gen=3)
    assert c.note_reconnect("NQ", 2) == 0
    assert get(c, "book")["hit"] is True
    assert put(c, "book", gen=3, event_ns=T0 + 1, now_ns=T0 + 2 * S) == (True, None)
    assert c.stats()["refused"] == {"stale_reconnect_notice": 1}


def test_an_older_event_never_replaces_a_newer_one_under_the_same_key():
    """Review N2: an out-of-order or retried write keeps the newer value."""
    c = fc.FuturesCache()
    put(c, value={"v": "new"}, event_ns=T0 + 5 * S, now_ns=T0 + 5 * S)
    assert put(c, value={"v": "old"}, event_ns=T0, now_ns=T0 + 6 * S) == (False, "older_event")
    assert get(c, now_ns=T0 + 6 * S)["value"] == {"v": "new"}
    assert put(c, value={"v": "same-second"}, event_ns=T0 + 5 * S, now_ns=T0 + 7 * S) == (True, None)


def test_an_expired_entry_never_blocks_an_older_event_write():
    """Review r2 R2: expired means gone, even before a read purges it."""
    c = fc.FuturesCache()
    put(c, value={"v": "new"}, event_ns=T0 + 5 * S, now_ns=T0 + 5 * S, ttl_s=1)
    assert put(c, value={"v": "old"}, event_ns=T0, now_ns=T0 + 7 * S) == (True, None)
    r = get(c, now_ns=T0 + 7 * S)
    assert r["value"] == {"v": "old"} and r["event_ns"] == T0


def test_a_re_put_restarts_the_entrys_life():
    c = fc.FuturesCache()
    put(c, ttl_s=10, now_ns=T0)
    put(c, ttl_s=10, now_ns=T0 + 8 * S)
    r = get(c, now_ns=T0 + 15 * S)
    assert r["hit"] is True and r["stored_ns"] == T0 + 8 * S


def test_a_missing_receipt_time_round_trips_as_none():
    c = fc.FuturesCache()
    put(c, received_ns=None)
    assert get(c)["received_ns"] is None


def test_the_readers_entitlement_and_faults_reach_the_freshness_rule():
    c = fc.FuturesCache()
    put(c)
    assert get(c, delay_class="delayed")["freshness"]["state"] == "stale"
    assert get(c, delay_class="realtime")["freshness"]["state"] == "live"
    r = get(c, delay_class="realtime", faults=("disconnected",))
    assert r["freshness"]["state"] == "degraded" and "disconnected" in r["freshness"]["reasons"]


@pytest.mark.parametrize("bad", [{"contract": "NQ:Z6"}, {"root": "N:Q"}, {"provider": ""},
                                 {"selection_policy": "a:b"}, {"schema_version": "1"},
                                 {"gen": True}, {"ttl_s": 1e-10}])
def test_malformed_key_fields_and_settings_are_programming_errors(bad):
    with pytest.raises(ValueError):
        put(fc.FuturesCache(), **bad)


def test_a_non_string_contract_is_never_an_exact_contract():
    assert put(fc.FuturesCache(), contract=123) == (False, "no_exact_contract")


def test_concurrent_writers_never_leave_an_old_front_live_value_after_a_roll():
    import threading
    c = fc.FuturesCache()
    errors = []

    def writer(i):
        try:
            for j in range(200):
                put(c, params={"i": i, "j": j}, now_ns=T0 + j)
                get(c, params={"i": i, "j": j})
        except Exception as exc:  # noqa: BLE001 — the test reports it
            errors.append(exc)

    threads = [threading.Thread(target=writer, args=(i,)) for i in range(4)]
    for t in threads:
        t.start()
    c.note_roll("NQ", "NQH7")
    for t in threads:
        t.join()
    # No second notice (review r2 R1): every put either landed before the roll and was dropped by it,
    # or came after it and was refused — the check-and-store is one locked step.
    assert errors == []
    assert all(get(c, params={"i": i, "j": j})["hit"] is False for i in range(4) for j in range(200))


def test_refusals_are_counted_by_reason():
    c = fc.FuturesCache()
    put(c, identity="unverified")
    c.note_reconnect("NQ", 3)
    put(c, "book", gen=1)
    assert c.stats()["refused"] == {"no_exact_contract": 1, "stale_generation": 1}


# --- default OFF --------------------------------------------------------------------------------- #

def test_nothing_in_the_app_uses_the_futures_cache_yet():
    """Default OFF: the closed candles and the quote facade adopt it later, each behind its
    own switch."""
    skip = {".venv", ".git", "node_modules", ".claude", "web", "tests", "__pycache__"}
    users = []
    for root, dirs, files in os.walk(REPO):
        dirs[:] = [d for d in dirs if d not in skip]
        for name in files:
            path = Path(root) / name
            rel = path.relative_to(REPO).as_posix()
            if not name.endswith(".py") or rel == "marketdata/futures_cache.py":
                continue
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"), filename=rel)):
                names = []
                if isinstance(node, ast.Import):
                    names = [a.name for a in node.names]
                elif isinstance(node, ast.ImportFrom):
                    base = ("." * node.level) + (node.module or "")
                    names = [base] + [f"{base}.{a.name}" for a in node.names]
                elif isinstance(node, ast.Constant) and isinstance(node.value, str):
                    names = [node.value]
                if any(n == "marketdata.futures_cache" or n.startswith("marketdata.futures_cache.")
                       or (n.startswith(".") and n.rstrip(".").endswith("futures_cache")) for n in names):
                    users.append(rel)
    assert users == []
