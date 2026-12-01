"""TickStream completed bars from VERIFIED coverage (dataservices/tickstream_bars.py).

Network-free and clock-free. REST pages are synthetic (`/ticks` shapes from the vendor docs read
2026-10-17); the live side is a fake view with the runtime's methods. It proves the verification rule —
live and REST agree per second, identity re-confirmed after the span, one connection covered it — and
the bar statuses, not anything about the vendor.
"""
from __future__ import annotations

import json
import sqlite3
from decimal import Decimal

import pytest

from dataservices import tickstream_bars as tb
from providers.tickstream.transport import TransportError

US = 1_000_000
#: 2026-10-28 15:00:00 CT (20:00 UTC) — inside the CME trading day, a 5-minute boundary.
T = 1_793_217_600
assert T % tb.SPAN_S == 0
D = Decimal


def row(ts_s, price="21000.25", size=1, side="buy", us=500):
    return {"ts": ts_s * US + us, "price": float(price), "size": size, "side": side}


def page(rows, **kw):
    return json.dumps({"ticks": rows, **kw})


class Rest:
    """`fetch(root, start_s, limit=)` over a fixed list of REST rows."""

    def __init__(self, rows, *, fail=None):
        self.rows = sorted(rows, key=lambda r: r["ts"])
        self.fail = fail
        self.calls = []

    def __call__(self, root, start_s, *, limit):
        self.calls.append((root, start_s, limit))
        if self.fail:
            raise self.fail
        return page([r for r in self.rows if r["ts"] >= start_s * US][:limit])


def live_print(ts_s, price="21000.25", size=1, side="buy", contract="NQZ6", since=1_000):
    return {"ts_s": ts_s, "price": D(price), "size": D(size), "side": side, "contract": contract,
            "contract_since_s": since}


class Live:
    """The runtime's view, as the verifier reads it."""

    def __init__(self, prints=(), *, coverage=None, start=T - 60, table=None, observed=frozenset(),
                 connection=None):
        self._prints = list(prints)
        self._coverage = coverage
        self._connection = connection
        self.start = start
        self.table = table if table is not None else {("NQZ6", 1_000): T + 10_000}
        self.observed = frozenset(observed)

    def observed_since(self, root):
        return self.observed

    def coverage_start_s(self, root):
        return self.start

    def coverage(self, root, s, e):
        return self._coverage

    def prints(self, root, s, e):
        return [p for p in self._prints if s <= p["ts_s"] < e]

    def declaration_table(self, root):
        return dict(self.table)

    def connection(self, root):
        return self._connection


# --- REST coverage -------------------------------------------------------------------------------- #

def test_rest_covers_a_span_only_with_a_print_at_or_after_its_end():
    assert tb.read_rest_span("NQ", T, T + 300, fetch=Rest([row(T + 10), row(T + 300)]))["status"] == "covered"
    out = tb.read_rest_span("NQ", T, T + 300, fetch=Rest([row(T + 10)]))
    assert out["status"] == "pending" and [r["ts_us"] // US for r in out["rows"]] == [T + 10]


@pytest.mark.parametrize("payload, reason", [
    ({"ticks": [row(T), {"ts": "x"}, row(T + 400)]}, "1 unreadable row(s)"),
    ({"ticks": [row(T + 400)], "history_clamped": True}, "the vendor clamped the history window"),
    ({"ticks": [row(T + 400), row(T + 1)]}, "a /ticks page went back across a second"),
    ({"nope": []}, "a /ticks page had no tick list"),
])
def test_rest_refuses_a_page_it_cannot_prove(payload, reason):
    out = tb.read_rest_span("NQ", T, T + 300, fetch=lambda *a, **k: json.dumps(payload))
    assert (out["status"], out["reason"]) == ("incomplete", reason)


def test_rest_keeps_a_swap_inside_one_second_and_counts_it():
    """The same rule as order flow and the backfill. The agreement is per
    second, so a swap inside one second cannot change it; bar rows follow REST microsecond order."""
    out = tb.read_rest_span("NQ", T, T + 300, fetch=lambda *a, **k: json.dumps(
        {"ticks": [row(T + 1, "2", us=900), row(T + 1, "1", us=200), row(T + 400)]}))
    assert (out["status"], out["swaps_in_second"]) == ("covered", 1)
    assert [r["price"] for r in out["rows"]] == [Decimal("1"), Decimal("2")]


def test_rest_pages_without_a_cursor_and_drops_repeated_rows():
    rows = [row(T + i) for i in range(5)] + [row(T + 400)]
    out = tb.read_rest_span("NQ", T, T + 300, fetch=Rest(rows), limit=3)
    assert out["status"] == "covered" and len(out["rows"]) == 5


def test_a_failed_read_is_unavailable_with_the_fixed_reason():
    """A read that FAILED says nothing about the data (review B3): `unavailable`, never `incomplete`."""
    out = tb.read_rest_span("NQ", T, T + 300, fetch=Rest([], fail=TransportError("ticks read refused (HTTP 403)")))
    assert (out["status"], out["reason"]) == ("unavailable", "ticks read refused (HTTP 403)")


def test_a_truncated_page_is_followed_whatever_its_length():
    """The vendor may cap a page below the requested limit (review N2): `truncated: true` pages on."""
    pages = [page([row(T + 1), row(T + 2)], truncated=True), page([row(T + 3), row(T + 300)], truncated=True)]
    calls = []

    def fetch(root, start_s, *, limit):
        calls.append(start_s)
        return pages[len(calls) - 1]
    out = tb.read_rest_span("NQ", T, T + 300, fetch=fetch)
    assert out["status"] == "covered" and len(out["rows"]) == 3 and calls == [T, T + 2]


def test_truncated_false_short_of_the_end_is_pending():
    out = tb.read_rest_span("NQ", T, T + 300, fetch=lambda *a, **k: page([row(T + 1)], truncated=False))
    assert out["status"] == "pending"


# --- agreement ------------------------------------------------------------------------------------ #

def rest_rows(*rows):
    return tb.read_rest_span("NQ", T, T + 300, fetch=Rest([*rows, row(T + 300)]))["rows"]


def test_identical_prints_in_one_second_are_counted_on_both_sides():
    live = [live_print(T + 1), live_print(T + 1)]
    assert tb.compare(live, rest_rows(row(T + 1, us=1), row(T + 1, us=2)))["agree"] is True
    out = tb.compare(live, rest_rows(row(T + 1)))
    assert out["agree"] is False and out["first_differ_s"] == T + 1


@pytest.mark.parametrize("live, rest", [
    ([live_print(T + 1)], [row(T + 1, price="21000.5")]),                 # another price
    ([live_print(T + 1)], [row(T + 1, size=2)]),                         # another size
    ([live_print(T + 1)], [row(T + 1, side="sell")]),                    # another aggressor
    ([live_print(T + 1)], [row(T + 2)]),                                 # another second
    ([], [row(T + 1)]),                                                  # live missed a print
    ([live_print(T + 1)], []),                                           # REST missed a print
])
def test_any_difference_in_a_second_is_disagreement(live, rest):
    assert tb.compare(live, rest_rows(*rest))["agree"] is False


def test_differences_name_the_prints_each_side_lacks_per_second():
    """A disagreement keeps which prints differ, so the vendor can be shown them."""
    live = [live_print(T + 1), live_print(T + 3, "21000.5")]
    rest = rest_rows(row(T + 1, us=10), row(T + 1, us=10), row(T + 1, us=20), row(T + 2, size=2, us=7))
    out = tb.differences(live, rest)
    assert out == {"truncated": False, "entries": [
        {"second": T + 1, "only_in": "rest", "price": "21000.25", "size": "1", "side": "buy", "count": 2,
         "rest_ts_us": [(T + 1) * US + 10, (T + 1) * US + 10, (T + 1) * US + 20]},
        {"second": T + 2, "only_in": "rest", "price": "21000.25", "size": "2", "side": "buy", "count": 1,
         "rest_ts_us": [(T + 2) * US + 7]},
        {"second": T + 3, "only_in": "live", "price": "21000.5", "size": "1", "side": "buy", "count": 1,
         "rest_ts_us": []}]}
    assert tb.differences(live, rest_rows(row(T + 1), row(T + 3, "21000.5"))) == {"truncated": False, "entries": []}


def test_differences_are_bounded():
    rest = rest_rows(*[row(T + i) for i in range(1, 6)])
    out = tb.differences([], rest, limit=2)
    assert out["truncated"] is True and [e["second"] for e in out["entries"]] == [T + 1, T + 2]


def test_arrival_order_inside_the_span_does_not_matter():
    live = [live_print(T + 2, "2"), live_print(T + 1, "1")]
    assert tb.compare(live, rest_rows(row(T + 1, "1"), row(T + 2, "2")))["agree"] is True


# --- identity after the fact ---------------------------------------------------------------------- #

E = (("NQZ6", 1_000),)


def test_identity_needs_a_read_at_or_after_the_span_end():
    assert tb.identity_for_span({E[0]: T + 299}, {E[0]}, T, T + 300)[0] == "pending"
    assert tb.identity_for_span({E[0]: T + 300}, {E[0]}, T, T + 300) == ("ok", E[0])


def test_a_later_epoch_from_the_span_end_confirms_the_old_one():
    table = {E[0]: T + 100, ("NQH7", T + 300): T + 400}
    assert tb.identity_for_span(table, {E[0]}, T, T + 300) == ("ok", E[0])


def test_an_epoch_that_took_effect_inside_the_span_is_a_roll():
    table = {E[0]: T + 400, ("NQH7", T + 120): T + 400}
    verdict, reason = tb.identity_for_span(table, {E[0]}, T, T + 300)
    assert verdict == "failed" and "roll" in reason


@pytest.mark.parametrize("epochs, reason", [
    ({(None, None)}, "a live print has no declared contract"),
    ({("NQZ6", 1_000), ("NQH7", 2_000)}, "live prints of more than one contract epoch (a roll)"),
    ({("ESZ6", 1_000)}, "the prints' declaration is not in the /symbols history"),
])
def test_identity_failures_are_named(epochs, reason):
    assert tb.identity_for_span({E[0]: T + 400}, epochs, T, T + 300) == ("failed", reason)


def test_an_empty_span_takes_the_epoch_in_force_at_its_start():
    assert tb.identity_for_span({E[0]: T + 400}, set(), T, T + 300) == ("ok", E[0])
    assert tb.identity_for_span({("NQH7", T + 10): T + 400}, set(), T, T + 300)[0] == "failed"


# --- the two-read rule --------------------------------------- #

G = ("GCZ6", T - 60)                       # the first /symbols read that named GCZ6


def test_two_reads_that_bracket_the_span_confirm_a_first_observed_epoch():
    assert tb.identity_for_span({G: T + 300}, {G}, T, T + 300, frozenset({G})) == ("ok", G)
    assert tb.identity_for_span({G: T + 299}, {G}, T, T + 300, frozenset({G}))[0] == "pending"


def test_a_first_observed_epoch_needs_a_read_at_or_before_the_span_start():
    late = ("GCZ6", T + 30)
    assert tb.identity_for_span({late: T + 400}, {late}, T, T + 300, frozenset({late})) == (
        "failed", "no /symbols read at or before the span start names the contract")
    # A vendor `contractSince` inside the span keeps its old rule (NQ, ES, YM are unchanged).
    assert tb.identity_for_span({late: T + 400}, {late}, T, T + 300) == ("ok", late)


def test_a_later_first_observed_epoch_never_confirms_the_old_one():
    """The roll took place at an unknown second between the last GCZ6 read and the first GCH7 read."""
    new = ("GCH7", T + 300)
    table = {G: T + 100, new: T + 400}
    assert tb.identity_for_span(table, {G}, T, T + 300, frozenset({G, new}))[0] == "pending"
    # With a vendor date for the new contract, the old rule confirms the old epoch.
    assert tb.identity_for_span(table, {G}, T, T + 300, frozenset({G})) == ("ok", G)


def test_the_verifier_passes_the_first_observed_keys(store):
    live = Live([live_print(T + 5, contract="GCZ6", since=T - 60)], table={G: T + 10_000}, observed={G})
    out = tb.Verifier(["GC"], store, fetch=Rest([row(T + 5), row(T + 300)])).decide("GC", T, T + 300, live,
                                                                                    now_s=T + 400)
    assert (out["status"], out["contract"], out["contract_since_s"]) == ("verified", "GCZ6", T - 60)
    late = ("GCZ6", T + 1)
    live = Live([live_print(T + 5, contract="GCZ6", since=T + 1)], table={late: T + 10_000}, observed={late})
    out = tb.Verifier(["GC"], store, fetch=Rest([row(T + 5), row(T + 300)])).decide("GC", T, T + 300, live,
                                                                                    now_s=T + 400)
    assert out["status"] == "failed" and "at or before the span start" in out["reason"]


def test_the_store_names_its_newest_identity(store):
    assert store.newest_identity("GC") is None
    store.record("GC", {"start_s": T, "end_s": T + 300, "status": "verified", "reason": "x", "contract": "GCZ6",
                        "contract_since_s": T - 60, "live_prints": 1, "rest_prints": 1, "decided_at_s": T + 400},
                 [])
    assert store.newest_identity("GC") == ("GCZ6", T - 60)
    store.record("GC", {"start_s": T + 300, "end_s": T + 600, "status": "failed", "reason": "x", "contract": "GCG7",
                        "contract_since_s": T + 200, "live_prints": 1, "rest_prints": 1, "decided_at_s": T + 700},
                 [])
    assert store.newest_identity("GC") == ("GCZ6", T - 60)          # a failed span is never a seed


# --- the verifier --------------------------------------------------------------------------------- #

@pytest.fixture
def store(tmp_path):
    return tb.BarStore(tmp_path / "bars.sqlite")


def verify(store, live, rest, now_s, roots=("NQ",)):
    v = tb.Verifier(list(roots), store, fetch=rest)
    v.step(live, now_s)
    return v


def test_a_span_where_live_and_rest_agree_is_verified_and_stored(store):
    prints = [live_print(T + 10, "21000.25"), live_print(T + 70, "21001.5", side="sell")]
    rest = Rest([row(T + 10, "21000.25"), row(T + 70, "21001.5", side="sell"), row(T + 300)])
    v = verify(store, Live(prints), rest, T + 306)
    assert store.counts("NQ") == {"verified": 1}
    bars = store.bars("NQ", T, T + 300)
    assert [(b["start_s"], b["open"], b["close"], b["volume"], b["buy_volume"], b["sell_volume"])
            for b in bars] == [(T, D("21000.25"), D("21000.25"), D(1), D(1), D(0)),
                               (T + 60, D("21001.5"), D("21001.5"), D(1), D(0), D(1))]
    assert v.next_s["NQ"] == T + 300 and v.rest_reads == 1


def test_a_rest_swap_inside_one_second_still_verifies_and_is_named(store):
    """Box 2026-10-30: 2 spans failed only on this swap; about 19 such swaps a day made most 4h windows lossy."""
    prints = [live_print(T + 10, "21000.5"), live_print(T + 10, "21000.25")]
    rest = lambda *a, **k: page([row(T + 10, "21000.5", us=900), row(T + 10, "21000.25", us=200), row(T + 300)])  # noqa: E731 — unsorted on purpose
    verify(store, Live(prints), rest, T + 306)
    [span] = store.spans("NQ", T, T + 300)
    assert span["status"] == "verified" and span["reason"].endswith("; 1 REST print is out of order in one second")
    [bar] = store.bars("NQ", T, T + 300)
    assert (bar["open"], bar["close"]) == (D("21000.25"), D("21000.5"))   # REST microsecond order


def test_a_rest_swap_across_seconds_still_fails_the_span(store):
    rest = lambda *a, **k: page([row(T + 11), row(T + 10), row(T + 300)])  # noqa: E731 — unsorted on purpose
    verify(store, Live([live_print(T + 10), live_print(T + 11)]), rest, T + 306)
    [span] = store.spans("NQ", T, T + 300)
    assert (span["status"], span["reason"]) == ("failed", "rest: a /ticks page went back across a second")


def test_disagreement_fails_the_span_and_stores_no_bar(store):
    rest = Rest([row(T + 10), row(T + 11), row(T + 300)])
    verify(store, Live([live_print(T + 10)]), rest, T + 306)
    assert store.counts("NQ") == {"failed": 1} and store.bars("NQ", T, T + 300) == []
    [span] = store.spans("NQ", T, T + 300)
    assert span["reason"].startswith("live and REST disagree in 1 second(s), first at")


def test_disagreement_stores_its_evidence_with_the_connection(store):
    """The differing prints and the covering connection outlive the in-memory tape."""
    conn = {"generation": 3, "connecting_at_ns": (T - 70) * 1_000_000_000, "first_vendor_ts_s": T - 69,
            "realtime_since_ns": (T - 65) * 1_000_000_000}
    rest = Rest([row(T + 10), row(T + 11, us=42), row(T + 300)])
    verify(store, Live([live_print(T + 10)], connection=conn), rest, T + 306)
    assert store.evidence("NQ", T) == {"connection": conn, "truncated": False, "entries": [
        {"second": T + 11, "only_in": "rest", "price": "21000.25", "size": "1", "side": "buy", "count": 1,
         "rest_ts_us": [(T + 11) * US + 42]}]}


def test_an_agreeing_span_stores_no_evidence_and_prune_drops_it_with_its_span(store):
    verify(store, Live([live_print(T + 10)]), Rest([row(T + 10), row(T + 300)]), T + 306)
    assert store.evidence("NQ", T) is None
    verify(store, Live([live_print(T + 310)], start=T + 250), Rest([row(T + 311), row(T + 600)]), T + 606)
    assert store.evidence("NQ", T + 300) is not None
    store.prune(T + 600)
    assert store.evidence("NQ", T + 300) is None


def test_a_span_does_not_start_before_the_feeds_first_full_span(store):
    v = verify(store, Live(start=T + 10), Rest([row(T + 400)]), T + 306)
    assert v.next_s["NQ"] == T + 300 and store.counts("NQ") == {}


def test_a_span_waits_for_its_end_plus_the_settle_time_without_reading_rest(store):
    rest = Rest([row(T + 300)])
    v = verify(store, Live(), rest, T + 300 + tb.LIVE_SETTLE_S - 1)
    assert rest.calls == [] and v.attempts["NQ"] == 0 and store.counts("NQ") == {}


def test_live_coverage_failures_are_stored_as_failed_spans(store):
    verify(store, Live(coverage="the connection ended before the span was fully received (disconnect)"),
           Rest([row(T + 300)]), T + 306)
    assert store.spans("NQ", T, T + 300)[0]["reason"].endswith("(disconnect)")


def test_a_pending_span_is_retried_with_spacing_and_holds_the_next_one(store):
    rest = Rest([row(T + 10)])                                   # no print past the end yet
    v = verify(store, Live([live_print(T + 10)]), rest, T + 306)
    assert v.pending["NQ"]["status"] == "pending" and v.retry_at_s["NQ"] == T + 306 + tb.RETRY_BASE_S
    v.step(Live([live_print(T + 10)]), T + 310)                  # before the retry time: no read
    assert len(rest.calls) == 1
    rest.rows.append(row(T + 300))
    v.step(Live([live_print(T + 10)]), T + 306 + tb.RETRY_BASE_S)
    assert store.counts("NQ") == {"verified": 1}


def test_a_transient_rest_failure_keeps_the_span_pending_then_verifies(store):
    """Review B3: one 429/5xx/timeout must not fail a span forever."""
    rest = Rest([row(T + 10), row(T + 300)], fail=TransportError("ticks read refused (HTTP 429)"))
    v = verify(store, Live([live_print(T + 10)]), rest, T + 306)
    assert v.pending["NQ"]["status"] == "pending" and store.counts("NQ") == {}
    rest.fail = None
    v.step(Live([live_print(T + 10)]), T + 306 + tb.RETRY_BASE_S)
    assert store.counts("NQ") == {"verified": 1}


class _BrokenStore:
    def __init__(self, inner, *, fail_read=False):
        self.inner, self.fail_read = inner, fail_read

    def last_span_end(self, root):
        if self.fail_read:
            raise OSError("database is locked")
        return self.inner.last_span_end(root)

    def record(self, *a, **k):
        raise OSError("disk full")

    def prune(self, before_s):
        raise OSError("disk full")

    def counts(self, root):
        return self.inner.counts(root)


def test_a_store_write_failure_backs_off_and_never_rereads_rest_at_once(store):
    """Review B2: a store exception must not turn the 0.25 s loop into a REST hammer."""
    rest = Rest([row(T + 10), row(T + 300)])
    v = tb.Verifier(["NQ"], _BrokenStore(store), fetch=rest)
    for k in range(10):
        v.step(Live([live_print(T + 10)]), T + 306 + k)
    assert len(rest.calls) == 1 and v.store_failures >= 1 and v.retry_at_s["NQ"] >= T + 306 + tb.RETRY_BASE_S
    assert v.next_s["NQ"] == T                                   # the span is retried, not skipped


def test_a_store_read_failure_backs_off_without_a_rest_read(store):
    rest = Rest([row(T + 300)])
    v = tb.Verifier(["NQ"], _BrokenStore(store, fail_read=True), fetch=rest)
    v.step(Live(), T + 306)
    assert rest.calls == [] and v.next_s["NQ"] is None and v.retry_at_s["NQ"] > T + 306


def test_old_spans_and_bars_are_pruned_and_new_ones_kept(store):
    """Review B1: storage is bounded to KEEP_DAYS."""
    old = T - (tb.KEEP_DAYS + 1) * 86_400
    stored_span(store, old, "verified")
    stored_span(store, T, "verified")
    v = tb.Verifier(["NQ"], store, fetch=Rest([]))
    v.next_s["NQ"] = T + 10 * 86_400                             # nothing to decide; only the prune runs
    v.step(Live(), T + 400)
    assert store.spans("NQ", old, old + 300) == [] and store.bars("NQ", old, old + 300) == []
    assert store.counts("NQ") == {"verified": 1} and store.bars("NQ", T, T + 300)
    v.step(Live(), T + 401)                                      # at most once per PRUNE_EVERY_S
    assert v.pruned_at_s == T + 400


def test_a_span_pending_too_long_fails_exhausted(store):
    v = tb.Verifier(["NQ"], store, fetch=Rest([row(T + 10)]))
    v.step(Live([live_print(T + 10)]), T + 306)
    v.retry_at_s["NQ"] = 0
    v.step(Live([live_print(T + 10)]), T + 300 + tb.PENDING_MAX_S + 1)
    assert store.spans("NQ", T, T + 300)[0]["reason"].startswith("pending_exhausted")


def test_a_span_outside_every_trading_day_holds_no_bar_and_breaks_nothing(store):
    halt = T + 3600                       # 16:00 CT: the daily halt starts
    v = tb.Verifier(["NQ"], store, fetch=Rest([]))
    v.next_s["NQ"] = halt
    v.step(Live(), halt + 306)
    assert store.counts("NQ") == {"outside_session": 1}


def test_a_decided_span_is_never_rewritten(store):
    span = {"start_s": T, "end_s": T + 300, "status": "verified", "decided_at_s": T + 400}
    store.record("NQ", span, [{"start_s": T, "contract": "NQZ6", "open": D(1), "high": D(1), "low": D(1),
                              "close": D(1), "volume": D(1), "trades": 1, "buy_volume": D(1),
                              "sell_volume": D(0)}])
    store.record("NQ", {**span, "status": "failed", "reason": "x"}, [])
    assert store.counts("NQ") == {"verified": 1}
    with pytest.raises(ValueError):
        store.record("NQ", {**span, "status": "pending"}, [])


# --- reading bars --------------------------------------------------------------------------------- #

def stored_span(store, s, status, *, price="21000.25", reason=None):
    bars = [] if status != "verified" else tb.minute_bars(
        rest_rows_at(s, price), "NQZ6")
    store.record("NQ", {"start_s": s, "end_s": s + 300, "status": status, "reason": reason,
                        "decided_at_s": s + 400}, bars)


def rest_rows_at(s, price):
    return tb.read_rest_span("NQ", s, s + 300, fetch=Rest([row(s + 30, price), row(s + 300)]))["rows"]


def test_a_window_of_verified_spans_is_closed_and_usable(store):
    for i in range(12):
        stored_span(store, T + i * 300, "verified")
    [bar] = tb.read_bars(store, "NQ", "1h", T, T + 3600, now_s=T + 4000)
    assert bar["status"] == "closed" and bar["usable"] and bar["trades"] == 12
    assert bar["source"] == "tickstream-verified"


def test_one_failed_span_makes_the_window_lossy(store):
    for i in range(12):
        stored_span(store, T + i * 300, "failed" if i == 5 else "verified", reason="live and REST disagree")
    [bar] = tb.read_bars(store, "NQ", "1h", T, T + 3600, now_s=T + 4000)
    assert bar["status"] == "lossy" and not bar["usable"] and "live and REST disagree" in bar["reason"]


def test_an_undecided_span_leaves_the_window_unproven(store):
    for i in range(11):
        stored_span(store, T + i * 300, "verified")
    [bar] = tb.read_bars(store, "NQ", "1h", T, T + 3600, now_s=T + 4000)
    assert bar["status"] == "ended_unproven" and not bar["usable"]


def test_a_window_still_open_is_forming(store):
    stored_span(store, T, "verified")
    [bar] = tb.read_bars(store, "NQ", "1h", T, T + 3600, now_s=T + 600)
    assert bar["status"] == "forming"


def test_a_failed_or_undecided_window_with_no_bar_is_listed_not_omitted(store):
    """Review B4: absent is not quiet — a 5m window whose span failed, or was never decided, is a row."""
    stored_span(store, T, "failed", reason="live and REST disagree in 1 second(s)")
    rows = tb.read_bars(store, "NQ", "5m", T, T + 600, now_s=T + 4000)
    assert [(r["start_s"], r["status"], r["open"], r["usable"]) for r in rows] == [
        (T, "lossy", None, False), (T + 300, "ended_unproven", None, False)]


def test_a_window_with_no_print_has_no_bar(store):
    for i in range(12):
        store.record("NQ", {"start_s": T + i * 300, "end_s": T + i * 300 + 300, "status": "verified",
                            "decided_at_s": T}, [])
    assert tb.read_bars(store, "NQ", "1h", T, T + 3600, now_s=T + 4000) == []


def test_the_daily_bar_is_the_cme_trading_day_and_the_halt_is_not_needed(store):
    """Day D = 17:00 CT the evening before → 16:00 CT on D: 276 in-session spans. The halt
    spans (16:00–17:00 CT) are outside every trading day and are never required."""
    day_start, day_end = tb.contract.cme_day_window(tb.contract.cme_trading_day(T))
    for s in range(day_start, day_end, 300):
        stored_span(store, s, "verified")
    [bar] = tb.read_bars(store, "NQ", "1d", day_start, day_end, now_s=day_end + 10)
    assert (bar["start_s"], bar["end_s"]) == (day_start, day_end)
    assert bar["status"] == "closed" and bar["trades"] == (day_end - day_start) // 300


def test_two_contracts_in_one_window_is_roll_partial(store):
    stored_span(store, T, "verified")
    store.record("NQ", {"start_s": T + 300, "end_s": T + 600, "status": "verified", "decided_at_s": T},
                 tb.minute_bars(rest_rows_at(T + 300, "21000.25"), "NQH7"))
    for i in range(2, 12):
        stored_span(store, T + i * 300, "verified")
    [bar] = tb.read_bars(store, "NQ", "1h", T, T + 3600, now_s=T + 4000)
    assert bar["status"] == "roll_partial" and bar["contract"] is None


def test_an_unknown_interval_is_refused(store):
    with pytest.raises(ValueError):
        tb.read_bars(store, "NQ", "2h", T, T + 3600, now_s=T)


def test_the_prune_keeps_rest_only_spans_and_their_bars_whatever_their_age(store):
    """A `rest_only` span is the archive import's history, read by the daily series. The live
    verifier's prune drops only its own spans and bars."""
    old = T - (tb.KEEP_DAYS + 1) * 86_400
    stored_span(store, old, "verified")
    store.record("NQ", {"start_s": old + 300, "end_s": old + 600, "status": "rest_only", "reason": "archive",
                        "decided_at_s": old + 600}, tb.minute_bars(rest_rows_at(old + 300, "21000.25"), "NQZ6"))
    stored_span(store, T, "verified")
    store.record("ES", {"start_s": old, "end_s": old + 300, "status": "verified", "reason": None,
                        "decided_at_s": old + 400}, tb.minute_bars(rest_rows_at(old, "6000"), "ESZ6"))
    store.prune(T - tb.KEEP_DAYS * 86_400)
    assert store.spans("NQ", old, old + 300) == [] and store.bars("NQ", old, old + 300) == []
    assert store.bars("ES", old, old + 600) == []                 # another root's rest_only span keeps nothing here
    assert [sp["status"] for sp in store.spans("NQ", old + 300, old + 600)] == ["rest_only"]
    assert store.bars("NQ", old + 300, old + 600) and store.bars("NQ", T, T + 300)
    assert store.counts("NQ") == {"verified": 1, "rest_only": 1}


# --- the repaired status ----------------------------------------------------------------- #

def _span(start_s, status, reason="x", **kw):
    return {"start_s": start_s, "end_s": start_s + 300, "status": status, "reason": reason, "contract": "NQZ6",
            "contract_since_s": None, "live_prints": None, "rest_prints": None, "decided_at_s": start_s + 400, **kw}


def _bar(start_s, price="100.5"):
    p = D(price)
    return {"start_s": start_s, "contract": "NQZ6", "open": p, "high": p, "low": p, "close": p, "volume": D(2),
            "trades": 2, "buy_volume": D(1), "sell_volume": D(1)}


def _repaired(start_s, old_status, old_reason, *bars):
    reason = f"databento-trades; repaired a {old_status} span: {old_reason or ''}"
    return _span(start_s, "repaired", reason), list(bars)


def test_repair_batch_replaces_a_failed_span_and_writes_its_bars(store):
    store.record("NQ", _span(T, "failed", "live and REST disagree"), [])
    out = store.repair_batch("NQ", [_repaired(T, "failed", "live and REST disagree", _bar(T))],
                             expected={T: "failed"})
    assert out == {"written": [T], "changed": []}
    [span] = store.spans("NQ", T, T + 300)
    assert span["status"] == "repaired"
    assert span["reason"].startswith("databento-trades; repaired a failed span: live and REST disagree")
    assert [b["start_s"] for b in store.bars("NQ", T, T + 300)] == [T]
    assert store.counts("NQ") == {"repaired": 1}


def test_repair_batch_inserts_a_missing_span(store):
    out = store.repair_batch("NQ", [_repaired(T, "missing", None, _bar(T))], expected={T: None})
    assert out == {"written": [T], "changed": []}
    assert store.counts("NQ") == {"repaired": 1} and len(store.bars("NQ", T, T + 300)) == 1


def test_repair_batch_replaces_the_bars_of_a_rest_only_span(store):
    store.record("NQ", _span(T, "rest_only"), [_bar(T, "1"), _bar(T + 60, "2")])
    new = [_bar(T + 120, "3")]
    out = store.repair_batch("NQ", [_repaired(T, "rest_only", "x", *new)], expected={T: "rest_only"})
    assert out["written"] == [T]
    assert store.bars("NQ", T, T + 300) == new


def test_repair_batch_leaves_a_row_that_changed_since_the_plan(store):
    store.record("NQ", _span(T, "verified"), [_bar(T, "1")])
    out = store.repair_batch("NQ", [_repaired(T, "missing", None, _bar(T, "9"))], expected={T: None})
    assert out == {"written": [], "changed": [T]}
    assert store.counts("NQ") == {"verified": 1} and store.bars("NQ", T, T + 300)[0]["open"] == D(1)


def test_repair_batch_never_writes_over_verified_or_outside_session(store):
    for i, status in enumerate(("verified", "outside_session", "repaired")):
        s = T + i * 300
        store.record("NQ", _span(s, status), [_bar(s, "1")] if status != "outside_session" else [])
        out = store.repair_batch("NQ", [_repaired(s, status, "x", _bar(s, "9"))], expected={s: status})
        assert out == {"written": [], "changed": [s]}
    assert store.counts("NQ") == {"verified": 1, "outside_session": 1, "repaired": 1}
    assert [b["open"] for b in store.bars("NQ", T, T + 900)] == [D(1), D(1)]


def test_repair_batch_rolls_back_the_whole_request_on_an_error(store):
    store.record("NQ", _span(T, "failed", "a"), [])
    store.record("NQ", _span(T + 300, "failed", "b"), [])
    broken = {k: v for k, v in _bar(T + 300).items() if k != "close"}
    with pytest.raises(KeyError):
        store.repair_batch("NQ", [_repaired(T, "failed", "a", _bar(T)),
                                  _repaired(T + 300, "failed", "b", broken)],
                           expected={T: "failed", T + 300: "failed"})
    assert store.counts("NQ") == {"failed": 2} and store.bars("NQ", T, T + 600) == []


def test_repair_batch_refuses_a_status_that_is_not_repaired(store):
    with pytest.raises(ValueError):
        store.repair_batch("NQ", [(_span(T, "rest_only"), [])], expected={T: None})
    assert store.counts("NQ") == {}


def test_last_live_span_end_ignores_repaired_spans(store):
    store.record("NQ", _span(T, "verified"), [])
    store.repair_batch("NQ", [_repaired(T + 300, "missing", None)], expected={T + 300: None})
    assert store.last_span_end("NQ") == T + 600
    assert store.last_live_span_end("NQ") == T + 300


def test_prune_keeps_repaired_spans_and_their_bars(store):
    old = T - 40 * 86_400
    store.record("NQ", _span(old, "failed"), [])
    store.repair_batch("NQ", [_repaired(old, "failed", "x", _bar(old))], expected={old: "failed"})
    store.record("NQ", _span(old + 300, "verified"), [_bar(old + 300)])
    store.prune(T - 86_400)
    assert [sp["status"] for sp in store.spans("NQ", old, old + 600)] == ["repaired"]
    assert len(store.bars("NQ", old, old + 600)) == 1


def test_repair_batch_repairs_a_pending_span(store):
    store.record_batch("NQ", [(_span(T, "failed"), [])])
    store.repair_batch("NQ", [_repaired(T, "failed", "x")], expected={T: "failed"})   # baseline
    with store._connect() as c:
        c.execute("UPDATE spans SET status='pending' WHERE start_s=?", (T,))
    out = store.repair_batch("NQ", [_repaired(T, "pending", "x", _bar(T))], expected={T: "pending"})
    assert out == {"written": [T], "changed": []} and store.counts("NQ") == {"repaired": 1}


def test_repair_batch_leaves_a_row_whose_status_differs_from_expected(store):
    store.record("NQ", _span(T, "rest_only"), [_bar(T, "1")])
    out = store.repair_batch("NQ", [_repaired(T, "failed", "x", _bar(T, "9"))], expected={T: "failed"})
    assert out == {"written": [], "changed": [T]}
    assert store.counts("NQ") == {"rest_only": 1} and store.bars("NQ", T, T + 300)[0]["open"] == D(1)


def test_repair_batch_mixed_batch_writes_one_and_leaves_one(store):
    store.record("NQ", _span(T, "failed"), [])
    store.record("NQ", _span(T + 300, "verified"), [_bar(T + 300, "1")])
    out = store.repair_batch("NQ", [_repaired(T, "failed", "x", _bar(T)),
                                    _repaired(T + 300, "failed", "x", _bar(T + 300, "9"))],
                             expected={T: "failed", T + 300: "failed"})
    assert out == {"written": [T], "changed": [T + 300]}
    assert store.counts("NQ") == {"repaired": 1, "verified": 1}


def test_repair_batch_keeps_the_evidence_of_the_replaced_span(store):
    store.record("NQ", {**_span(T, "failed", "live and REST disagree"), "evidence": {"live": 1}}, [])
    assert store.evidence("NQ", T) == {"live": 1}
    store.repair_batch("NQ", [_repaired(T, "failed", "x", _bar(T))], expected={T: "failed"})
    assert store.evidence("NQ", T) == {"live": 1}


@pytest.mark.parametrize("span, bars", [
    (_span(T + 60, "repaired"), []),                                         # not aligned
    ({**_span(T, "repaired"), "end_s": T + 600}, []),                        # wrong length
    (_span(T, "repaired"), [_bar(T + 300)]),                                 # bar in the next span
    (_span(T, "repaired"), [_bar(T), _bar(T - 60)]),                         # bar before the span
])
def test_repair_batch_refuses_a_misplaced_span_or_bar(store, span, bars):
    store.record("NQ", _span(T + 300, "verified"), [_bar(T + 300, "1")])
    with pytest.raises(ValueError):
        store.repair_batch("NQ", [(span, bars)], expected={span["start_s"]: None})
    assert store.counts("NQ") == {"verified": 1} and len(store.bars("NQ", T - 300, T + 900)) == 1


def test_repair_batch_needs_an_expected_status_for_each_span(store):
    with pytest.raises(ValueError):
        store.repair_batch("NQ", [_repaired(T, "missing", None, _bar(T))], expected={})
    assert store.counts("NQ") == {}


def test_repair_batch_holds_the_write_lock_from_its_first_read(store):
    import sqlite3
    store.record("NQ", _span(T, "failed"), [])
    seen = []

    class Spy(sqlite3.Connection):
        def execute(self, sql, *args):
            if sql.startswith("SELECT status") and not seen:        # between the check and the write
                other = sqlite3.connect(store.path, timeout=0)      # a second process stands in here
                try:
                    other.execute("INSERT INTO spans VALUES ('NQ', ?, ?, 'verified', 'x', NULL, NULL, NULL, NULL, 1)",
                                  (T + 300, T + 600))
                    seen.append("slipped in")
                except sqlite3.OperationalError as e:
                    seen.append(str(e))
                finally:
                    other.close()
            return super().execute(sql, *args)

    store._connect = lambda: sqlite3.connect(store.path, timeout=10, factory=Spy)
    store.repair_batch("NQ", [_repaired(T, "failed", "x", _bar(T))], expected={T: "failed"})
    assert seen and "locked" in seen[0]
    assert store.counts("NQ") == {"repaired": 1}


# --- windows that hold repaired spans ---------------------------------------------------- #

def _hour_with_repaired(store, status):
    """Twelve spans: eleven stored as `status`, the span at T repaired from Databento trades."""
    for i in range(1, 12):
        stored_span(store, T + i * 300, status)
    store.repair_batch("NQ", [_repaired(T, "missing", None, _bar(T))], expected={T: None})
    return tb.read_bars(store, "NQ", "1h", T, T + 3600, now_s=T + 4000)


def test_a_window_of_verified_and_repaired_spans_is_closed_and_names_databento(store):
    [bar] = _hour_with_repaired(store, "verified")
    assert bar["status"] == "closed" and bar["usable"] is True
    assert bar["reason"] == "every in-session span is verified or repaired from Databento trades"
    assert bar["repaired_s"] == 300 and bar["source"] == "tickstream-verified"
    assert bar["sources"] == ["tickstream-verified", "databento-trades"]


def test_a_window_with_rest_only_and_repaired_spans_stays_closed_rest_only(store):
    [bar] = _hour_with_repaired(store, "rest_only")
    assert bar["status"] == "closed_rest_only" and bar["usable"] is False
    assert bar["repaired_s"] == 300 and bar["source"] == "tickstream-rest-only"
    assert bar["sources"] == ["tickstream-rest-only", "databento-trades"]


def test_a_window_with_an_unrepaired_failed_span_stays_lossy(store):
    for i in range(2, 12):
        stored_span(store, T + i * 300, "verified")
    stored_span(store, T + 300, "failed", reason="live and REST disagree")
    store.repair_batch("NQ", [_repaired(T, "missing", None, _bar(T))], expected={T: None})
    [bar] = tb.read_bars(store, "NQ", "1h", T, T + 3600, now_s=T + 4000)
    assert bar["status"] == "lossy" and bar["usable"] is False
    assert bar["repaired_s"] == 300 and bar["failed_s"] == 300
    assert bar["sources"] == ["tickstream-verified", "databento-trades"]


def test_a_window_of_verified_spans_only_has_repaired_s_zero(store):
    for i in range(12):
        stored_span(store, T + i * 300, "verified")
    [bar] = tb.read_bars(store, "NQ", "1h", T, T + 3600, now_s=T + 4000)
    assert bar["repaired_s"] == 0 and bar["sources"] == ["tickstream-verified"]


def test_a_null_row_of_a_lossy_window_has_repaired_s_and_sources(store):
    stored_span(store, T, "failed", reason="live and REST disagree")
    [row] = tb.read_bars(store, "NQ", "5m", T, T + 300, now_s=T + 4000)
    assert row["open"] is None and row["status"] == "lossy"
    assert row["repaired_s"] == 0 and row["sources"] == ["tickstream-verified"]


def test_a_window_of_repaired_spans_only_names_databento_as_its_source(store):
    store.repair_batch("NQ", [_repaired(T + i * 300, "missing", None, _bar(T + i * 300)) for i in range(12)],
                       expected={T + i * 300: None for i in range(12)})
    [bar] = tb.read_bars(store, "NQ", "1h", T, T + 3600, now_s=T + 4000)
    assert bar["status"] == "closed" and bar["repaired_s"] == 3600
    assert bar["source"] == tb.SOURCE_REPAIRED == "databento-trades"
    assert bar["sources"] == ["tickstream-verified", "databento-trades"]


# --- the no_trades status ----------------------------------------------------------------- #

def _no_trades(start_s):
    return _span(start_s, "no_trades", tb.NO_TRADES_REASON), []


def _three_spans(store, last="no_trades"):
    """Three in-session spans from T: two verified, then the given status (no_trades has no bar)."""
    stored_span(store, T, "verified")
    stored_span(store, T + 300, "verified")
    store.record("NQ", _span(T + 600, last, tb.NO_TRADES_REASON), [])
    return T, T + 900


def test_span_tally_counts_no_trades_as_decided(store):
    ws, we = _three_spans(store)
    assert tb.span_tally(store.spans("NQ", ws, we), ws, we) == ([], 0)


def test_window_status_closed_with_no_trades(store):
    ws, we = _three_spans(store)
    status, reason = tb.window_status(store.spans("NQ", ws, we), ws, we, now_s=we + 1)
    assert status == "closed" and "1 no_trades" in reason


def test_repair_batch_writes_no_trades_on_missing_and_pending(store):
    store.record("NQ", _span(T + 300, "failed", "wait"), [])
    with store._connect() as c:
        c.execute("UPDATE spans SET status='pending' WHERE start_s=?", (T + 300,))
    out = store.repair_batch("NQ", [_no_trades(T), _no_trades(T + 300)], expected={T: None, T + 300: "pending"})
    assert out == {"written": [T, T + 300], "changed": []}
    assert [sp["status"] for sp in store.spans("NQ", T, T + 600)] == ["no_trades", "no_trades"]
    assert store.bars("NQ", T, T + 600) == []


def test_repair_batch_keeps_failed_with_prints_and_rest_only_for_no_trades(store):
    store.record("NQ", _span(T, "failed", "live and REST disagree", live_prints=4), [])
    store.record("NQ", _span(T + 300, "rest_only", "archive"), [_bar(T + 300)])
    out = store.repair_batch("NQ", [_no_trades(T), _no_trades(T + 300)],
                             expected={T: "failed", T + 300: "rest_only"})
    assert out == {"written": [], "changed": [T, T + 300]}
    assert [sp["status"] for sp in store.spans("NQ", T, T + 600)] == ["failed", "rest_only"]
    assert len(store.bars("NQ", T + 300, T + 600)) == 1


def test_repair_batch_writes_no_trades_over_an_empty_failed_span(store):
    store.record("NQ", _span(T, "failed", "a loss event during the span (upstream_feed_changed)"), [])
    out = store.repair_batch("NQ", [_no_trades(T)], expected={T: "failed"})
    assert out == {"written": [T], "changed": []}
    assert [sp["status"] for sp in store.spans("NQ", T, T + 300)] == ["no_trades"]
    assert store.bars("NQ", T, T + 300) == []


def test_repair_batch_writes_no_trades_over_a_failed_span_with_zero_prints(store):
    store.record("NQ", _span(T, "failed", "x", live_prints=0, rest_prints=0), [])
    out = store.repair_batch("NQ", [_no_trades(T)], expected={T: "failed"})
    assert out == {"written": [T], "changed": []}
    assert [sp["status"] for sp in store.spans("NQ", T, T + 300)] == ["no_trades"]


def test_repair_batch_keeps_a_failed_span_with_an_identity_reason_for_no_trades(store):
    store.record("NQ", _span(T, "failed", tb.ID_NO_CONTRACT), [])
    out = store.repair_batch("NQ", [_no_trades(T)], expected={T: "failed"})
    assert out == {"written": [], "changed": [T]}
    assert [sp["status"] for sp in store.spans("NQ", T, T + 300)] == ["failed"]


def test_empty_failed_means_no_live_and_no_rest_prints():
    assert tb.empty_failed(None, None) and tb.empty_failed(0, 0) and tb.empty_failed(None, 0)
    assert not tb.empty_failed(3, None) and not tb.empty_failed(None, 2)


@pytest.mark.parametrize("prints", [{"live_prints": 3}, {"rest_prints": 2}])
def test_repair_batch_keeps_a_failed_span_with_prints_for_no_trades(store, prints):
    store.record("NQ", _span(T, "failed", "x", **prints), [])
    out = store.repair_batch("NQ", [_no_trades(T)], expected={T: "failed"})
    assert out == {"written": [], "changed": [T]}
    assert [sp["status"] for sp in store.spans("NQ", T, T + 300)] == ["failed"]


def test_repair_batch_keeps_a_failed_span_with_a_stored_bar_for_no_trades(store):
    store.record("NQ", _span(T, "failed", "x"), [])
    with store._connect() as c:
        c.execute("INSERT INTO bars_1m VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                  ("NQ", T, "NQZ6", "100.5", "100.5", "100.5", "100.5", "2", 2, "1", "1"))
    out = store.repair_batch("NQ", [_no_trades(T)], expected={T: "failed"})
    assert out == {"written": [], "changed": [T]}
    assert [sp["status"] for sp in store.spans("NQ", T, T + 300)] == ["failed"]


def test_repair_batch_no_trades_mixed_failed_batch(store):
    store.record("NQ", _span(T, "failed", "x"), [])
    store.record("NQ", _span(T + 300, "failed", "x", live_prints=5), [])
    out = store.repair_batch("NQ", [_no_trades(T), _no_trades(T + 300)],
                             expected={T: "failed", T + 300: "failed"})
    assert out == {"written": [T], "changed": [T + 300]}


def test_repair_batch_no_trades_changed_since_plan(store):
    stored_span(store, T, "verified")
    out = store.repair_batch("NQ", [_no_trades(T)], expected={T: None})
    assert out == {"written": [], "changed": [T]}
    assert [sp["status"] for sp in store.spans("NQ", T, T + 300)] == ["verified"]


def test_repair_batch_no_trades_with_bars_raises(store):
    with pytest.raises(ValueError):
        store.repair_batch("NQ", [(_span(T, "no_trades", tb.NO_TRADES_REASON), [_bar(T)])], expected={T: None})


def test_source_ignores_no_trades(store):
    store.record("NQ", _span(T, "repaired", "r"), [_bar(T)])
    store.record("NQ", _span(T + 300, "no_trades", tb.NO_TRADES_REASON), [])
    ws, we = T, T + 600
    spans = store.spans("NQ", ws, we)
    assert tb._source("closed", spans, ws, we) == tb.SOURCE_REPAIRED


def test_prune_keeps_no_trades_spans(store):
    old = T - 40 * 86_400
    store.repair_batch("NQ", [_no_trades(old)], expected={old: None})
    store.record("NQ", _span(old + 300, "verified"), [_bar(old + 300)])
    store.prune(T - 86_400)
    assert [sp["status"] for sp in store.spans("NQ", old, old + 600)] == ["no_trades"]


def test_last_live_span_end_ignores_no_trades_spans(store):
    store.record("NQ", _span(T, "verified"), [])
    store.repair_batch("NQ", [_no_trades(T + 300)], expected={T + 300: None})
    assert store.last_span_end("NQ") == T + 600
    assert store.last_live_span_end("NQ") == T + 300


# --- the roll-day head -------------------------------------------------------------------- #

def _head(**kw):
    return {"day": "2026-12-01", "contract": "NQZ6", "start_s": T, "end_s": T + 600, "trades": 4,
            "recorded_at_s": T + 900, **kw}


def test_record_roll_head_writes_row_and_bars_once(store):
    bars = [_bar(T), _bar(T + 60, "101")]
    assert store.record_roll_head("NQ", _head(), bars) is True
    assert store.record_roll_head("NQ", _head(trades=9), [_bar(T, "999")]) is False
    head = store.roll_head("NQ", "2026-12-01")
    assert head["contract"] == "NQZ6"
    assert (head["start_s"], head["end_s"], head["trades"]) == (T, T + 600, 4)
    assert store.roll_head("NQ", "2026-12-02") is None
    assert store.roll_head_bars("NQ", "NQZ6", T, T + 600) == bars
    assert store.roll_head_bars("NQ", "NQZ6", T + 60, T + 600) == bars[1:]
    assert store.roll_head_bars("NQ", "NQH7", T, T + 600) == []


@pytest.mark.parametrize("head, bars", [
    ({"trades": 0}, [_bar(T)]),
    ({}, []),
    ({}, [_bar(T - 60)]),
    ({}, [_bar(T + 600)]),
    ({}, [{**_bar(T), "contract": "NQH7"}]),
])
def test_record_roll_head_refuses_zero_trades_or_foreign_bar(store, head, bars):
    with pytest.raises(ValueError):
        store.record_roll_head("NQ", _head(**head), bars)
    assert store.roll_head("NQ", "2026-12-01") is None
    assert store.roll_head_bars("NQ", "NQZ6", 0, T * 2) == []


def test_roll_head_reads_none_and_empty_on_an_old_store(tmp_path):
    import sqlite3
    path = tmp_path / "old.sqlite"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE spans (root TEXT)")
    conn.commit()
    conn.close()
    with tb.read_snapshot(path) as snap:
        assert snap.roll_head("NQ", "2026-12-01") is None
        assert snap.roll_head_bars("NQ", "NQZ6", T, T + 600) == []


def test_record_roll_head_refuses_overlap_with_another_day(store):
    assert store.record_roll_head("NQ", _head(), [_bar(T)]) is True
    with pytest.raises(sqlite3.IntegrityError):
        store.record_roll_head("NQ", _head(day="2026-12-02"), [_bar(T + 60), _bar(T)])
    assert store.roll_head("NQ", "2026-12-02") is None
    assert [b["start_s"] for b in store.roll_head_bars("NQ", "NQZ6", T, T + 600)] == [T]
