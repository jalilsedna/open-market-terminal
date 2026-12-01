"""Network-free tests for the book engine, sequencer and their consumers.

Every fixture is SYNTHETIC and labelled. Expected values are written out by hand, or come from
`marketdata.synthetic.generate`'s own reference book (plain dicts, no code shared with
`marketdata.book`) — never from the engine under test.
"""
from __future__ import annotations

from decimal import Decimal as D

import pytest

from marketdata.book import (
    BookContext,
    BookIntegrityError,
    IdentityMismatch,
    PositionalBook,
    PriceLevelBook,
    RetiredBookError,
    classify,
)
from marketdata.events import BookEvent, Timestamps
from marketdata.features import top_of_book
from marketdata.health import HealthMetrics, nearest_rank
from marketdata.identity import ContinuousSeries, Instrument
from marketdata.registry import BookRegistry
from marketdata.sequencer import Delta, Outcome, Reset, Sequencer
from marketdata.states import BookState, DataState
from marketdata.synthetic import (
    SYNTHETIC_FUTURE,
    SyntheticRules,
    checksum_levels,
    generate,
    normalize,
)
from marketdata.throttle import Conflator

KEY = SYNTHETIC_FUTURE.key
TS = Timestamps(local_recv_ts_ns=1)


def ev(side, price, size, action="update", **kw):
    return BookEvent(instrument_key=kw.pop("key", KEY), schema="mbp-10", action=action, side=side,
                     data_state=DataState.SYNTHETIC, ts=TS,
                     price=None if price is None else D(price),
                     size=None if size is None else D(size), **kw)


def levels(book):
    return ([(str(p), str(s)) for p, s in book.bids()], [(str(p), str(s)) for p, s in book.asks()])


def full_text(book) -> str:
    """The generator's reference format, built from the engine's levels."""
    def f(d):
        return format(d.normalize(), "f")
    return "".join(f"b{f(p)}:{f(s)};" for p, s in book.bids()) + \
        "".join(f"a{f(p)}:{f(s)};" for p, s in book.asks())


def snap(seq, bids, asks):
    return {"type": "snapshot", "seq": seq, "ts": 5, "bids": bids, "asks": asks}


def delta(first, last, b=(), a=(), cs=None):
    m = {"type": "delta", "U": first, "u": last, "ts": 6, "b": [list(x) for x in b],
         "a": [list(x) for x in a]}
    if cs is not None:
        m["cs"] = cs
    return m


def fresh(**kw):
    book = PriceLevelBook(SYNTHETIC_FUTURE)
    return book, Sequencer(book, SyntheticRules(), **kw)


SNAP_100 = snap(100, [["99.75", "1"], ["99.5", "2"]], [["100.25", "3"], ["100.5", "4"]])


# --- price-level book ----------------------------------------------------------------------

def test_price_level_insert_update_delete_and_zero_size():
    b = PriceLevelBook(SYNTHETIC_FUTURE)
    b.apply(ev("bid", "99.75", "1", "insert"))
    b.apply(ev("bid", "99.5", "2", "insert"))
    b.apply(ev("ask", "100.25", "3", "insert"))
    b.apply(ev("bid", "99.75", "5"))                 # update
    b.apply(ev("ask", "100.5", "4"))
    b.apply(ev("ask", "100.25", "0"))                # zero size removes
    b.apply(ev("bid", "99.5", None, "delete"))
    b.apply(ev("bid", "98", None, "delete"))         # absent level: not an error at price level
    assert levels(b) == ([("99.75", "5")], [("100.5", "4")])
    b.apply(ev("none", None, None, "clear"))
    assert levels(b) == ([], [])


def test_book_refuses_another_instruments_event():
    b = PriceLevelBook(SYNTHETIC_FUTURE)
    with pytest.raises(IdentityMismatch):
        b.apply(ev("bid", "99.75", "1", key="synthetic:SYNTH:future:SYNH7:2027-03"))


def test_off_tick_price_is_an_integrity_error():
    with pytest.raises(BookIntegrityError, match="tick"):
        PriceLevelBook(SYNTHETIC_FUTURE).apply(ev("bid", "99.8", "1"))


def test_continuous_series_has_no_book():
    with pytest.raises(TypeError):
        PriceLevelBook(ContinuousSeries(venue="SYNTH", root="SYN", roll_rule="calendar"))


# --- positional book (IBKR row semantics) ----------------------------------------------------

def test_positional_rows_shift_on_insert_and_delete_and_cap():
    b = PositionalBook(SYNTHETIC_FUTURE, rows=3)
    for pos, price in ((0, "99"), (1, "98"), (2, "97")):
        b.apply(ev("bid", price, "1", "insert", position=pos))
    b.apply(ev("bid", "99.25", "7", "insert", position=0))   # shifts all down, 97 falls off
    assert levels(b)[0] == [("99.25", "7"), ("99", "1"), ("98", "1")]
    b.apply(ev("bid", "99", "4", "update", position=1))
    b.apply(ev("bid", None, None, "delete", position=0))
    assert levels(b)[0] == [("99", "4"), ("98", "1")]


@pytest.mark.parametrize("event", [
    ev("bid", "99", "1", "insert", position=1),     # past the end of an empty side
    ev("bid", "99", "1", "update", position=0),
    ev("bid", None, None, "delete", position=0),
])
def test_positional_impossible_row_is_an_integrity_error(event):
    with pytest.raises(BookIntegrityError):
        PositionalBook(SYNTHETIC_FUTURE, rows=5).apply(event)


def test_positional_rows_out_of_price_order_is_an_integrity_error():
    b = PositionalBook(SYNTHETIC_FUTURE, rows=5)
    b.apply(ev("ask", "100", "1", "insert", position=0))
    with pytest.raises(BookIntegrityError, match="order"):
        b.apply(ev("ask", "101", "1", "insert", position=0))


# --- classifier ----------------------------------------------------------------------------

def _crossed_book():
    b = PriceLevelBook(SYNTHETIC_FUTURE)
    b.apply(ev("bid", "100.5", "1"))
    b.apply(ev("ask", "100.25", "1"))
    return b


def ctx(**kw):
    base = dict(sequencer_state=BookState.VALID, now_ns=1_000, last_recv_ns=900,
                stale_after_ns=500, session_open=True)
    base.update(kw)
    return BookContext(**base)


def test_classifier_order_fault_closed_auction_stale_crossed_locked_valid():
    crossed = _crossed_book()
    assert classify(crossed, ctx(sequencer_state=BookState.GAPPED, session_open=False)) is \
        BookState.GAPPED
    assert classify(crossed, ctx(session_open=False, last_recv_ns=0)) is BookState.CLOSED
    assert classify(crossed, ctx(auction_or_halt=True)) is BookState.AUCTION_HALT
    assert classify(crossed, ctx(last_recv_ns=100)) is BookState.STALE
    assert classify(crossed, ctx()) is BookState.CROSSED
    locked = PriceLevelBook(SYNTHETIC_FUTURE)
    locked.apply(ev("bid", "100.25", "1"))
    locked.apply(ev("ask", "100.25", "2"))
    assert classify(locked, ctx()) is BookState.LOCKED
    ok = PriceLevelBook(SYNTHETIC_FUTURE)
    ok.apply(ev("bid", "100", "1"))
    ok.apply(ev("ask", "100.25", "2"))
    assert classify(ok, ctx()) is BookState.VALID


def test_silence_is_stale_when_open_or_unknown_but_closed_when_session_closed():
    b = PriceLevelBook(SYNTHETIC_FUTURE)
    assert classify(b, ctx(last_recv_ns=0, session_open=True)) is BookState.STALE
    assert classify(b, ctx(last_recv_ns=0, session_open=None)) is BookState.STALE
    assert classify(b, ctx(last_recv_ns=0, session_open=False)) is BookState.CLOSED
    assert classify(b, ctx(last_recv_ns=None)) is BookState.STALE


# --- sequencer -----------------------------------------------------------------------------

def test_generated_stream_matches_the_independent_reference_after_every_message():
    msgs, reference = generate(400, seed=11)
    book, seq = fresh()
    for msg, expected in zip(msgs, reference, strict=True):
        assert seq.feed(normalize(msg, recv_ns=1)) in (Outcome.APPLIED, Outcome.SNAPSHOT_APPLIED)
        assert seq.state is BookState.VALID
        assert full_text(book) == expected
    assert seq.stats[Outcome.CHECKSUM_FAILED] == 0 and seq.stats[Outcome.APPLIED] == 400


def test_deltas_before_the_snapshot_are_buffered_dropped_or_bridged():
    book, seq = fresh()
    assert seq.feed(normalize(delta(101, 101, b=[["99.75", "5"]]))) is Outcome.BUFFERED
    assert seq.feed(normalize(delta(102, 103, a=[["100.25", "0"]]))) is Outcome.BUFFERED
    assert seq.needs_snapshot
    seq.feed(normalize(snap(101, [["99.75", "1"], ["99.5", "2"]],
                            [["100.25", "3"], ["100.5", "4"]])))
    assert seq.stats["dropped_by_snapshot"] == 1           # 101 is already in the snapshot
    assert levels(book) == ([("99.75", "1"), ("99.5", "2")], [("100.5", "4")])
    assert seq.state is BookState.VALID and seq.last_seq == 103


def test_a_snapshot_older_than_the_buffer_is_a_gap():
    _book, seq = fresh()
    seq.feed(normalize(delta(105, 106, b=[["99.75", "5"]])))
    seq.feed(normalize(SNAP_100))
    assert seq.state is BookState.GAPPED and seq.stats[Outcome.GAP] == 1


def test_duplicate_is_dropped_and_book_unchanged():
    book, seq = fresh()
    seq.feed(normalize(SNAP_100))
    assert seq.feed(normalize(delta(101, 101, b=[["99.75", "9"]]))) is Outcome.APPLIED
    assert seq.feed(normalize(delta(101, 101, b=[["99.75", "1"]]))) is Outcome.DUPLICATE
    assert seq.feed(normalize(delta(99, 100, b=[["99.75", "1"]]))) is Outcome.DUPLICATE
    assert levels(book)[0][0] == ("99.75", "9")


def test_gap_invalidates_until_resync_and_snapshot_recovers():
    book, seq = fresh()
    seq.feed(normalize(SNAP_100))
    assert seq.feed(normalize(delta(102, 102, b=[["99.75", "9"]]))) is Outcome.GAP
    assert seq.state is BookState.GAPPED and seq.needs_snapshot
    assert seq.feed(normalize(delta(103, 103, a=[["100.25", "8"]]))) is Outcome.BUFFERED
    seq.feed(normalize(snap(102, [["99.75", "9"]], [["100.25", "3"]])))
    assert seq.state is BookState.VALID
    assert levels(book) == ([("99.75", "9")], [("100.25", "8")])
    assert (seq.stats["syncs"], seq.stats["resyncs"]) == (1, 1)


def test_out_of_order_inside_the_reorder_window_is_applied_in_order():
    book, seq = fresh(reorder_window=2)
    seq.feed(normalize(SNAP_100))
    assert seq.feed(normalize(delta(102, 102, b=[["99.75", "7"]]))) is Outcome.HELD
    assert seq.feed(normalize(delta(101, 101, b=[["99.75", "4"]]))) is Outcome.APPLIED
    assert seq.last_seq == 102 and levels(book)[0][0] == ("99.75", "7")   # 101 then 102


def test_out_of_order_beyond_the_window_is_a_gap():
    _book, seq = fresh(reorder_window=1)
    seq.feed(normalize(SNAP_100))
    assert seq.feed(normalize(delta(103, 103))) is Outcome.HELD
    assert seq.feed(normalize(delta(104, 104))) is Outcome.GAP
    assert seq.state is BookState.GAPPED


def test_checksum_failure_invalidates_and_recovers():
    book, seq = fresh()
    seq.feed(normalize(SNAP_100))
    good = checksum_levels([(D("99.75"), D("6")), (D("99.5"), D("2"))],
                           [(D("100.25"), D("3")), (D("100.5"), D("4"))])
    assert seq.feed(normalize(delta(101, 101, b=[["99.75", "6"]], cs=good))) is Outcome.APPLIED
    assert seq.feed(normalize(delta(102, 102, b=[["99.75", "5"]], cs=good))) is \
        Outcome.CHECKSUM_FAILED
    assert seq.state is BookState.GAPPED and "checksum" in seq.last_fault
    seq.feed(normalize(SNAP_100))
    assert seq.state is BookState.VALID and levels(book)[0][0] == ("99.75", "1")


def test_reset_clears_and_waits_for_a_snapshot():
    book, seq = fresh()
    seq.feed(normalize(SNAP_100))
    assert seq.feed(normalize({"type": "reset", "reason": "venue 317"})) is Outcome.RESET
    assert levels(book) == ([], []) and seq.state is BookState.RESYNCING
    assert seq.last_fault == "reset: venue 317"


def test_buffer_is_bounded_and_overflow_counted():
    _book, seq = fresh(max_buffer=2)
    for i in range(5):
        seq.feed(normalize(delta(200 + i, 200 + i)))
    assert seq.stats["buffer_overflow"] == 3


class RowRules:
    """IBKR-shaped: no sequence numbers, no snapshots, no checksum."""

    name = "rows"
    sequenced = False
    requires_snapshot = False

    def checksum(self, book):
        return None


def test_unsequenced_positional_venue_recovers_through_reset():
    book = PositionalBook(SYNTHETIC_FUTURE, rows=5)
    seq = Sequencer(book, RowRules())
    assert seq.feed(Delta(events=(ev("bid", "99", "1", "insert", position=0),))) is \
        Outcome.APPLIED
    assert seq.state is BookState.VALID
    assert seq.feed(Delta(events=(ev("bid", "99", "1", "update", position=3),))) is \
        Outcome.INTEGRITY_FAILED
    assert seq.feed(Delta(events=(ev("bid", "98", "1", "insert", position=1),))) is \
        Outcome.DROPPED_GAPPED
    seq.feed(Reset(reason="resubscribe"))
    assert seq.state is BookState.RESYNCING and levels(book) == ([], [])
    seq.feed(Delta(events=(ev("bid", "98.5", "2", "insert", position=0),)))
    assert seq.state is BookState.VALID and levels(book)[0] == [("98.5", "2")]


@pytest.mark.parametrize("bad", [
    {"type": "delta", "u": 1},                                       # no U
    {"type": "delta", "U": 1, "u": 1, "b": [["99.8", "1"]]},         # off tick
    {"type": "trade"},
])
def test_malformed_messages_are_refused(bad):
    with pytest.raises(ValueError):
        normalize(bad)


# --- features, registry, throttle, health --------------------------------------------------

def test_invalid_book_emits_no_features_even_with_levels():
    book, seq = fresh()
    seq.feed(normalize(SNAP_100))
    assert top_of_book(book, BookState.VALID) == {
        "mid": D("100"), "spread": D("0.5"), "imbalance": D("-0.5")}   # (1-3)/(1+3)
    for state in (BookState.GAPPED, BookState.RESYNCING, BookState.STALE, BookState.CROSSED,
                  BookState.LOCKED, BookState.AUCTION_HALT, BookState.CLOSED):
        assert top_of_book(book, state) is None
    assert top_of_book(book, BookState.LOCKED, allow={BookState.LOCKED}) is not None


def test_roll_retires_the_old_book_and_starts_empty():
    reg = BookRegistry()
    z6 = reg.open(SYNTHETIC_FUTURE)
    z6.apply(ev("bid", "99.75", "3"))
    h7_inst = Instrument(provider="synthetic", venue="SYNTH", market_type="future",
                         native_symbol="SYNH7", currency="USD", size_unit="contracts", root="SYN",
                         contract_month="2027-03", tick_size="0.25")
    h7 = reg.roll(KEY, h7_inst)
    assert levels(h7) == ([], []) and h7.key != KEY
    assert reg.keys() == [h7_inst.key] and KEY in reg.retired
    with pytest.raises(RetiredBookError):
        z6.apply(ev("bid", "99.75", "4"))
    with pytest.raises(ValueError, match="already exists"):
        reg.open(SYNTHETIC_FUTURE)
    with pytest.raises(TypeError):
        reg.open(ContinuousSeries(venue="SYNTH", root="SYN", roll_rule="calendar"))


def test_conflator_never_emits_faster_than_its_interval_and_keeps_the_newest():
    c = Conflator(interval_ns=5)
    assert c.offer("v1", 0) == "v1"
    assert c.offer("v2", 1) is None
    assert c.offer("v3", 2) is None
    assert c.poll(4) is None
    assert c.poll(5) == "v3"
    assert (c.offered, c.emitted) == (3, 2)


def test_event_age_is_unknown_unless_clocks_are_comparable_and_stamped():
    h = HealthMetrics()
    h.observe("delta", local_recv_ts_ns=100, exchange_ts_ns=90)
    assert h.event_age()["status"] == "unknown"
    h2 = HealthMetrics(clock_comparable=True)
    h2.observe("delta", local_recv_ts_ns=100, exchange_ts_ns=None)     # IBKR depth row
    assert h2.event_age() == {"status": "unknown",
                              "reason": "no message carried an exchange timestamp"}
    for age in range(1, 101):
        h2.observe("delta", local_recv_ts_ns=1000 + age, exchange_ts_ns=1000)
    h2.observe("delta", local_recv_ts_ns=5, exchange_ts_ns=10)            # clock disagreement
    assert h2.event_age() == {"status": "known", "n": 100, "p50_ns": 50, "p95_ns": 95,
                              "p99_ns": 99}
    assert h2.counts["negative_event_age"] == 1
    assert h2.receipt_age_ns(1200) == 1200 - 5


def test_time_in_state_and_valid_fraction():
    h = HealthMetrics()
    h.on_state(BookState.VALID, 0)
    h.on_state(BookState.GAPPED, 10)
    h.on_state(BookState.VALID, 15)
    snap_ = h.snapshot(20, sequencer_stats={"gap": 1})
    assert snap_["state_ns"] == {"gapped": 5, "valid": 15}
    assert snap_["valid_fraction"] == 0.75
    assert snap_["sequencer"] == {"gap": 1}


def test_nearest_rank():
    assert nearest_rank([10, 20, 30, 40], 50) == 20
    assert nearest_rank([10, 20, 30, 40], 100) == 40
    assert nearest_rank([7], 1) == 7


# --- PR B review follow-ups ------------------------------------------------------------------

OTHER = "synthetic:SYNTH:future:SYNH7:2027-03"


def test_a_foreign_event_inside_a_delta_faults_the_book_before_propagating():
    book, seq = fresh()
    seq.feed(normalize(SNAP_100))
    mixed = Delta(events=(ev("bid", "99.75", "9"), ev("ask", "100.25", "1", key=OTHER)),
                  sequence=101)
    with pytest.raises(IdentityMismatch):
        seq.feed(mixed)
    assert seq.state is BookState.GAPPED
    assert top_of_book(book, seq.state) is None           # the half-applied book emits nothing


def test_a_foreign_event_inside_a_snapshot_faults_the_book():
    _book, seq = fresh()
    from marketdata.sequencer import Snapshot
    with pytest.raises(IdentityMismatch):
        seq.feed(Snapshot(events=(ev("bid", "99.75", "1", key=OTHER),), sequence=5))
    assert seq.state is BookState.GAPPED


def test_a_snapshot_whose_buffer_gaps_reports_the_gap():
    _book, seq = fresh()
    seq.feed(normalize(delta(105, 106, b=[["99.75", "5"]])))
    assert seq.feed(normalize(SNAP_100)) is Outcome.GAP


def test_a_duplicate_of_a_held_delta_does_not_use_the_window():
    _book, seq = fresh(reorder_window=1)
    seq.feed(normalize(SNAP_100))
    assert seq.feed(normalize(delta(103, 103))) is Outcome.HELD
    assert seq.feed(normalize(delta(103, 103))) is Outcome.DUPLICATE
    assert seq.feed(normalize(delta(101, 102))) is Outcome.APPLIED
    assert seq.last_seq == 103 and seq.in_sync


def _ladder():
    b = PositionalBook(SYNTHETIC_FUTURE, rows=3)
    for pos, price in ((0, "99"), (1, "98"), (2, "97")):
        b.apply(ev("bid", price, "1", "insert", position=pos))
    return b


def _shift_by_updates():
    """One logical change sent as per-row updates: rows are briefly out of order mid-message."""
    return [ev("bid", p, "1", "update", position=i) for i, p in enumerate(("98", "97", "96"))]


def test_positional_order_is_checked_per_message_not_per_event():
    b = _ladder()
    b.apply_batch(_shift_by_updates())
    assert levels(b)[0] == [("98", "1"), ("97", "1"), ("96", "1")]
    with pytest.raises(BookIntegrityError, match="order"):
        _ladder().apply(_shift_by_updates()[0])           # the same first row alone: disordered


def test_positional_order_check_can_be_turned_off():
    b = PositionalBook(SYNTHETIC_FUTURE, rows=3, strict_order=False)
    b.apply(ev("bid", "97", "1", "insert", position=0))
    b.apply(ev("bid", "99", "1", "insert", position=1))
    assert levels(b)[0] == [("97", "1"), ("99", "1")]


def test_positional_insert_without_price_is_an_integrity_error():
    b = _ladder()
    with pytest.raises(BookIntegrityError, match="without a price"):
        b.apply(ev("bid", None, "1", "insert", position=0))
