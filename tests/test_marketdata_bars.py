"""The one pure bar builder."""

from __future__ import annotations

from decimal import Decimal as D

from marketdata.bars import RING_BARS, BarBuilder, Event, fold


def minute_window(ts_s: int, interval: str) -> tuple[int, int]:
    start = ts_s - ts_s % 60
    return start, start + 60


def us(second: float) -> int:
    return int(second * 1_000_000)


def trade(sec, price, size=None, side=None, symbol="NQ", contract=None) -> Event:
    return Event(
        symbol=symbol,
        ts_us=us(sec),
        price=D(str(price)),
        size=None if size is None else D(str(size)),
        side=side,
        contract=contract,
    )


def quote(sec, bid, ask, symbol="EURUSD") -> Event:
    return Event(
        symbol=symbol,
        ts_us=us(sec),
        bid=None if bid is None else D(str(bid)),
        ask=None if ask is None else D(str(ask)),
    )


def run_fold(events, sides=True, window_fn=minute_window):
    return fold(events, "1m", window_fn=window_fn, market="futures", source="test", sides=sides)


def make_builder(ring=RING_BARS) -> BarBuilder:
    return BarBuilder(
        "1m",
        window_fn=minute_window,
        market="futures",
        source="test",
        sides=True,
        ring=ring,
    )


def test_trades_fold_into_ohlc_volume_and_side_flows():
    bars, _ = run_fold(
        [
            trade(1, 10, 1, "buy"),
            trade(2, 12, 2, "sell"),
            trade(3, 11, 3, None),
        ]
    )
    assert len(bars) == 1
    bar = bars[0]
    assert (bar.open, bar.high, bar.low, bar.close) == (D(10), D(12), D(10), D(11))
    assert bar.volume == D(6)
    assert bar.buy_volume == D(1)
    assert bar.sell_volume == D(2)
    assert bar.trades == 3
    assert bar.bid_open is None and bar.bid_close is None
    assert bar.ask_open is None and bar.ask_close is None
    assert (bar.start_s, bar.end_s) == (0, 60)
    assert bar.first_ts_us == us(1) and bar.last_ts_us == us(3)


def test_a_trade_source_without_sides_has_no_side_volume():
    bars, _ = run_fold([trade(1, 10, 1, "buy"), trade(2, 11, 2, "sell")], sides=False)
    assert bars[0].buy_volume is None and bars[0].sell_volume is None
    assert bars[0].volume == D(3)


def test_a_trade_without_size_has_no_volume():
    bars, _ = run_fold([trade(1, 10)])
    assert bars[0].volume is None
    assert bars[0].close == D(10)


def test_quotes_fold_into_bid_and_ask_ohlc():
    bars, _ = run_fold([quote(1, "1.1", "1.2"), quote(2, "1.3", "1.4"), quote(3, "1.0", None)])
    bar = bars[0]
    assert (bar.bid_open, bar.bid_high, bar.bid_low, bar.bid_close) == (
        D("1.1"),
        D("1.3"),
        D("1.0"),
        D("1.0"),
    )
    assert (bar.ask_open, bar.ask_high, bar.ask_low, bar.ask_close) == (
        D("1.2"),
        D("1.4"),
        D("1.2"),
        D("1.4"),
    )
    assert bar.open is None and bar.high is None
    assert bar.low is None and bar.close is None
    assert bar.volume is None


def test_a_boundary_print_goes_to_the_later_window():
    bars, _ = run_fold([trade(59, 1, 1), trade(60, 2, 1)])
    assert [b.start_s for b in bars] == [0, 60]
    assert [b.end_s for b in bars] == [60, 120]


def test_equal_times_keep_input_order():
    bars, _ = run_fold([trade(5, 5), trade(5, 6)])
    assert bars[0].open == D(5)
    assert bars[0].close == D(6)


def test_an_event_with_no_window_is_counted():
    bars, counter = run_fold([trade(1, 10, 1)], window_fn=lambda ts_s, iv: None)
    assert bars == []
    assert counter["outside_session"] == 1


def test_the_builder_closes_a_bar_when_the_next_window_starts_and_keeps_a_bounded_ring():
    builder = make_builder(ring=2)
    assert builder.add(trade(1, 10, 1)) == []
    for minute, price in ((1, 11), (2, 12), (3, 13)):
        closed = builder.add(trade(minute * 60 + 1, price, 1))
        assert [b.start_s for b in closed] == [(minute - 1) * 60]
        assert closed[0].close == D(price - 1)
    assert [b.start_s for b in builder.closed("NQ")] == [60, 120]
    forming = builder.forming("NQ")
    assert forming is not None and forming.start_s == 180


def test_close_through_closes_ended_forming_bars():
    builder = make_builder()
    builder.add(trade(1, 10, 1))
    assert builder.close_through(59) == []
    done = builder.close_through(60)
    assert [b.start_s for b in done] == [0]
    assert builder.forming("NQ") is None
    assert [b.start_s for b in builder.closed("NQ")] == [0]


def test_bars_sort_by_start_symbol_and_contract():
    bars, _ = run_fold(
        [
            trade(61, 1, 1, symbol="ES"),
            trade(1, 1, 1, symbol="NQ", contract="NQZ6"),
            trade(1, 1, 1, symbol="NQ", contract="NQH7"),
            trade(1, 1, 1, symbol="ES"),
        ]
    )
    keys = [(b.start_s, b.symbol, b.contract) for b in bars]
    assert keys == [
        (0, "ES", None),
        (0, "NQ", "NQH7"),
        (0, "NQ", "NQZ6"),
        (60, "ES", None),
    ]


def test_a_sizeless_sided_trade_leaves_all_volumes_missing():
    bars, _ = run_fold([trade(1, 10, None, "buy")])
    bar = bars[0]
    assert bar.volume is None and bar.buy_volume is None and bar.sell_volume is None


def test_a_window_with_a_sizeless_trade_has_no_partial_volume():
    bars, _ = run_fold([trade(1, 10, 5, "buy"), trade(2, 11, None, "sell")])
    bar = bars[0]
    assert bar.trades == 2
    assert bar.volume is None and bar.buy_volume is None and bar.sell_volume is None
    bars, _ = run_fold([trade(1, 10, None), trade(2, 11, 5, "buy")])
    assert bars[0].volume is None and bars[0].buy_volume is None


def test_a_late_event_after_close_through_never_reopens_the_window():
    builder = make_builder()
    builder.add(trade(1, 10, 1))
    assert len(builder.close_through(60)) == 1
    assert builder.add(trade(30, 11, 1)) == []
    builder.add(trade(61, 12, 1))
    assert [b.start_s for b in builder.closed("NQ")] == [0]
    assert builder.counter["late"] == 1
    assert builder.forming("NQ").start_s == 60


def test_out_of_order_events_give_the_same_bar_as_sorted():
    import random

    rng = random.Random(7)
    events = [
        trade(i % 50 + 1, rng.randint(1, 100), rng.randint(1, 5), rng.choice(["buy", "sell", None]))
        for i in range(50)
    ]
    expected, _ = run_fold(sorted(events, key=lambda e: e.ts_us))
    shuffled = events[:]
    rng.shuffle(shuffled)
    builder = make_builder()
    for event in shuffled:
        builder.add(event)
    got = builder.forming("NQ")
    ref, _ = run_fold(shuffled)
    assert got == ref[0]
    # Same OHLC as a sorted fold; ties may differ only in which equal-time print is first given.
    assert (got.high, got.low, got.volume, got.trades) == (
        expected[0].high,
        expected[0].low,
        expected[0].volume,
        expected[0].trades,
    )
    assert (got.buy_volume, got.sell_volume) == (expected[0].buy_volume, expected[0].sell_volume)


def test_the_builder_keeps_no_event_list():
    builder = make_builder()
    for i in range(1_000):
        builder.add(trade(1 + i % 50, 10 + i % 7, 1))

    def holds_event_list(value, depth=0):
        if isinstance(value, list):
            return len(value) > 0 and any(isinstance(v, Event) for v in value)
        if isinstance(value, dict):
            return any(holds_event_list(v, depth + 1) for v in value.values())
        if isinstance(value, tuple):
            return any(holds_event_list(v, depth + 1) for v in value)
        return False

    assert not any(holds_event_list(v) for v in vars(builder).values())
    assert builder.forming("NQ").trades == 1_000


def test_a_roll_keeps_both_contracts_bars():
    builder = make_builder()
    assert builder.add(trade(121, 10, 1, contract="NQZ6")) == []
    assert builder.add(trade(61, 20, 1, contract="NQH7")) == []
    done = builder.add(trade(181, 11, 1, contract="NQZ6"))
    assert [(b.contract, b.start_s) for b in done] == [("NQZ6", 120)]
    assert builder.counter["late"] == 0
    closed = builder.close_through(120)
    assert [(b.contract, b.start_s) for b in closed] == [("NQH7", 60)]
    assert closed[0].close == D(20)


# --- builder fixes before the first consumer ------------------------------------- #
def test_an_event_after_close_through_with_no_closed_bar_is_late():
    builder = make_builder()
    assert builder.close_through(120) == []
    assert builder.add(trade(30, D("10"), D("1"))) == []
    assert builder.forming("NQ") is None
    assert builder.closed("NQ") == []
    assert builder.counter["late"] == 1


def test_an_empty_event_makes_no_bar():
    bars, counter = run_fold([Event("NQ", 5 * 1_000_000)])
    assert bars == [] and counter["empty_event"] == 1
    builder = make_builder()
    assert builder.add(Event("NQ", 5 * 1_000_000)) == []
    assert builder.forming("NQ") is None and builder.counter["empty_event"] == 1


def test_the_ring_is_per_contract():
    builder = make_builder(ring=2)
    for minute in range(4):
        for code in ("NQZ6", "NQH7"):
            builder.add(trade(minute * 60 + 1, D("10"), D("1"), contract=code))
    assert [b.start_s for b in builder.closed("NQ", "NQZ6")] == [60, 120]
    assert [b.start_s for b in builder.closed("NQ", "NQH7")] == [60, 120]
    assert len(builder.closed("NQ")) == 4


def test_the_docstring_names_the_batch_and_streaming_difference():
    import marketdata.bars as bars

    assert "out-of-order" in bars.__doc__ and "late" in bars.__doc__
