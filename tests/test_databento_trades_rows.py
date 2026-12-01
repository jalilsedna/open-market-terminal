"""The Databento `trades` request and rows. Network-free."""
from __future__ import annotations

import pytest

from providers.databento import futures_history as fh

pd = pytest.importorskip("pandas")


class _Answer:
    def __init__(self, frame):
        self._frame = frame

    def to_df(self):
        return self._frame


@pytest.fixture
def fake_trades_answer():
    """A real `trades` frame: the index is `ts_recv`, and `ts_event` is a column. Row: (ts_event_ns, price,
    size, side). `ts_recv` is 7 microseconds after `ts_event`."""
    def build(rows):
        recv = pd.DatetimeIndex([pd.Timestamp(r[0] + 7_000, unit="ns", tz="UTC") for r in rows], name="ts_recv")
        frame = pd.DataFrame({"ts_event": [pd.Timestamp(r[0], unit="ns", tz="UTC") for r in rows],
                              "price": [r[1] for r in rows], "size": [r[2] for r in rows],
                              "side": [r[3] for r in rows]}, index=recv)
        return _Answer(frame)
    return build


def test_trades_request_uses_raw_symbol_and_trades_schema():
    assert fh.trades_request("nqz6", "2026-11-20T14:00:00Z", "2026-11-20T14:05:00Z") == {
        "dataset": "GLBX.MDP3", "symbols": ["NQZ6"], "schema": "trades", "stype_in": "raw_symbol",
        "start": "2026-11-20T14:00:00Z", "end": "2026-11-20T14:05:00Z"}


def test_trade_rows_reads_ts_event_price_size_side_oldest_first(fake_trades_answer):
    rows = fh.trade_rows(fake_trades_answer([(1_763_647_201_500_000_000, 21000.25, 2, "B"),
                                             (1_763_647_200_000_000_000, 21000.0, 1, "A")]))
    assert rows == [{"ts_us": 1_763_647_200_000_000, "price": 21000.0, "size": 1.0, "side": "A"},
                    {"ts_us": 1_763_647_201_500_000, "price": 21000.25, "size": 2.0, "side": "B"}]


def test_trade_rows_of_an_empty_answer_is_empty(fake_trades_answer):
    assert fh.trade_rows(fake_trades_answer([])) == []


def test_trade_rows_accepts_a_frame(fake_trades_answer):
    frame = fake_trades_answer([(1_763_647_200_000_000_000, 1.5, 3, "N")]).to_df()
    assert fh.trade_rows(frame) == [{"ts_us": 1_763_647_200_000_000, "price": 1.5, "size": 3.0, "side": "N"}]


def test_trade_rows_uses_ts_event_not_the_ts_recv_index(fake_trades_answer):
    rows = fh.trade_rows(fake_trades_answer([(1_763_647_200_000_000_000, 1.0, 1, "A")]))
    assert rows[0]["ts_us"] == 1_763_647_200_000_000


def test_trade_rows_reads_an_integer_ts_event_column():
    frame = pd.DataFrame({"ts_event": [1_763_647_200_000_000_000], "price": [1.0], "size": [1], "side": ["A"]},
                         index=pd.DatetimeIndex([pd.Timestamp(1_763_647_200_000_007_000, unit="ns", tz="UTC")],
                                                name="ts_recv"))
    assert fh.trade_rows(frame)[0]["ts_us"] == 1_763_647_200_000_000


def test_trade_rows_without_ts_event_raises(fake_trades_answer):
    frame = fake_trades_answer([(1_763_647_200_000_000_000, 1.0, 1, "A")]).to_df().drop(columns=["ts_event"])
    with pytest.raises(ValueError, match="no ts_event"):
        fh.trade_rows(frame)


def test_trade_rows_equal_ts_us_keeps_vendor_order(fake_trades_answer):
    rows = fh.trade_rows(fake_trades_answer([(1_763_647_200_000_000_000, 1.0, 1, "A"),
                                             (1_763_647_200_000_000_500, 2.0, 1, "B")]))
    assert [r["price"] for r in rows] == [1.0, 2.0]
