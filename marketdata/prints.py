"""A columnar print sequence for the order-flow tape (MAR-266).

A list of one dict per print costs about 2.4 GB for a full day of ticks. `Prints` holds the same
data in typed columns. It is a read-only `Sequence`. Each index gives one dict with the keys and
values that the old list had. The contract and the series are stored once.
"""
from __future__ import annotations

import math
from array import array
from bisect import bisect_left
from collections.abc import Iterator, Sequence
from typing import overload

_US = 1_000_000
_SIDE_CODES = {"A": 65, "B": 66, "N": 78}
_SIDE_CHARS = {code: char for char, code in _SIDE_CODES.items()}


class Prints(Sequence):
    """A read-only sequence of prints. Each item is a dict equal to the old per-print dict."""

    __slots__ = ("_ts_us", "_price", "_size", "_side", "_swapped", "_contract", "_series", "_by_second")

    def __init__(self, ts_us: array, price: array, size: array, side: bytearray,
                 swapped: bytearray, contract: str, series: str | None, *, by_second: bool = False) -> None:
        """`by_second` is True only when the whole seconds of the rows never go down.
        Only then can `window` use a binary search."""
        self._by_second = by_second
        self._ts_us = ts_us
        self._price = price
        self._size = size
        self._side = side
        self._swapped = swapped
        self._contract = contract
        self._series = series or None

    @staticmethod
    def builder(contract: str, series: str | None) -> PrintsBuilder:
        return PrintsBuilder(contract, series)

    def __len__(self) -> int:
        return len(self._ts_us)

    def _row(self, i: int) -> dict:
        row = {"ts": self._ts_us[i] / _US, "price": self._price[i], "size": self._size[i],
               "side": _SIDE_CHARS[self._side[i]], "contract": self._contract}
        if self._series:
            row["series"] = self._series
        if self._swapped[i]:
            row["order_swapped"] = True
        return row

    @overload
    def __getitem__(self, index: int) -> dict: ...
    @overload
    def __getitem__(self, index: slice) -> Prints: ...

    def __getitem__(self, index):
        if isinstance(index, slice):
            forward = index.step is None or index.step > 0
            return Prints(self._ts_us[index], self._price[index], self._size[index],
                          self._side[index], self._swapped[index], self._contract, self._series,
                          by_second=self._by_second and forward)
        if index < 0:
            index += len(self._ts_us)
        if not 0 <= index < len(self._ts_us):
            raise IndexError("Prints index out of range")
        return self._row(index)

    def __iter__(self) -> Iterator[dict]:
        for i in range(len(self._ts_us)):
            yield self._row(i)

    def __eq__(self, other: object) -> bool:
        """Equal to a `Prints` or a list that holds the same dicts in the same order, as a list is."""
        if not isinstance(other, (Prints, list)):
            return NotImplemented
        return len(self) == len(other) and all(a == b for a, b in zip(self, other, strict=True))

    __hash__ = None

    def _second_start(self, second: int) -> int:
        """Index of the first row whose whole second is `second` or later."""
        return bisect_left(range(len(self._ts_us)), second * _US, key=self._ts_us.__getitem__)


class PrintsBuilder:
    """Collects prints one at a time. `build` hands the columns to a `Prints`.

    The builder is single-use. After `build`, `append` and `build` raise `RuntimeError`.
    """

    __slots__ = ("_ts_us", "_price", "_size", "_side", "_swapped", "_contract", "_series", "_built",
                 "_top_s", "_by_second")

    def __init__(self, contract: str, series: str | None) -> None:
        self._built = False
        self._ts_us = array("q")
        self._price = array("d")
        self._size = array("d")
        self._side = bytearray()
        self._swapped = bytearray()
        self._contract = contract
        self._series = series
        self._top_s: int | None = None
        self._by_second = True

    def append(self, ts_us: int, price: float, size: float, side: str, order_swapped: bool) -> None:
        if self._built:
            raise RuntimeError("the builder was already built")
        self._side.append(_SIDE_CODES[side])
        self._ts_us.append(ts_us)
        self._price.append(price)
        self._size.append(size)
        self._swapped.append(1 if order_swapped else 0)
        second = ts_us // _US
        if self._top_s is None or second > self._top_s:
            self._top_s = second
        elif second < self._top_s:
            self._by_second = False

    def build(self) -> Prints:
        if self._built:
            raise RuntimeError("the builder was already built")
        self._built = True
        prints = Prints(self._ts_us, self._price, self._size, self._side, self._swapped,
                        self._contract, self._series, by_second=self._by_second)
        self._ts_us = self._price = self._size = self._side = self._swapped = None
        return prints


def _whole(x: float) -> bool:
    """True for a whole second or an infinite bound."""
    x = float(x)
    return math.isinf(x) or x.is_integer()


def _cut(trades: Prints, x: float) -> int:
    """Index of the first row at or after the bound `x` (a whole second or an infinite bound)."""
    if x == -math.inf:
        return 0
    if x == math.inf:
        return len(trades)
    return trades._second_start(int(x))


def window(trades: Sequence[dict], lo_s: float, hi_s: float) -> Sequence[dict]:
    """The prints with `lo_s <= ts < hi_s`, in the same order.

    A `Prints` is cut by a binary search only when both bounds are whole seconds (or infinite) and
    the whole seconds of its rows never go down. Rows inside one second can be out of order, and a
    tape can hold a row of an earlier second after later rows. In those cases a linear filter is used.
    """
    if isinstance(trades, Prints):
        if trades._by_second and _whole(lo_s) and _whole(hi_s):
            lo = _cut(trades, lo_s)
            hi = _cut(trades, hi_s)
            return trades[lo:hi] if lo < hi else trades[0:0]
        keep = [i for i in range(len(trades)) if lo_s <= trades._ts_us[i] / _US < hi_s]
        return Prints(array("q", (trades._ts_us[i] for i in keep)),
                      array("d", (trades._price[i] for i in keep)),
                      array("d", (trades._size[i] for i in keep)),
                      bytearray(trades._side[i] for i in keep),
                      bytearray(trades._swapped[i] for i in keep),
                      trades._contract, trades._series, by_second=trades._by_second)
    return [t for t in trades if lo_s <= t["ts"] < hi_s]
