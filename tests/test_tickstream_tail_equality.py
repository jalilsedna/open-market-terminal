"""Frozen reference and differential test for the tail candles.

`_reference_build_tail_candles` is a verbatim copy of `build_tail_candles` and `_placeable` as they
were before the rewrite. It is the oracle: the rewrite must return an equal result for every
seeded tail below. Do not edit the copy to follow a product change.
"""
from __future__ import annotations

import random
from collections import Counter
from collections.abc import Iterable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pytest

from dataservices.tickstream_candles import build_tail_candles
from marketdata import candles as contract

_US = 1_000_000


# ---- frozen reference: copy of today's code -------------------------------------
def _reference_placeable(p: dict[str, Any]) -> bool:
    price, size = p["price"], p["size"]
    return (contract.valid_ts_us(p["ts_us"]) and isinstance(price, Decimal) and isinstance(size, Decimal)
            and price.is_finite() and size.is_finite() and size > 0)


def _reference_build_tail_candles(root: str, prints: Iterable[dict[str, Any]], interval: str, *,
                                  now_s: int, from_s: int | None, contract_code: str) -> dict[str, Any]:
    rejected: Counter[str] = Counter()
    rows, flows = [], {}
    for p in prints:
        ts_s = p.get("ts_s")
        if isinstance(ts_s, bool) or not isinstance(ts_s, int):
            rejected["unreadable_ts"] += 1
            continue
        if ts_s > now_s:
            rejected["future_event_time"] += 1
            continue
        row = {"ts_us": ts_s * _US, "price": p.get("price"), "size": p.get("size"),
               "contract": contract_code}
        rows.append(row)
        window = contract.window_of(row["ts_us"], interval) if _reference_placeable(row) else None
        if window is not None:
            flow = flows.setdefault(window[0], [Decimal(0), Decimal(0)])
            if p.get("side") == "buy":
                flow[0] += row["size"]
            elif p.get("side") == "sell":
                flow[1] += row["size"]
    built = contract.build_candles(root, rows, interval, now_s=now_s, data_through_s=None,
                                   losses=[] if from_s is None else [(None, from_s - 1)])
    rejected.update(built["rejected"])
    return {"provider": "tickstream", "root": root, "interval": interval, "source": "tickstream_live",
            "now_s": now_s, "from_s": from_s, "candles": built["candles"],
            "flows": {k: tuple(v) for k, v in flows.items()}, "rejected": dict(sorted(rejected.items())),
            "continuity": "unproven (no sequence numbers are documented)"}


# ---- seeded generator ----------------------------------------------------------------------------
def _utc(y: int, mo: int, d: int, h: int, mi: int = 0) -> int:
    return int(datetime(y, mo, d, h, mi, tzinfo=UTC).timestamp())


# December 2026 is CST (UTC-6): the CME halt is 16:00-17:00 CT = 22:00-23:00 UTC.
_ANCHORS = [
    _utc(2026, 12, 2, 22, 0),    # Wednesday, the daily halt starts
    _utc(2026, 12, 2, 22, 59),   # inside the halt
    _utc(2026, 12, 4, 22, 0),    # Friday close
    _utc(2026, 12, 6, 23, 0),    # Sunday open
    _utc(2026, 12, 5, 12, 0),    # Saturday
    _utc(2026, 12, 3, 14, 30),   # Thursday, mid session
    _utc(2026, 12, 7, 0, 0),     # Sunday evening CT / UTC day boundary
]
_SIDES = ["buy", "sell", None, "unknown"]
_INTERVALS = ["1m", "5m", "1h", contract.DAILY]
_BAD_KINDS = ["str_ts", "bool_ts", "future_ts", "float_price", "zero_size"]
_NOW_S = _utc(2026, 12, 8, 12, 0)


def _tail(seed: int) -> tuple[list[dict[str, Any]], int, int, list[str]]:
    rng = random.Random(seed)
    anchor = _ANCHORS[seed % len(_ANCHORS)] + rng.choice([-3600, -600, 0, 600])
    n = rng.choice([0, 1, 2, rng.randint(3, 40), rng.randint(40, 300)])
    # now_s: after the tail normally, inside it for some seeds so some prints are in the future.
    now_s = anchor + 3 * 3600 + rng.choice([0, 17, 3600, 86_400]) if seed % 5 else anchor + rng.randint(0, 3 * 3600)
    base = Decimal("18000.00") + Decimal(rng.randint(0, 400)) / 4
    rows, bad = [], []
    for _ in range(n):
        ts_s: Any = anchor + rng.randint(0, 3 * 3600)
        price: Any = base + Decimal(rng.randint(-40, 40)) / 4
        size: Any = Decimal(rng.randint(1, 20))
        if rng.random() < 0.02:
            kind = rng.choice(_BAD_KINDS)
            bad.append(kind)
            if kind == "str_ts":
                ts_s = str(ts_s)
            elif kind == "bool_ts":
                ts_s = rng.choice([True, False])
            elif kind == "future_ts":
                ts_s = now_s + rng.randint(1, 600)
            elif kind == "float_price":
                price = float(price)
            else:
                size = Decimal(0)
        rows.append({"ts_s": ts_s, "price": price, "size": size, "side": rng.choice(_SIDES)})
    rows.sort(key=lambda r: (r["ts_s"] if type(r["ts_s"]) is int else anchor))  # arrival order mostly by time
    ints = [r["ts_s"] for r in rows if type(r["ts_s"]) is int]
    from_s = (rng.randint(min(ints), max(ints)) if ints and rng.random() < 0.6 else None)
    return rows, now_s, from_s, bad  # type: ignore[return-value]


@pytest.mark.parametrize("seed", range(400))
def test_tail_candles_equal_the_frozen_reference(seed: int) -> None:
    rows, now_s, from_s, _bad = _tail(seed)
    for interval in _INTERVALS:
        for fs in (None, from_s):
            got = build_tail_candles("NQ", rows, interval, now_s=now_s, from_s=fs, contract_code="NQZ6")
            want = _reference_build_tail_candles("NQ", rows, interval, now_s=now_s, from_s=fs,
                                                 contract_code="NQZ6")
            _assert_same(got, want, (seed, interval, fs))


_ODD_VALUES: list[Any] = [Decimal("NaN"), Decimal("sNaN"), Decimal("Infinity"), Decimal("-Infinity"),
                          Decimal("-1"), Decimal("-0.25"), Decimal(0), 5, "18000.25", None, 1.5]
_EXPONENTS = [Decimal("1E+1"), Decimal("2.50"), Decimal("3"), Decimal("0.125"), Decimal("7.0")]
_FAR_NOW_S = 5_000_000_000  # past 2100-01-01: a print there is not a valid_ts_us


def _wide_tail(seed: int) -> tuple[list[dict[str, Any]], int, list[int | None], str | None]:
    """Wider input shapes: odd values, missing keys, boundary and same-second prints, shuffle."""
    rng = random.Random(10_000 + seed)
    anchor = _ANCHORS[seed % len(_ANCHORS)] + rng.choice([-3600, -1, 0, 1])
    far = seed % 11 == 0
    now_s = _FAR_NOW_S if far else anchor + rng.choice([0, 1, 59, 3600, 3 * 3600 + 5, 2 * 86_400])
    base = Decimal("18000.00") + Decimal(rng.randint(0, 400)) / 4
    rows: list[dict[str, Any]] = []
    for _ in range(rng.choice([0, 1, 3, rng.randint(5, 60), rng.randint(60, 250)])):
        ts_s: Any = anchor + rng.randint(-120, 3 * 3600)
        roll = rng.random()
        if roll < 0.15:   # exactly on a window boundary, or one second before it
            ts_s = ts_s - ts_s % rng.choice([60, 300, 3600]) - rng.choice([0, 0, 1])
        elif roll < 0.30 and rows:   # several prints in one second
            ts_s = rows[-1].get("ts_s", ts_s)
        row: dict[str, Any] = {"ts_s": ts_s, "price": base + Decimal(rng.randint(-40, 40)) / 4,
                               "size": rng.choice(_EXPONENTS) * rng.randint(1, 9),
                               "side": rng.choice(_SIDES)}
        odd = rng.random()
        if odd < 0.04:
            row["price"] = rng.choice(_ODD_VALUES)
        elif odd < 0.08:
            row["size"] = rng.choice(_ODD_VALUES)
        elif odd < 0.10:
            del row[rng.choice(["price", "size", "side"])]
        elif odd < 0.12:
            row["ts_s"] = rng.choice([float(anchor), -anchor, 0, 946_684_799, 4_102_444_800 + 7,
                                      None, str(anchor)])
        elif odd < 0.13:
            row.pop("ts_s")
        rows.append(row)
    if seed % 2:
        rng.shuffle(rows)   # out-of-order arrival
    ints = [r["ts_s"] for r in rows if type(r.get("ts_s")) is int and r["ts_s"] > 0]
    lo, hi = (min(ints), max(ints)) if ints else (anchor, anchor + 3600)
    froms: list[int | None] = [None, 0, lo - 3600, hi + 3600, rng.randint(lo, hi)]
    code = ["NQZ6", "NQZ6", "", None][seed % 4]
    return rows, now_s, froms, code


def _assert_same(got: dict[str, Any], want: dict[str, Any], where: Any) -> None:
    assert got == want, where
    # The same Decimal spelling too (exponent), as a consumer may print it.
    assert repr(got["candles"]) == repr(want["candles"]), where
    assert sorted((k, repr(v)) for k, v in got["flows"].items()) == \
        sorted((k, repr(v)) for k, v in want["flows"].items()), where


@pytest.mark.parametrize("seed", range(300))
def test_wide_tail_shapes_equal_the_frozen_reference(seed: int) -> None:
    rows, now_s, froms, code = _wide_tail(seed)
    for interval in _INTERVALS:
        for fs in froms:
            # One-pass iterators: each function gets its own fresh iterator over equal rows.
            got = build_tail_candles("NQ", iter([dict(r) for r in rows]), interval, now_s=now_s,
                                     from_s=fs, contract_code=code)  # type: ignore[arg-type]
            want = _reference_build_tail_candles("NQ", iter([dict(r) for r in rows]), interval,
                                                 now_s=now_s, from_s=fs,
                                                 contract_code=code)  # type: ignore[arg-type]
            _assert_same(got, want, (seed, interval, fs))


def test_wide_tail_reaches_every_rejection_and_status() -> None:
    """The wide generator is not vacuous: every rejection reason and the odd statuses occur."""
    reasons: Counter[str] = Counter()
    statuses: Counter[str] = Counter()
    for seed in range(300):
        rows, now_s, froms, code = _wide_tail(seed)
        for fs in froms:
            res = _reference_build_tail_candles("NQ", rows, contract.DAILY if seed % 3 == 0 else "1m",
                                                now_s=now_s, from_s=fs, contract_code=code)  # type: ignore[arg-type]
            reasons.update(res["rejected"])
            statuses.update(c.status for c in res["candles"])
    assert {"unreadable_ts", "future_event_time", "not_decimal", "non_positive_size",
            "outside_session"} <= set(reasons)
    assert {"forming", "lossy", "ended_unproven", "identity_unknown"} <= set(statuses)


def test_unknown_interval_raises_the_same_error() -> None:
    for fn in (build_tail_candles, _reference_build_tail_candles):
        with pytest.raises(ValueError, match="unknown interval '2m'"):
            fn("NQ", iter([]), "2m", now_s=_NOW_S, from_s=None, contract_code="NQZ6")


def test_side_none_and_unknown_count_to_volume_only() -> None:
    t0 = _utc(2026, 12, 3, 15, 0)
    rows = [{"ts_s": t0 + i, "price": Decimal("18000.25"), "size": Decimal(2 + i), "side": side}
            for i, side in enumerate([None, "unknown", None, "unknown"])]
    now_s = t0 + 7200
    for fn in (build_tail_candles, _reference_build_tail_candles):
        res = fn("NQ", rows, "1h", now_s=now_s, from_s=None, contract_code="NQZ6")
        start = res["candles"][0].start_s
        assert res["flows"][start] == (Decimal(0), Decimal(0))
        assert res["candles"][0].volume == sum(r["size"] for r in rows)


def test_outside_session_counts_are_equal() -> None:
    sat = _utc(2026, 12, 5, 12, 0)
    rows = [{"ts_s": sat + i * 7, "price": Decimal("18000.00"), "size": Decimal(1), "side": "buy"}
            for i in range(20)]
    now_s = sat + 3600
    day = contract.DAILY  # only the daily interval has a session: Friday close to Sunday open is closed
    got = build_tail_candles("NQ", rows, day, now_s=now_s, from_s=None, contract_code="NQZ6")
    want = _reference_build_tail_candles("NQ", rows, day, now_s=now_s, from_s=None, contract_code="NQZ6")
    assert got["rejected"] == want["rejected"]
    assert "outside_session" in want["rejected"]
