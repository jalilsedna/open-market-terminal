"""Which price levels of a read are adjusted prices (MAR-118, owner decisions 2026-11-11).

The ratio back-adjusted Databento series (`dataservices/databento_futures.py`, `read_adjusted`) multiplies
each bar before the newest roll by the product of the roll ratios after it. A level that a reader builds
from such bars is not a traded price. The owner decided: the level is accepted, and EACH level carries a
flag. The rule of the flag is MEASURED, not declared (owner decision 2026-11-11):

    A reader computes its levels two times with the same engine: on the served (adjusted) rows, and on
    the same rows at their as-traded prices (each bar divided by its own `_adjustment`). A level is
    `adjusted` when the two results differ by one tick of the contract or more.

So no window is guessed and no engine changes. A level that the adjustment did not move by a tick is the
same number on the traded prices, and it has no flag. The second result is used for the comparison only:
it is never an output (the owner decided against a second price next to the level).

`measure` answers None when the rows are not the adjusted series. A reader then adds no field, so every
answer is unchanged for a root that has no stored Databento history.
"""
from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from typing import Any

from dataservices import databento_futures

#: The roots whose levels are judged by the tick rule: the roots of the stored daily series. A root outside it
#: has no tick here, and its levels answer `adjusted: None` when the two results differ. The tick of a measured
#: root comes from the instrument master (MAR-302), never from a code table.
MEASURED_ROOTS: tuple[str, ...] = databento_futures.ROOTS


def tick_of(root: str) -> tuple[float | None, str | None]:
    """`(tick, None)` for a measured root, or `(None, reason)`. The tick is the master's tick size as a float.
    A master refusal gives its reason. A root that is not measured gives its own reason. Never a default."""
    from dataservices import instruments

    if root not in MEASURED_ROOTS:
        return None, "the contract has no declared tick"
    got = instruments.tick_size(root)
    if isinstance(got, instruments.Refusal):
        return None, f"the instrument master refuses {root} ({got.reason}): {got.detail}"
    return float(got), None


RULE = ("a level is adjusted when it differs by one tick or more from the same level computed on the "
        "as-traded prices")

_PRICES = ("open", "high", "low", "close")

Levels = Mapping[str, Any]


def is_adjusted_series(rows: list[dict] | None) -> bool:
    """Whether `rows` are the ratio back-adjusted series (each row names it in `_series`)."""
    return bool(rows) and all(
        isinstance(r, dict) and r.get("_series") == databento_futures.SERIES_ADJUSTED for r in rows)


def _factor(row: dict) -> float | None:
    f = row.get("_adjustment")
    return float(f) if isinstance(f, (int, float)) and math.isfinite(f) and f > 0 else None


def as_traded(rows: list[dict]) -> list[dict] | None:
    """Copies of adjusted `rows` at their as-traded prices: each price divided by the row's own factor.
    None when a row has no usable factor (the traded price is then not known)."""
    out = []
    for row in rows:
        f = _factor(row)
        if f is None:
            return None
        copy = dict(row)
        for key in _PRICES:
            v = row.get(key)
            if isinstance(v, (int, float)):
                copy[key] = v / f
        copy["_adjustment"] = 1.0
        out.append(copy)
    return out


def _numbers(value: Any) -> list[float] | None:
    """A level as a list of finite numbers: one number, or a list of them. None when it is not a level."""
    items = value if isinstance(value, (list, tuple)) else [value]
    out = []
    for v in items:
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
            return None
        out.append(float(v))
    return out


def _judge(a: Any, b: Any, tick: float | None, no_tick: str | None = None) -> dict:
    """The flag of one level from its two results. `adjusted` is True, False, or None (not measured)."""
    if a is None:
        return {"adjusted": None, "reason": "the reader gave no value for this level"}
    xs, ys = _numbers(a), _numbers(b)
    if xs is None:
        return {"adjusted": None, "reason": "the level is not a finite number"}
    if ys is None:
        return {"adjusted": None, "reason": "the level has no value on the as-traded prices"}
    if len(xs) != len(ys):
        return {"adjusted": True}                       # another count of levels is another result
    if not xs:
        return {"adjusted": None, "reason": "the reader gave no level in this list"}
    worst = max((abs(x - y) for x, y in zip(xs, ys, strict=True)), default=0.0)
    if worst == 0.0:
        return {"adjusted": False}
    if tick is None:
        return {"adjusted": None, "reason": f"the two results differ and {no_tick or 'the contract has no declared tick'}"}
    # A difference of exactly one tick is adjusted; the small allowance is for binary rounding only.
    return {"adjusted": bool(worst >= tick * (1 - 1e-9))}


def measure(symbol: str, rows: list[dict] | None,
            levels_of: Callable[[list[dict]], Levels | None]) -> dict | None:
    """`_measure`, and it never raises: the flag is a note on a read, so a failure here never fails the
    read. A failure answers the series with no level and a `reason`: "not measured", never an absent
    field (an absent field says "not the adjusted series")."""
    if not is_adjusted_series(rows):
        return None
    try:
        return _measure(symbol, rows, levels_of)
    except Exception as exc:  # noqa: BLE001 — by type only; the read it annotates stays as it is
        return {"series": databento_futures.SERIES_ADJUSTED, "rule": RULE, "levels": {},
                "reason": f"the level basis was not measured ({type(exc).__name__})"}


def _measure(symbol: str, rows: list[dict] | None,
             levels_of: Callable[[list[dict]], Levels | None]) -> dict | None:
    """The flag of each level of one read, or None when `rows` are not the adjusted series.

    `levels_of(rows)` runs the reader's own engine and returns its levels by name (a number, a list of
    numbers, or None). It is called on the served rows and, when a row is before the newest roll, on
    the as-traded rows. Returns:

        {"series", "rule", "tick", "bars", "adjusted_bars", "newest_roll",
         "levels": {name: {"adjusted": True | False | None[, "reason"]}}}

    `adjusted: None` is "not measured" with its reason. It is never False. `newest_roll` is the date of
    the first served bar of the newest contract, or None when every served bar is of that contract."""
    if not is_adjusted_series(rows):
        return None
    assert rows is not None
    ordered = sorted(rows, key=lambda r: str(r.get("date", "")))
    root = databento_futures.root_of(symbol)
    tick, no_tick = tick_of(root)
    moved = [r for r in ordered if _factor(r) != 1.0]
    newest = next((str(r.get("date"))[:10] for r in ordered if _factor(r) == 1.0), None) if moved else None
    served = dict(levels_of(ordered) or {})
    base = {"series": databento_futures.SERIES_ADJUSTED, "rule": RULE, "tick": tick,
            "bars": len(ordered), "adjusted_bars": len(moved), "newest_roll": newest}
    if tick is None and no_tick and "master" in no_tick:
        base["tick_reason"] = no_tick
    if not moved:
        # Every bar is of the newest contract: the two inputs are the same rows.
        return {**base, "levels": {name: _judge(v, v, tick, no_tick) for name, v in served.items()}}
    traded_rows = as_traded(ordered)
    traded: dict = {}
    failed = None
    if traded_rows is None:
        failed = "a served bar has no adjustment factor"
    else:
        try:
            traded = dict(levels_of(traded_rows) or {})
        except Exception as exc:  # noqa: BLE001 — a failed second run is "not measured", never a pass
            failed = f"the as-traded run failed ({type(exc).__name__})"
    if failed:
        return {**base, "levels": {name: {"adjusted": None, "reason": failed} for name in served}}
    return {**base, "levels": {name: _judge(v, traded.get(name), tick, no_tick) for name, v in served.items()}}


def bar_flag(symbol: str, row: dict) -> dict:
    """The flag of the prices of ONE served bar of the adjusted series (MAR-118, owner decision 2026-11-11).

    The two computations of the rule are the bar as served and the same bar at its as-traded prices (each
    price divided by the bar's own `_adjustment`). The bar's prices are `adjusted` when the two differ by one
    tick or more in any of open, high, low and close. Same answers as `_judge`: True, False, or None with a
    `reason` (not measured)."""
    traded = as_traded([row])
    tick, no_tick = tick_of(databento_futures.root_of(symbol))
    keys = [k for k in _PRICES if row.get(k) is not None]
    if not keys:
        return {"adjusted": None, "reason": "the bar has no price"}
    if traded is None:
        return {"adjusted": None, "reason": "the bar has no adjustment factor"}
    return _judge([row[k] for k in keys], [traded[0].get(k) for k in keys], tick, no_tick)
