"""The continuous futures series on read, and its diff with the CME-day series (MAR-302 design 6.4, C2, D4).

`continuous(root, adjust)` reads the UTC-day rows per contract (`futures_hourly.read_contract_days`) and the
Databento `v.0` roll events (`roll_events.events`).

* One row per UTC day: the row of the contract in force at the end of that day (C2). A day with no row of
  that contract has no row. Missing is not zero.
* `adjust` is `none` (the raw front series), `ratio` or `difference`. Each roll's ratio or difference comes
  from the measured closes in `futures_daily_rolls` (the last hour both contracts traded). The newest contract
  keeps its prices. A roll with no measured closes ends the adjusted series: no row before it is served, and
  `starts_after` names it.
* `difference` is labelled and is not a verdict input (D4). No verdict reader calls this module yet: the
  verdict path stays `databento_futures.read_adjusted` until the section 8 backtest.

`diff(root)` compares the `ratio` series with `read_adjusted` by day. It is a report for the owner (C5).
"""
from __future__ import annotations

import math
import sqlite3
import statistics
from contextlib import closing
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from dataservices import databento_futures as dbf
from dataservices import futures_hourly as fhr
from dataservices import roll_events
from marketdata import rolls as mrolls

ADJUSTS = ("none", "ratio", "difference")
_LABELS = {
    "none": "raw front contract, UTC day",
    "ratio": "ratio back-adjusted, UTC day (the verdict path stays read_adjusted until design section 8)",
    "difference": "difference back-adjusted, UTC day, not a verdict input (design D4)",
}


def _measured(path: Path, root: str) -> tuple[dict[tuple, tuple], dict[str, tuple]]:
    """The measured roll closes keyed as `read_adjusted` keys them, `(day, from, to, overlap_day)`, and the
    current overlap day of each roll from the stored CME-day series (`databento_futures.roll_overlaps`). A
    ratio measured on an overlap day that is no longer current is not used, the same rule as `read_adjusted`."""
    if not path.exists():
        return {}, {}
    with closing(dbf._connect_ro(path)) as conn:
        try:
            ratios = {(d, a, b, o): (fa, fb) for d, a, b, o, fa, fb in conn.execute(
                "SELECT day, from_contract, to_contract, overlap_day, from_close, to_close FROM futures_daily_rolls "
                "WHERE root=?", (root,))}
            days = conn.execute("SELECT day, contract FROM futures_daily WHERE root=? ORDER BY day", (root,)).fetchall()
            conditions = dict(conn.execute("SELECT day, condition FROM futures_daily_condition"))
        except sqlite3.OperationalError:
            return {}, {}
    return ratios, dbf.roll_overlaps([(d, c) for d, c in days], conditions)


def continuous(root: str, adjust: str = "ratio", *, path: Path | None = None,
               roll_path: Path | None = None) -> dict[str, Any]:
    """The continuous series of `root` (module docstring). Raises `ValueError` for an unknown `adjust`."""
    if adjust not in ADJUSTS:
        raise ValueError(f"adjust is one of {', '.join(ADJUSTS)}")
    p = Path(path) if path is not None else dbf.default_path()
    base: dict[str, Any] = {"root": root, "adjust": adjust, "day_rule": fhr.DAY_RULE, "label": _LABELS[adjust],
                            "rows": [], "starts_after": None}
    events = roll_events.events(root, "databento", path=roll_path)
    if not isinstance(events, list) or not events:
        return {**base, "ok": False, "reason": "no_roll_events"}
    starts = [datetime.fromisoformat(e["effective_at"]) for e in events]
    by_day: dict[str, dict[str, dict]] = {}
    for r in fhr.read_contract_days(root, path=p):
        by_day.setdefault(r["day"], {})[r["contract"]] = r
    picked: list[tuple[int, dict]] = []  # (segment, row): segment k is after the k-th roll
    for day in sorted(by_day):
        end = datetime.fromisoformat(f"{(date.fromisoformat(day) + timedelta(days=1)).isoformat()}T00:00:00+00:00")
        seg = sum(1 for s in starts if s < end)
        contract = events[seg - 1]["to_contract"] if seg else events[0]["from_contract"]
        row = by_day[day].get(contract)
        if row is not None:
            picked.append((seg, row))
    factor = {len(events): 1.0}
    offset = {len(events): 0.0}
    first_seg = 0
    if adjust != "none":
        ratios, overlaps = _measured(p, root)
        for k in range(len(events), 0, -1):
            ev = events[k - 1]
            day = mrolls.roll_day(ev["effective_at"]).isoformat()
            current = overlaps.get(day)
            key = (day, ev["from_contract"], ev["to_contract"], current[2] if current else None)
            a, b = ratios.get(key, (None, None))
            if not (a and b and math.isfinite(a) and math.isfinite(b) and a > 0 and b > 0):
                first_seg = k
                base["starts_after"] = {"from_contract": ev["from_contract"], "to_contract": ev["to_contract"],
                                        "reason": "roll_not_measured"}
                break
            factor[k - 1] = factor[k] * (b / a)
            offset[k - 1] = offset[k] + (b - a)
    rows = []
    for seg, r in picked:
        if seg < first_seg:
            continue
        out = {k: r[k] for k in ("day", "contract", "open", "high", "low", "close", "volume", "hours", "condition")}
        if adjust == "ratio":
            for k in ("open", "high", "low", "close"):
                out[k] = r[k] * factor[seg]
        elif adjust == "difference":
            for k in ("open", "high", "low", "close"):
                out[k] = r[k] + offset[seg]
        rows.append(out)
    return {**base, "ok": True, "rows": rows}


_MEASURES = ("the ratio UTC-day close against the CME-day close of read_adjusted on the same date label. The two "
             "closes are at different times (23:00Z bar against about 21:00Z), and on the day before a roll they "
             "come from different contracts. A difference is the day-boundary effect for the section 8 backtest, "
             "not an error. read_adjusted omits days that are not available, so those fall into only_utc_day.")


def diff(root: str, *, path: Path | None = None, roll_path: Path | None = None) -> dict[str, Any]:
    """The `ratio` UTC-day series against `read_adjusted` (CME day): days in one only, and the close
    difference in percent on the days in both."""
    utc = continuous(root, "ratio", path=path, roll_path=roll_path)
    cme = dbf.read_adjusted(root, date.min, date.max, path=path, stale_check=False)
    if not utc.get("ok") or not cme.get("ok"):
        return {"root": root, "ok": False, "reason": utc.get("reason") or cme.get("reason")}
    u = {r["day"]: r["close"] for r in utc["rows"]}
    c = {r["date"]: r["close"] for r in cme["rows"]}
    both = sorted(set(u) & set(c))
    pct = [abs(u[d] / c[d] - 1) * 100 for d in both if c[d]]
    return {"root": root, "ok": True, "measures": _MEASURES, "compared": len(both), "only_utc_day": sorted(set(u) - set(c)),
            "only_cme_day": sorted(set(c) - set(u)), "starts_after": utc["starts_after"],
            "max_abs_close_diff_pct": max(pct) if pct else None,
            "median_abs_close_diff_pct": statistics.median(pct) if pct else None}
