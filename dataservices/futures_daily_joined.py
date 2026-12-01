"""The joined daily futures series: the stored Databento history, then the stored TickStream days (MAR-292).

Owner decisions 2026-11-26 (MAR-292): the daily futures series is the bought Databento history, and each new
CME day after it comes from TickStream (`futures_daily_tickstream`). The roll after the Databento history
is the TickStream declared roll, with its measured minute ratio. Until the point-in-time check of the verdict
passes, NOTHING in the verdict reads this module: `market.futures_history` still reads
`databento_futures.read_adjusted`. The backtest compares both.

What a row is:
  * Up to the newest served Databento day D0: the ratio back-adjusted Databento row
    (`databento_futures.read_adjusted`), its vendor day conditions and its measured Databento rolls.
  * After D0: one stored TickStream day a row (`_provider` `tickstream`, `_edge_gap` when the session edge
    had no stored minute, `_upstream_gap` when the archive refilled a span after a vendor loss event). Only
    days after D0 are taken, so no day has two sources.
  * The newest contract keeps its traded prices. At each change of contract after D0, every older row is
    multiplied by the stored TickStream roll ratio of that change (old contract → new contract). A change
    with no stored ratio ends the series there, as in `read_adjusted`: `rows` starts at that change and
    `unmeasured_roll` names it.
  * A contract that goes back to an older one, or a TickStream day before D0, is never served.
  * The staleness limit of `read_adjusted` (`MAX_LAG_TRADING_DAYS`) applies to the newest row of the
    WHOLE joined series.
"""
from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from dataservices import databento_futures as dbf
from dataservices import futures_daily_tickstream as fdt
from dataservices import tickstream_daily as tsd

SERIES = "ratio_back_adjusted_databento_then_tickstream"
PROVIDER_TS = fdt.SOURCE


def _ts_row(day: dict[str, Any]) -> dict[str, Any]:
    row = {"date": day["day"], "open": day["open"], "high": day["high"], "low": day["low"],
           "close": day["close"], "volume": day["volume"], "contract": day["contract"],
           "_provider": PROVIDER_TS, "_status": day["status"]}
    if day["edge_open_min"] or day["edge_close_min"]:
        row["_edge_gap"] = {"open_min": day["edge_open_min"], "close_min": day["edge_close_min"]}
    if day.get("upstream_gap_spans"):
        row["_upstream_gap"] = {"spans": day["upstream_gap_spans"]}
    if day.get("repaired_spans"):
        row["_repaired"] = {"spans": day["repaired_spans"]}
    if day.get("no_trade_spans"):
        row["_no_trade_spans"] = {"spans": day["no_trade_spans"]}
    if day.get("unproven_spans"):
        row["_unproven_spans"] = {"spans": day["unproven_spans"], "bound": tsd.UNPROVEN_SPANS_MAX}
    return row


def join_rows(history: list[dict[str, Any]], tail: list[dict[str, Any]],
              ratios: dict[tuple[str, str], float], *,
              history_contract: str | None = None) -> tuple[list[dict[str, Any]], str | None]:
    """The joined rows and the first unmeasured roll day (or None). Pure. `history` is the adjusted
    Databento rows, `tail` the TickStream rows after its last day (oldest first, unadjusted), `ratios` the
    measured TickStream roll ratio per (old contract, new contract). `history_contract` is the contract that
    the history prices are scaled to: the newest Databento contract, which is the last history row's when the
    history is whole (the default). The point-in-time check passes it for a cut history."""
    tail = [dict(r) for r in tail]
    factor, unmeasured, seen = 1.0, None, set()
    for i in range(len(tail) - 1, -1, -1):
        row = tail[i]
        row.update({k: row[k] * factor for k in ("open", "high", "low", "close")})
        row["_adjustment"] = factor
        seen.add(row["contract"])
        ref = history_contract or (history[-1]["contract"] if history else row["contract"])
        before = tail[i - 1]["contract"] if i else ref
        if before != row["contract"]:
            ratio = ratios.get((before, row["contract"]))
            if ratio is None or before in seen:
                unmeasured = row["date"]
                break
            row["_roll_seam"] = True
            factor *= ratio
    if unmeasured:
        return [r for r in tail if r["date"] >= unmeasured], unmeasured
    scaled = []
    for r in history:
        s = dict(r)
        s.update({k: r[k] * factor for k in ("open", "high", "low", "close")})
        s["_adjustment"] = r.get("_adjustment", 1.0) * factor
        scaled.append(s)
    return scaled + tail, None


def read_joined(root: str, first: date, last: date, *, now_s: int | None = None,
                path: Path | None = None) -> dict[str, Any]:
    """The joined series of `root` for `first..last`, oldest first (module docstring). Never raises for a
    store fault: `ok: False` and its reason."""
    base: dict[str, Any] = {"root": root, "rows": [], "series": SERIES, "close_basis": dbf.CLOSE_BASIS}
    now = int(datetime.now(UTC).timestamp()) if now_s is None else now_s
    db = dbf.read_adjusted(root, date.min, date.max, now_s=now, path=path, stale_check=False)
    if not db["ok"]:
        return {**base, "ok": False, "reason": db.get("reason")}
    history = db["rows"]
    d0 = history[-1]["date"]
    try:
        ts_days = [d for d in fdt.read_days(root, path=path) if d["day"] > d0]
        ratios = {(r["old_contract"], r["new_contract"]): r["ratio"] for r in fdt.read_rolls(root, path=path)}
    except Exception as exc:  # noqa: BLE001 — a store fault: its type only
        return {**base, "ok": False, "reason": f"the TickStream daily store read failed ({type(exc).__name__})"}
    tail = [_ts_row(d) for d in ts_days]
    rows, unmeasured = join_rows(history, tail, ratios)
    newest = dbf._newest_closed_days(now, dbf.MAX_LAG_TRADING_DAYS)
    if not rows or len(newest) < dbf.MAX_LAG_TRADING_DAYS or rows[-1]["date"] < newest[-1]:
        newest_day = rows[-1]["date"] if rows else None
        return {**base, "ok": False,
                "reason": (f"the joined series' newest day is {newest_day}, older than the "
                           f"{dbf.MAX_LAG_TRADING_DAYS} newest closed CME trading days: it is stale")}
    served = [r for r in rows if first.isoformat() <= r["date"] <= last.isoformat()]
    out = {**base, "ok": bool(served), "rows": served, "databento_through": d0,
           "tickstream_days": len(tail)}
    if unmeasured:
        out["unmeasured_roll"] = unmeasured
    if not served:
        out["reason"] = f"no joined day of {root} in the range"
    return out
