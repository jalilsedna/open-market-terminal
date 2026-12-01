"""COT / Positioning — weekly CFTC data for tracked futures with a cot_code.

Only instruments in the registry that carry `meta.cot_code` appear in the
dashboard. Use `cot_search` to discover codes when adding new contracts.
"""

from __future__ import annotations

from typing import Any

from dataservices import cot
from services import degrade
from services import instruments as reg
from services.degrade import UserFacingError

NC_LONG = "non_commercial_positions_long_all"
NC_SHORT = "non_commercial_positions_short_all"
C_LONG = "commercial_positions_long_all"
C_SHORT = "commercial_positions_short_all"
NR_LONG = "non_reportable_positions_long_all"
NR_SHORT = "non_reportable_positions_short_all"
OPEN_INTEREST = "open_interest_all"

WEEKS_1Y = 52
WEEKS_3Y = 156


class NoCotRows(UserFacingError):
    """CFTC answered, but with no weekly report for this contract.

    A provider answer, not a bad request: the router must render it as a degraded envelope,
    never as HTTP 400. It subclasses `ValueError` so every existing `except ValueError` /
    `except Exception` caller (decision_brief's `grab`, `analysis`, the MCP `_safe`) keeps
    catching it unchanged."""


def _num(value: Any) -> float | None:
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _net(row: dict, long_key: str, short_key: str) -> float | None:
    long_, short_ = _num(row.get(long_key)), _num(row.get(short_key))
    if long_ is None or short_ is None:
        return None
    return long_ - short_


def _range_stats(series: list[float], current: float) -> dict | None:
    if not series:
        return None
    lo, hi = min(series), max(series)
    pct = round((current - lo) / (hi - lo) * 100, 1) if hi != lo else None
    return {"min": round(lo), "max": round(hi), "percentile_in_range": pct, "weeks": len(series)}


def _trend_label(net_series: list[float]) -> str | None:
    """A one-phrase read of where large-spec net positioning has gone over the window.

    Pure and deterministic — it summarizes the series already computed above, reaches no new
    data, and takes no view on price. `None` when there is not enough history to say anything,
    because a made-up "flat" would be a fake reading (this repo's degradation rule: a missing
    read produces NO signal, never a confident-looking default).

    The "flat" band is relative to the series' own scale rather than an absolute contract count,
    since net positioning in Gold and in EUR differ by orders of magnitude.
    """
    if len(net_series) < 2:
        return None
    first, last = net_series[0], net_series[-1]
    delta = last - first
    scale = max((abs(v) for v in net_series), default=0.0)
    if scale <= 0 or abs(delta) < 0.10 * scale:
        return "specs net flat"
    return "specs net rising" if delta > 0 else "specs net falling"


def summarize(records: list[dict], trend_weeks: int = 12) -> dict:
    rows = [r for r in records if r.get("date")]
    if not rows:
        raise NoCotRows("no COT rows returned")

    latest = rows[-1]
    nc_net_series = [n for r in rows if (n := _net(r, NC_LONG, NC_SHORT)) is not None]
    c_net_series = [n for r in rows if (n := _net(r, C_LONG, C_SHORT)) is not None]

    nc_net = _net(latest, NC_LONG, NC_SHORT)
    c_net = _net(latest, C_LONG, C_SHORT)
    nr_net = _net(latest, NR_LONG, NR_SHORT)
    prev_nc_net = nc_net_series[-2] if len(nc_net_series) >= 2 else None
    prev_c_net = c_net_series[-2] if len(c_net_series) >= 2 else None

    trend = [
        {"date": str(r.get("date"))[:10], "non_commercial_net": _net(r, NC_LONG, NC_SHORT),
         "commercial_net": _net(r, C_LONG, C_SHORT)}
        for r in rows[-trend_weeks:]
    ]

    # 🔴 `trend` IS A SERIES, AND THREE CONSUMERS WERE WRITTEN EXPECTING A LABEL. Found by the
    # page sweep 2026-08-18, visible in Decide·Decision Brief on EURUSD: the panel rendered
    # `[object Object], [object Object], …` (an array coerced to a string) and the headline
    # sentence carried the raw Python repr of twelve dicts. `opportunity._positioning_vote` has a
    # third instance — an `isinstance(trend, str)` branch that can never fire.
    #
    # The series stays exactly as it is (it is the real data, and removing it would break any
    # caller charting it). This adds the SCALAR those consumers actually wanted, computed once
    # here so web / REST / MCP cannot disagree about it.
    trend_label = _trend_label(nc_net_series[-trend_weeks:])

    return {
        "contract": latest.get("market_and_exchange_names"),
        "report_date": str(latest.get("date"))[:10],
        "open_interest": _num(latest.get(OPEN_INTEREST)),
        "history_weeks": len(rows),
        "non_commercial": {
            "long": _num(latest.get(NC_LONG)),
            "short": _num(latest.get(NC_SHORT)),
            "net": nc_net,
            "net_change_1w": (nc_net - prev_nc_net) if (nc_net is not None and prev_nc_net is not None) else None,
            "range_1y": _range_stats(nc_net_series[-WEEKS_1Y:], nc_net) if nc_net is not None else None,
            "range_3y": _range_stats(nc_net_series[-WEEKS_3Y:], nc_net) if nc_net is not None else None,
        },
        "commercial": {
            "long": _num(latest.get(C_LONG)),
            "short": _num(latest.get(C_SHORT)),
            "net": c_net,
            "net_change_1w": (c_net - prev_c_net) if (c_net is not None and prev_c_net is not None) else None,
            "range_1y": _range_stats(c_net_series[-WEEKS_1Y:], c_net) if c_net is not None else None,
            "range_3y": _range_stats(c_net_series[-WEEKS_3Y:], c_net) if c_net is not None else None,
        },
        "non_reportable_net": nr_net,
        "trend": trend,
        "trend_label": trend_label,
        "trend_weeks": min(trend_weeks, len(rows)),
    }


def positioning(*, instrument: str | None = None, code: str | None = None,
                owner: str | None = None) -> dict:
    """Summary for one contract by registry id/code or raw CFTC code.

    🔴 **`owner` SCOPES THE `instrument=` RESOLUTION, NOT THE DATA** — the contract
    `services/volatility.py:volatility` has carried since 2026-08-20. CFTC positioning is public;
    which instruments someone tracks is not (`docs/permissions.md`). Resolving with the default
    UNION let any caller learn whether ANOTHER tenant tracks a symbol (answer vs "unknown
    instrument") and read that tenant's `cot_code` meta (owner decision D3, 2026-09-28).
      * a user-facing read passes its principal's `owner`;
      * a caller that already holds the instrument passes `code=inst.cot_code` and never resolves;
      * `code=` alone needs no owner — a raw CFTC code names no one's registry.
    `owner=None` with `instrument=` is refused rather than silently widened to the union."""
    if instrument:
        if owner is None:
            raise ValueError("resolving an instrument needs the caller's owner — pass owner=, "
                             "or code= for a raw CFTC code")
        inst = reg.resolve(instrument, owner=owner)
        resolved = inst.cot_code
        if not resolved:
            raise UserFacingError(f"{inst.label} has no cot_code — set meta when adding or use cot_search")
    elif code:
        resolved = code
    else:
        raise UserFacingError("provide either instrument or code")

    try:
        summary = summarize(cot.cot_history(resolved))
    except NoCotRows:
        raise NoCotRows(f"CFTC returned no weekly reports for contract code {resolved}") from None
    summary["cot_code"] = resolved
    return summary


def _one(inst: reg.TrackedInstrument) -> tuple[str, dict]:
    resolved = inst.cot_code
    if not resolved:
        return inst.id, {
            "ok": False,
            "name": inst.label,
            "error": "no cot_code metadata — use cot_search to find the CFTC code",
        }
    try:
        return inst.id, {"ok": True, "name": inst.label, "code": inst.code, **positioning(code=resolved)}
    except Exception as exc:  # noqa: BLE001
        return inst.id, {
            "ok": False,
            "name": inst.label,
            "cot_code": resolved,
            "error": degrade.reason(exc),
        }


def dashboard(*, owner: str) -> dict:
    """COT for all tracked futures that have a cot_code (sequential — CFTC rate limits)."""
    futures = [i for i in reg.list_all(owner=owner)
               if i.asset == "futures" and i.cot_code]
    if not futures:
        return {}
    return dict(_one(inst) for inst in futures)


def search(query: str) -> list[dict]:
    return cot.cot_search(query)
