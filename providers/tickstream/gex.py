"""TickStream `/v1/gex` answers → one checked dict. Pure: no I/O, no clock, no SDK (MAR-228).

`sdk_archive.gex` makes the request. This module only reads the body it returns.

Vendor facts (`tick-stream.xyz/docs/gex`, read in full 2026-11-20, 8,256 characters):
  * "GEX levels are context, not signals." The walls, the flip, `hvl` and `maxPain` are "in futures
    price". `netGexM` is "Net gamma exposure at spot in $M per 1% move".
  * "flipLevel ... null if the curve never crosses zero."
  * "Levels are computed on the deep ETF option surface (QQQ for NQ, SPY for ES, etc.) and mapped onto
    the future via the live price ratio".
  * "OCC publishes open interest once per day". The chains refresh "about every 30 s".

Box-measured 2026-11-19 20:39 UTC (live, GEX Full, NQ ES GC SI CL, all HTTP 200 in 0.18 to 0.38 s):
  * The body carries `etf`, `etfSpot`, `note` and `asOf` beside the documented keys. It has no
    `omitted` block and no `spotAgeSecs`.
  * `updated` and `asOf` were equal unix seconds, 0.3 to 0.9 s before the read ended. Whether `updated`
    is the chain's refresh time or the time of the computation is NOT measured. So a caller never
    treats it as proof that the chain is fresh.
  * `callWall` was null for NQ, ES and GC. `c1` to `c3` were null for SI. A null stays None here.

A field that is absent, null, not a number or not finite becomes None. It is never zero. A wrong type
adds a `bad_<field>` flag. An absent key adds a `missing_<field>` flag. The vendor's `note` is prose
and is not passed on.
"""
from __future__ import annotations

import math
import re
from typing import Any

#: Vendor key → our key, for every number at the top level.
_NUMBERS = {
    "spot": "spot", "ratio": "ratio", "etfSpot": "etf_spot", "netGexM": "net_gex_m", "dexM": "dex_m",
    "vannaK": "vanna_k", "charmM": "charm_m", "flipLevel": "flip_level", "callWall": "call_wall",
    "putWall": "put_wall", "hvl": "hvl", "maxPain": "max_pain", "expectedMove": "expected_move",
    "emUp": "em_up", "emDown": "em_down", "emPct": "em_pct", "emDte": "em_dte", "atmIv": "atm_iv",
    "pcRatio": "pc_ratio", "gexRatio": "gex_ratio", "spotAgeSecs": "spot_age_s",
}
_LEVEL_NUMBERS = {
    "strike": "strike", "level": "level", "gexM": "gex_m", "callGexM": "call_gex_m", "putGexM": "put_gex_m",
    "callOI": "call_oi", "putOI": "put_oi", "volume": "volume", "dexM": "dex_m", "vannaK": "vanna_k",
    "charmM": "charm_m",
}
_REGIMES = frozenset({"positive", "negative"})
_SIDES = frozenset({"call", "put"})
_ETF = re.compile(r"[A-Z]{1,6}")
#: Unix seconds stay below this. A larger value is milliseconds or worse.
_MAX_EPOCH_S = 10**11


def _number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    out = float(value)
    return out if math.isfinite(out) else None


def _epoch_s(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or not 0 < value < _MAX_EPOCH_S:
        return None
    return value


#: Top-level keys a live answer did not carry on the box (2026-11-19). Their absence is not flagged.
_LIVE_ABSENT = frozenset({"spotAgeSecs"})


def _numbers(raw: dict[str, Any], names: dict[str, str], flags: set[str], *, top: bool = False) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for vendor, ours in names.items():
        value = raw.get(vendor)
        out[ours] = _number(value)
        if value is not None and out[ours] is None:
            flags.add(f"bad_{ours}")
        elif top and vendor not in raw and vendor not in _LIVE_ABSENT:
            flags.add(f"missing_{ours}")       # absent is not the same as the documented null
    return out


def _rows(raw: object, names: dict[str, str], *, sided: bool, flags: set[str], what: str) -> list[dict[str, Any]]:
    """Rows of `raw` with a usable `level` and `gexM`. A row without them is dropped and flagged. An
    absent or null block is `[]` with the flag `missing_<what>`, so it is not read as a real empty list."""
    if raw is None:
        flags.add(f"missing_{what}")
        return []
    if not isinstance(raw, list):
        flags.add(f"bad_{what}")
        return []
    rows: list[dict[str, Any]] = []
    for item in raw:
        row_flags: set[str] = set()
        row = _numbers(item, names, row_flags) if isinstance(item, dict) else {}
        if row.get("level") is None or row.get("gex_m") is None:
            flags.add(f"dropped_{what}")
            continue
        if sided:
            side = item.get("side")
            row["side"] = side if side in _SIDES else None
        if row_flags:
            flags.add(f"bad_{what}_field")
        rows.append(row)
    return rows


def parse(body: object, root: str) -> dict[str, Any]:
    """`{"kind": "gex", ...}` or `{"kind": "unusable", "reason": <fixed text>}`. Never raises.

    The answer must name `root`, carry a positive finite `spot` and carry `updated` in unix seconds.
    Without them nothing is served."""
    if not isinstance(body, dict):
        return {"kind": "unusable", "reason": "the /gex answer is not an object"}
    if body.get("symbol") != root:
        return {"kind": "unusable", "reason": "the /gex answer names a different root"}
    updated = _epoch_s(body.get("updated"))
    if updated is None:
        return {"kind": "unusable", "reason": "the /gex answer has no usable updated time"}
    flags: set[str] = set()
    top = _numbers(body, _NUMBERS, flags, top=True)
    if top["spot"] is None or top["spot"] <= 0:
        return {"kind": "unusable", "reason": "the /gex answer has no usable spot"}
    regime = body.get("regime")
    if regime not in _REGIMES:
        if regime is not None:
            flags.add("bad_regime")
        regime = None
    etf = body.get("etf")
    as_of = _epoch_s(body.get("asOf"))
    if body.get("asOf") is not None and as_of is None:
        flags.add("bad_as_of")
    level_names = {"level": "level", "gexM": "gex_m"}
    return {
        "kind": "gex", "root": root, **top, "regime": regime,
        "etf": etf if isinstance(etf, str) and _ETF.fullmatch(etf) else None,
        "weight": body.get("weight") if body.get("weight") in ("oi", "vol") else None,
        "dte": body.get("dte") if body.get("dte") in ("all", "0", "1", 0, 1) else None,
        "call_levels": _rows(body.get("callLevels"), level_names, sided=False, flags=flags, what="call_levels"),
        "put_levels": _rows(body.get("putLevels"), level_names, sided=False, flags=flags, what="put_levels"),
        "blindspots": _rows(body.get("blindspots"), level_names, sided=True, flags=flags, what="blindspots"),
        "levels": _rows(body.get("levels"), _LEVEL_NUMBERS, sided=True, flags=flags, what="levels"),
        "updated_s": updated, "as_of_s": as_of,
        "omitted": body.get("omitted") is not None,
        "flags": sorted(flags),
    }
