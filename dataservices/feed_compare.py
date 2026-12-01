"""Compare the stored TickStream 1-minute bars with Databento `ohlcv-1m` of the same contract (owner decision
2026-11-16: measure the TickStream data against the exchange data before a change of live vendor).

What is compared:
  * **TickStream:** the bars of `dataservices/tickstream_bars.py`, read through `read_snapshot` (read only,
    never created). Each bar is labelled with the status of the span that holds it: `verified` (live and
    REST agreed) or `rest_only` (REST alone). The two are counted apart and never joined.
  * **Databento:** `ohlcv-1m` of `GLBX.MDP3` for the WHOLE window, one request for each contract that the
    stored bars name. A TickStream code with a two-digit year (`NQZ26`) becomes the CME code `NQZ6`.

What is measured, for each root and each span status:
  * `minutes_both`: minutes with a bar from both sources.
  * `only_tickstream`: a TickStream bar with no Databento bar.
  * `only_databento`: a Databento bar in a span of that status with no TickStream bar.
  * `price_mismatch`: minutes in both whose open, high, low or close differ.
  * `volume_mismatch`, `volume_tickstream`, `volume_databento`: the volumes.

And for each root:
  * `databento_not_covered`: distinct minutes of the window with a Databento bar of a requested contract
    and no `verified` or `rest_only` span. This is the coverage of the TickStream store in the window.
  * `tickstream_unspanned`: TickStream bars in no `verified` or `rest_only` span of their contract.
  * A Databento bar in a span of another contract (the old contract after a roll) is not compared.

A span names its contract. A Databento minute is compared only in a span of its own contract. When spans
overlap, the shortest span that holds a minute gives its status.

What is not measured: delay, book depth, and the trade-by-trade tape. A minute boundary comes from each
vendor's own trade time. A clock offset is expected to show as a mismatch in two adjacent minutes. This is
not measured. Databento's bar volume and TickStream's may not count the same trades (spread legs). This
is not verified: a difference is reported, not judged.

A Databento request is billed. `plan` prices every request with free metadata and names each date whose
vendor condition is not `available` (free). `apply` buys only when the summed price is a number at or
below the caller's `max_usd`.

Layering: `dataservices/` → `providers/databento` and `dataservices/tickstream_bars`. The one caller is the
operator CLI `scripts/tickstream_databento_compare.py`.
"""
from __future__ import annotations

import math
from bisect import bisect_right
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from dataservices import tickstream_bars as tsb
from marketdata.contract_identity import split_contract_code
from providers.databento import futures_history as fh

# A repaired span is not compared: its bars come from Databento trades, so it would compare Databento with itself.
STATUSES = ("verified", "rest_only")
#: Two prices are equal when they differ by at most this share of the price. Databento's frame gives
#: floats and TickStream stores decimals: the bound only absorbs the float conversion.
PRICE_REL_TOL = 1e-9
#: How many mismatched minutes the answer lists as examples, for each root and status.
MAX_EXAMPLES = 5
#: Below this many shared minutes a result is thin (`_THIN_N` of the signal engine): not a finding.
THIN_N = 10


def client() -> Any:
    """The Databento client (`DATABENTO_API_KEY`). Raises `RuntimeError` without the key."""
    return fh.historical_client()


def databento_code(code: object) -> str | None:
    """The CME raw symbol of a TickStream contract code: `NQZ26` → `NQZ6`, `6EZ6` → `6EZ6`. None when the
    code is not a contract code."""
    parts = split_contract_code(code)
    if parts is None:
        return None
    root, letter, year = parts
    return f"{root}{letter}{year[-1]}"


def _iso(ts_s: int) -> str:
    return datetime.fromtimestamp(ts_s, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _ts(iso: str) -> int:
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp())


def read_tickstream(path: Path | str, root: str, start_s: int, end_s: int) -> dict[str, Any] | None:
    """The stored bars and spans of one root in `[start_s, end_s)`, read only. None when the store file does
    not exist."""
    with tsb.read_snapshot(path) as store:
        if store is None:
            return None
        return {"bars": store.bars(root, start_s, end_s), "spans": store.spans(root, start_s, end_s)}


def contracts(bars: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """The contracts of the bars, in order of first bar: `{contract, databento, bars}`. A contract with no
    CME code has `databento` None."""
    out: dict[str, dict[str, Any]] = {}
    for b in sorted(bars, key=lambda r: r["start_s"]):
        item = out.setdefault(b["contract"], {"contract": b["contract"], "databento": databento_code(b["contract"]),
                                              "bars": 0})
        item["bars"] += 1
    return list(out.values())


def span_of(spans: list[dict[str, Any]]) -> Callable[[int], dict[str, Any] | None]:
    """A function from a minute start to the span that holds it, or None. A live span is 5 minutes long,
    and a `rest_only` span of the archive import can be a whole day. When spans overlap, the shortest one
    that holds the minute wins."""
    ordered = sorted(spans, key=lambda s: s["start_s"])
    starts = [s["start_s"] for s in ordered]
    longest = max((s["end_s"] - s["start_s"] for s in ordered), default=0)

    def find(ts_s: int) -> dict[str, Any] | None:
        best = None
        j = bisect_right(starts, ts_s) - 1
        while j >= 0 and ordered[j]["start_s"] > ts_s - longest:
            s = ordered[j]
            if ts_s < s["end_s"] and (best is None or s["end_s"] - s["start_s"] < best["end_s"] - best["start_s"]):
                best = s
            j -= 1
        return best
    return find


def _same(a: Decimal, b: float) -> bool:
    x = float(a)
    return abs(x - b) <= PRICE_REL_TOL * max(1.0, abs(x), abs(b))


def _empty() -> dict[str, Any]:
    return {"minutes_both": 0, "only_tickstream": 0, "only_databento": 0, "price_mismatch": 0,
            "volume_mismatch": 0, "volume_tickstream": Decimal(0), "volume_databento": 0.0, "examples": []}


def compare(ts_bars: list[dict[str, Any]], db_rows: list[dict[str, Any]], spans: list[dict[str, Any]],
            start_s: int, end_s: int) -> dict[str, Any]:
    """Compare one root, minute by minute and contract by contract. Pure: no vendor call, no file.

    Each Databento row carries `contract`, the TickStream code it was requested for. A row or a bar outside
    `[start_s, end_s)` is ignored."""
    find = span_of(spans)
    ts = {(b["start_s"], b["contract"]): b for b in ts_bars if start_s <= b["start_s"] < end_s}
    db = {(r["ts_s"], r["contract"]): r for r in db_rows if start_s <= r["ts_s"] < end_s}
    out = {s: _empty() for s in STATUSES}
    not_covered: set[int] = set()
    unspanned = 0
    for minute, contract in sorted(set(ts) | set(db)):
        a, b = ts.get((minute, contract)), db.get((minute, contract))
        span = find(minute)
        status = span["status"] if span else None
        if status not in out:
            unspanned += a is not None
            if b is not None:
                not_covered.add(minute)
            continue
        if span.get("contract") not in (None, contract):
            unspanned += a is not None   # a bar of another contract than its span; a Databento row is skipped
            continue
        acc = out[status]
        if a is None:
            acc["only_databento"] += 1
            problem = "only_databento"
        elif b is None:
            acc["only_tickstream"] += 1
            problem = "only_tickstream"
        else:
            acc["minutes_both"] += 1
            acc["volume_tickstream"] += a["volume"]
            acc["volume_databento"] += b["volume"]
            prices = [k for k in ("open", "high", "low", "close") if not _same(a[k], b[k])]
            volume = float(a["volume"]) != b["volume"]
            acc["price_mismatch"] += bool(prices)
            acc["volume_mismatch"] += volume
            problem = ",".join(prices + (["volume"] if volume else [])) or None
        if problem and len(acc["examples"]) < MAX_EXAMPLES:
            acc["examples"].append({"minute": _iso(minute), "contract": contract, "differs": problem,
                                    "tickstream": _bar_view(a), "databento": _bar_view(b)})
    for acc in out.values():
        acc["volume_tickstream"] = str(acc["volume_tickstream"])
        acc["thin"] = acc["minutes_both"] < THIN_N
    span_counts: dict[str, int] = {}
    for s in spans:
        span_counts[s["status"]] = span_counts.get(s["status"], 0) + 1
    return {"by_status": out, "databento_not_covered": len(not_covered), "tickstream_unspanned": unspanned,
            "spans": span_counts}


def _bar_view(bar: dict[str, Any] | None) -> dict[str, str] | None:
    if bar is None:
        return None
    return {k: str(bar[k]) for k in ("open", "high", "low", "close", "volume")}


def plan(client: Any, path: Path | str, roots: tuple[str, ...], start_s: int, end_s: int) -> dict[str, Any]:
    """One request for each contract of each root over the whole window, priced with free metadata. `end_s`
    is cut to the end of the vendor's `ohlcv-1m` data. A contract with no CME code is named and not
    requested."""
    end_s = min(end_s, fh.data_end_s(client, fh.MINUTE_SCHEMA))
    out: dict[str, Any] = {"start": _iso(start_s), "end": _iso(end_s), "roots": [], "total_usd": 0.0}
    if end_s <= start_s:
        return {**out, "refused": "the window ends before it starts (the vendor's data ends earlier)"}
    for root in roots:
        held = read_tickstream(path, root, start_s, end_s)
        if held is None:
            return {**out, "refused": "the TickStream bar store does not exist"}
        item: dict[str, Any] = {"root": root, "tickstream_bars": len(held["bars"]), "requests": [],
                                "unmapped": []}
        for c in contracts(held["bars"]):
            if c["databento"] is None:
                item["unmapped"].append({"contract": c["contract"], "bars": c["bars"]})
                continue
            req = fh.minute_request(c["databento"], out["start"], out["end"])
            usd = fh.cost_usd(client, req)
            item["requests"].append({**c, "request": req, "usd": usd})
            out["total_usd"] += usd
        out["roots"].append(item)
    out["not_available_dates"] = _not_available(client, out["start"][:10], out["end"][:10])
    return out


def apply(client: Any, path: Path | str, the_plan: dict[str, Any], max_usd: float) -> dict[str, Any]:
    """Buy the planned requests and compare. Refuses, with no purchase, when the plan was refused, or its
    total is not a number at or below `max_usd`."""
    if the_plan.get("refused"):
        return {"refused": the_plan["refused"]}
    total = the_plan["total_usd"]
    if not (isinstance(max_usd, int | float) and math.isfinite(total) and total <= max_usd):
        return {"refused": f"the plan costs {total:.4f} USD: not a number, or above --max-usd {max_usd}"}
    start_s, end_s = _ts(the_plan["start"]), _ts(the_plan["end"])
    results = []
    for item in the_plan["roots"]:
        held = read_tickstream(path, item["root"], start_s, end_s) or {"bars": [], "spans": []}
        rows: list[dict[str, Any]] = []
        for req in item["requests"]:
            rows += [{**r, "contract": req["contract"]}
                     for r in fh.hourly_rows(fh.hourly_frame(client, req["request"]))]
        results.append({"root": item["root"], "unmapped": item["unmapped"],
                        **compare(held["bars"], rows, held["spans"], start_s, end_s)})
    return {"roots": results}


def _not_available(client: Any, first_day: str, last_day: str) -> list[dict[str, Any]] | str:
    """The dates of the window whose vendor condition is not `available` (free). A failed read is named by
    its type."""
    try:
        conditions = fh.dataset_conditions(client, first_day)
    except Exception as exc:  # noqa: BLE001 — by type only: no key, no vendor text
        return f"not read ({type(exc).__name__})"
    return [c for c in conditions if first_day <= c["date"] <= last_day and c["condition"] != "available"]
