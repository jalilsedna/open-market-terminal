"""Price the daily futures series Databento would serve — with METADATA only, before any purchase.

🔑 **WHY THIS EXISTS.** The owner asked (2026-11-10) what a daily contract-scale history of NQ, ES, GC, 6E
and 6B costs on Databento before paying for it. Databento bills historical data by uncompressed bytes
(`docs/api-historical/basics/metered-pricing`, read 2026-11-10): "You will only be billed for usage of
time series data. Access to metadata, symbology, and account management is free." Its blog
"Understanding exchange license fees" (read 2026-11-10) adds: "a license is not required for historical
data." So the whole answer is `Historical.metadata.get_cost` per planned request, plus the dataset's unit
prices — none of it billable. This module plans the requests and reads those numbers; it never calls
`timeseries.get_range`.

**What is priced.** For each root, three daily (`ohlcv-1d`) series on `GLBX.MDP3`:

* `<ROOT>.v.0` — the volume-rolled front month (`stype_in=continuous`), the roll rule the owner chose for
  TickStream (volume, 2026-11-10);
* `<ROOT>.c.0` — the calendar-rolled front month, what `providers/databento/client._resolve` sends today;
* `<ROOT>.FUT` — every contract of the root (`stype_in=parent`), the input of a roll-adjusted continuous
  series (MAR-153).

Two windows: the owner's `--years` back from today, and the dataset's full history from `DATASET_START`
(CME Globex MDP 3.0 on Databento begins 2010-06-06 per its dataset page, read 2026-11-10; the entitled
range is read from the key and caps the window). Whole UTC days, so `get_cost` is exact
("may over-report for ranges that are not multiples of 10 minutes").

**The tape quote (MAR-210 step 1).** `schema="trades"` prices the tick tape (every print with its aggressor
side) for the intraday backtest. Owner target (2026-11-16): 12 months of NQ `trades`, ES second. Only the
volume-rolled front month `.v.0` and only the `--years` window are planned. The owner's latitude is
`TRADES_LATITUDE_USD`: above it, the owner reads the quote and decides the purchase.
"""
from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any

DATASET = "GLBX.MDP3"
SCHEMA = "ohlcv-1d"
TRADES_SCHEMA = "trades"
SCHEMAS = (SCHEMA, TRADES_SCHEMA)
ROOTS = ("NQ", "ES", "GC", "6E", "6B")
TRADES_ROOTS = ("NQ", "ES")
TRADES_LATITUDE_USD = 5.0  # owner decision 2026-11-16 (MAR-210): above this, the owner decides
DATASET_START = "2010-06-06"
SERIES = (("volume_front", "{root}.v.0", "continuous"),
          ("calendar_front", "{root}.c.0", "continuous"),
          ("all_contracts", "{root}.FUT", "parent"))
METADATA_IS_FREE = ("Databento Historical API reference, 'Metered pricing' (read 2026-11-10): "
                    "'Access to metadata, symbology, and account management is free.'")
NO_HISTORICAL_LICENSE = ("Databento blog 'Understanding exchange license fees' (read 2026-11-10): "
                         "'a license is not required for historical data.'")


def request_plan(roots: tuple[str, ...] = ROOTS, *, years: int = 5, today: date | None = None,
                 schema: str = SCHEMA) -> list[dict]:
    """Every request to price: root × series × window, each a `get_cost` keyword set plus its labels.
    `end` is tomorrow (exclusive), so today's closed bar is inside the window. The `trades` schema plans
    the volume-rolled front month over the short window only."""
    if schema not in SCHEMAS:
        raise ValueError(f"schema must be one of {SCHEMAS}")
    tape = schema == TRADES_SCHEMA
    now = today or datetime.now(UTC).date()
    end = (now + timedelta(days=1)).isoformat()
    windows: tuple[tuple[str, str], ...] = ((f"{years}y", (now - timedelta(days=365 * years)).isoformat()),)
    if not tape:
        windows += (("full", DATASET_START),)
    out: list[dict] = []
    for root in roots:
        for label, pattern, stype in SERIES[:1] if tape else SERIES:
            for window, start in windows:
                out.append({"root": root, "series": label, "window": window,
                            "request": {"dataset": DATASET, "symbols": [pattern.format(root=root)],
                                        "schema": schema, "stype_in": stype, "start": start, "end": end}})
    return out


def _entitled_end(dataset_range: dict | None, schema: str) -> str | None:
    per_schema = (dataset_range or {}).get("schema") or {}
    entry = per_schema.get(schema)
    if isinstance(entry, dict) and entry.get("end"):
        return str(entry["end"])[:10]
    return str(dataset_range["end"])[:10] if (dataset_range or {}).get("end") else None


def _entitled_start(dataset_range: dict | None) -> str | None:
    return str(dataset_range["start"])[:10] if (dataset_range or {}).get("start") else None


def metadata_report(client: Any, plan: list[dict], *, schema: str = SCHEMA) -> dict:
    """Every FREE fact: the dataset listing, the key's entitled range, the dataset's unit prices in USD per
    GB, and per request the record count, billable bytes and USD cost. Makes no time-series request.
    Never raises: a client failure is recorded as `error` with the exception's type only."""
    report: dict = {"dataset": DATASET, "schema": schema, "planned": len(plan), "priced": [],
                    "totals_usd": {}, "unit_prices_usd_per_gb": None, "error": None,
                    "notes": [METADATA_IS_FREE, NO_HISTORICAL_LICENSE]}
    try:
        report["dataset_listed"] = DATASET in set(client.metadata.list_datasets())
        if not report["dataset_listed"]:
            return report
        report["schema_listed"] = schema in set(client.metadata.list_schemas(dataset=DATASET))
        if not report["schema_listed"]:
            return report
        dataset_range = client.metadata.get_dataset_range(dataset=DATASET)
        report["entitled_range"] = {"start": _entitled_start(dataset_range),
                                    "end": _entitled_end(dataset_range, schema)}
        report["unit_prices_usd_per_gb"] = _unit_prices(client.metadata.list_unit_prices(dataset=DATASET))
        totals: dict[str, float] = {}
        for item in plan:
            req = dict(item["request"])
            lo, hi = report["entitled_range"]["start"], report["entitled_range"]["end"]
            if lo and req["start"] < lo:
                req["start"] = lo
            if hi and req["end"] > hi:
                req["end"] = hi
            row = {k: item[k] for k in ("root", "series", "window")}
            row.update({"request": req, "window_capped": req != item["request"]})
            if req["start"] >= req["end"]:
                row["reason"] = "the entitled range does not reach this window"
                report["priced"].append(row)
                continue
            row["record_count"] = int(client.metadata.get_record_count(**req))
            row["billable_bytes"] = int(client.metadata.get_billable_size(**req))
            row["cost_usd"] = round(float(client.metadata.get_cost(**req)), 6)
            key = f"{item['series']}:{item['window']}"
            totals[key] = round(totals.get(key, 0.0) + row["cost_usd"], 6)
            report["priced"].append(row)
        report["totals_usd"] = totals
    except Exception as exc:  # noqa: BLE001 — recorded by type only: no key, no vendor text
        report["error"] = {"kind": type(exc).__name__}
    return report


def _unit_prices(listing: Any) -> dict[str, float] | None:
    """The historical unit prices of the dataset, schema → USD per GB, from `list_unit_prices`."""
    for entry in listing or []:
        if isinstance(entry, dict) and entry.get("mode") == "historical":
            prices = entry.get("unit_prices") or {}
            return {str(k): float(v) for k, v in prices.items()}
    return None
