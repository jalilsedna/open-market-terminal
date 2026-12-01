"""Price, then bound, the VX curve's Databento `XCBF.PITCH` read — before any billable retrieval.

🔑 **WHY THIS EXISTS.** Switching `vx_curve_source` to `databento` makes the product send the two requests in
`vx_curve.request_plan`. Nothing in this repository has measured whether the account may read that dataset,
how many records the requests return, or what they cost. This module answers those questions with
Databento's METADATA endpoints and stops before a single billable byte unless the operator has named a
dollar ceiling the priced requests fit under.

**What is free and what is not — from Databento's Historical API reference ("Metered pricing", read
2026-09-18):** "You will only be billed for usage of time series data. Access to metadata, symbology, and
account management is free. The `Historical.metadata.get_cost` method can be used to determine cost before
you request any data." `get_cost` "may not be accurate for time ranges that are not discrete multiples of 10
minutes, potentially over-reporting"; "the definition schema is only accurate for discrete multiples of 24
hours" — `request_plan` uses whole UTC days. "The amount billed will be based on the actual amount of bytes
sent", and "duplicate streaming requests will incur repeated charges".

**A request count is not a money cap.** `databento_max_pulls_per_day` counts pulls; it does not know what a
pull costs. The monetary control Databento documents is the portal's historical MONTHLY LIMIT (Billing →
usage-based access): "Databento will block further historical data requests once your monthly usage exceeds
your limit", it "can't be adjusted via API", and with no limit set the account is "Unlimited". It blocks
AFTER usage exceeds the limit, so one request can overshoot it — the per-run ceiling here is the bound
checked BEFORE a request.

**Stop conditions, in order** (`decide`): a metadata call failed (a 403 here is the entitlement answer) · the
dataset or a schema is not listed for this key · the entitled range does not reach the window · a cost could
not be priced · no ceiling was given · the priced total exceeds the ceiling. Only when none holds is
`retrieve` permitted, and it sends exactly the priced requests — never the adapter's retry-with-a-capped-end,
which would be a request nobody priced.
"""
from __future__ import annotations

from collections import Counter
from datetime import UTC, date, datetime
from typing import Any

from providers.databento import vx_curve

#: The documented statement this module's "free" claim rests on (quoted, with where it was read).
METADATA_IS_FREE = ("Databento Historical API reference, 'Metered pricing' (read 2026-09-18): "
                    "'Access to metadata, symbology, and account management is free.'")
MONEY_CAP_NOTE = ("databento_max_pulls_per_day counts pulls, not dollars. The monetary control is the "
                  "Databento portal's historical monthly limit (not settable via API; blocks only after "
                  "usage exceeds it).")


def _range_end(dataset_range: dict, schema: str) -> str | None:
    """The exclusive end of what this key may read for `schema` (per-schema when Databento gives one)."""
    per_schema = (dataset_range or {}).get("schema") or {}
    entry = per_schema.get(schema)
    if isinstance(entry, dict) and entry.get("end"):
        return str(entry["end"])
    return str(dataset_range["end"]) if (dataset_range or {}).get("end") else None


def _ts(value: str) -> datetime:
    """An ISO date or Databento timestamp (`…T00:00:00.000000000Z`) as an aware UTC datetime, to the second."""
    text = str(value).strip().replace("Z", "")
    head = text[:19] if "T" in text else f"{text[:10]}T00:00:00"
    return datetime.fromisoformat(head).replace(tzinfo=UTC)


def _cap(end: str, available_end: str | None) -> tuple[str, bool]:
    """`end`, or the entitled end when that is earlier (then the window is priced — and read — as capped)."""
    if not available_end or _ts(available_end) >= _ts(end):
        return end, False
    return _ts(available_end).strftime("%Y-%m-%dT%H:%M:%S"), True


def metadata_report(client: Any, requested: date) -> dict:
    """Every FREE fact about the planned read: listing, entitled range, and record count / billable bytes /
    USD cost per request. Makes no time-series request. Never raises: a failure is recorded, typed."""
    plan = vx_curve.request_plan(requested)
    report: dict = {"requested": requested.isoformat(), "dataset": vx_curve.DATASET, "planned": plan,
                    "priced": [], "total_cost_usd": None, "error": None, "notes": [METADATA_IS_FREE, MONEY_CAP_NOTE]}
    try:
        report["dataset_listed"] = vx_curve.DATASET in set(client.metadata.list_datasets())
        if not report["dataset_listed"]:
            return report
        schemas = set(client.metadata.list_schemas(dataset=vx_curve.DATASET))
        dataset_range = client.metadata.get_dataset_range(dataset=vx_curve.DATASET)
        report["dataset_range"] = dataset_range
        total = 0.0
        for req in plan:
            row: dict = {"schema": req["schema"], "listed": req["schema"] in schemas}
            if not row["listed"]:
                report["priced"].append(row)
                continue
            available_end = _range_end(dataset_range, req["schema"])
            end, capped = _cap(req["end"], available_end)
            priced = {**req, "end": end}
            row.update({"request": priced, "entitled_end": available_end, "end_capped": capped,
                        "window_reachable": _ts(end) > _ts(req["start"])})
            if row["window_reachable"]:
                row["record_count"] = int(client.metadata.get_record_count(**priced))
                row["billable_bytes"] = int(client.metadata.get_billable_size(**priced))
                row["cost_usd"] = float(client.metadata.get_cost(**priced))
                total += row["cost_usd"]
            report["priced"].append(row)
        report["total_cost_usd"] = round(total, 6)
    except Exception as exc:  # noqa: BLE001 — every client failure is recorded, typed, never raised
        err = vx_curve._classify_provider_error(exc)  # noqa: SLF001
        report["error"] = {"kind": err.kind, "detail": err.detail}
    return report


def decide(report: dict, max_usd: float | None) -> tuple[bool, str]:
    """(retrieval permitted?, why). The FIRST failing stop condition is the answer."""
    if report.get("error"):
        return False, f"stop: metadata {report['error']['kind']} — {report['error']['detail']}"
    if not report.get("dataset_listed"):
        return False, f"stop: {vx_curve.DATASET} is not listed for this key"
    rows = report.get("priced") or []
    if len(rows) != len(report.get("planned") or []) or not all(r.get("listed") for r in rows):
        return False, "stop: a planned schema is not listed for this dataset"
    if not all(r.get("window_reachable") for r in rows):
        return False, "stop: the entitled range ends before the requested window starts"
    if any(not isinstance(r.get("cost_usd"), float) for r in rows) or report.get("total_cost_usd") is None:
        return False, "stop: a request could not be priced"
    if max_usd is None:
        return False, "stop: no --max-usd ceiling given (metadata only; nothing billable was requested)"
    if report["total_cost_usd"] > max_usd:
        return False, f"stop: priced total ${report['total_cost_usd']:.6f} exceeds the ${max_usd:.6f} ceiling"
    return True, f"permitted: priced total ${report['total_cost_usd']:.6f} ≤ ${max_usd:.6f}"


def retrieve(client: Any, report: dict, requested: date) -> dict:
    """ONE billable retrieval of exactly the priced requests, then the curve the adapter would build from it.

    Reports what the metadata cannot: received vs estimated record counts, the `stat_flags` values carried by
    settlement records (how CFE's indicative/approved/re-issued `Issue` is encoded is undocumented), and the
    typed `build_curve` outcome. The caller must have `decide`d first; this function does not re-check."""
    requests = {r["schema"]: r["request"] for r in report["priced"]}
    stores = {schema: client.timeseries.get_range(**req) for schema, req in requests.items()}
    definitions = vx_curve._records(stores["definition"], vx_curve.DEFINITION_FIELDS, "definition")  # noqa: SLF001
    statistics = vx_curve._records(stores["statistics"], vx_curve.STATISTICS_FIELDS, "statistics")  # noqa: SLF001
    settlements = [r for r in statistics if int(r.get("stat_type") or 0) == vx_curve.SETTLEMENT_PRICE]
    out: dict = {
        "received_records": {"definition": len(definitions), "statistics": len(statistics)},
        "estimated_records": {r["schema"]: r.get("record_count") for r in report["priced"]},
        "settlement_records": len(settlements),
        "settlement_stat_flags": dict(Counter(int(r.get("stat_flags") or 0) for r in settlements)),
        "stat_types_seen": dict(Counter(int(r.get("stat_type") or 0) for r in statistics)),
    }
    try:
        curve = vx_curve.build_curve(definitions, statistics, requested)
        out["curve"] = {"trading_date": curve["trading_date"], "points": curve["points"], "skipped": curve["skipped"]}
    except vx_curve.VxCurveUnavailable as exc:
        out["curve_unavailable"] = {"kind": exc.kind, "detail": exc.detail}
    return out
