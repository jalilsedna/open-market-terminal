"""Buy and keep the Databento `definition` rows of the futures roots (MAR-302, design section 6.1).

A `definition` row gives the tick size, the contract multiplier and the life of one contract. The
instrument master (`marketdata/instruments.py`) reads these raw files. Nothing else does.

`plan` prices each root with `metadata.get_cost`, which Databento does not bill. `buy` buys the plan only
when every root is priced and the total is at or below the cap. Each raw file is written as `.part` and
then renamed, so a failed download leaves no final file. A root whose final file exists is not priced or
bought again. The file name is a protected vendor file (`services/protection/manifest.classify`).
Errors are kept by exception type only: no key and no vendor text.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any

DATASET = "GLBX.MDP3"
SCHEMA = "definition"
#: The scope roots and their micros (owner decision 2026-11-29, MAR-302).
ROOTS = ("NQ", "ES", "YM", "GC", "SI", "HG", "6E", "6B", "CL",
         "MNQ", "MES", "MYM", "MGC", "SIL", "MHG", "MCL", "M6E", "M6B")


def raw_path(data: Path, root: str, start: str, end: str) -> Path:
    """The raw file of one root and window, under the data folder."""
    return Path(data) / "marketdata" / f"databento-definition-GLBX-{root}-{start}-{end}.dbn.zst"


def stored_files(data: Path, root: str, start: str | None = None) -> list[Path]:
    """The raw files of one root, oldest name first. With `start`, only the files of that window start.
    A rerun on a later day has a later end, so the check is by start: a stored root is not bought again."""
    lead = f"databento-definition-GLBX-{root}-{start or ''}"
    base = Path(data) / "marketdata"
    if not base.is_dir():
        return []
    return sorted(p for p in base.glob("databento-definition-GLBX-*.dbn.zst")
                  if p.name.startswith(lead) and p.name[len(f"databento-definition-GLBX-{root}-"):][:1].isdigit())


def _request(root: str, start: str, end: str) -> dict:
    return {"dataset": DATASET, "symbols": [f"{root}.FUT"], "schema": SCHEMA, "stype_in": "parent",
            "start": start, "end": end}


def plan(client: Any, data: Path, roots: tuple[str, ...], *, start: str, end: str) -> dict:
    """Price each root that has no raw file yet. `end` is capped at the entitled end of the dataset."""
    entitled = str((client.metadata.get_dataset_range(dataset=DATASET) or {}).get("end") or "")[:10]
    if entitled and entitled < end:
        end = entitled
    rows: list[dict] = []
    for root in roots:
        row: dict = {"root": root, "request": _request(root, start, end), "cost_usd": None, "error": None,
                     "path": str(raw_path(data, root, start, end))}
        stored = stored_files(data, root, start)
        if stored:
            row["status"], row["path"] = "stored", str(stored[-1])
        else:
            try:
                row["cost_usd"] = round(float(client.metadata.get_cost(**row["request"])), 6)
                row["status"] = "planned"
            except Exception as exc:  # noqa: BLE001 — by type only: no key, no vendor text
                row["status"], row["error"] = "unpriced", type(exc).__name__
        rows.append(row)
    total = round(sum(r["cost_usd"] or 0.0 for r in rows), 6)
    return {"rows": rows, "total_usd": total}


def buy(client: Any, data: Path, the_plan: dict, *, max_usd: float) -> dict:
    """Buy every planned root, or nothing when a root is unpriced or the total is above `max_usd`."""
    out: dict = {"bought": [], "skipped": [], "refused": None, "failed": {}}
    rows = the_plan["rows"]
    unpriced = [r["root"] for r in rows if r["status"] == "unpriced"]
    if unpriced:
        out["refused"] = f"not priced: {', '.join(unpriced)}"
        return out
    if the_plan["total_usd"] > max_usd:
        out["refused"] = f"total {the_plan['total_usd']} USD is above the cap {max_usd} USD"
        return out
    for row in rows:
        if row["status"] != "planned":
            out["skipped"].append(row["root"])
            continue
        final = Path(row["path"])
        part = final.with_name(final.name + ".part")
        final.parent.mkdir(parents=True, exist_ok=True)
        # A killed run can leave a `.part`. The vendor client refuses to overwrite a file, so remove it first.
        part.unlink(missing_ok=True)
        try:
            client.timeseries.get_range(path=str(part), **row["request"])
            os.replace(part, final)
            out["bought"].append(row["root"])
        except Exception as exc:  # noqa: BLE001 — by type only
            out["failed"][row["root"]] = type(exc).__name__
        finally:
            part.unlink(missing_ok=True)  # also on an interrupt: no half file stays
    return out


def read_records(path: Path):
    """Every record of one raw definition file. `databento` is a box dependency, so it loads lazily."""
    import databento as db  # noqa: PLC0415 — lazy: the app imports without the SDK
    return iter(db.DBNStore.from_file(str(path)))
