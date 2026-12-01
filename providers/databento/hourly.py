"""Buy and keep the raw Databento `ohlcv-1h` bars of each front contract (MAR-302 phase 4, design C3).

One request per contract: its `instrument_id` over its stored days in `futures_daily`. The caller passes the
ranges with their UTC request window (`dataservices.databento_futures.contract_ranges`), so this module
computes no trading day. The raw file is a protected vendor file (`services/protection/manifest.classify`),
so the paid answer is kept in three copies (MAR-301).

`plan` prices each contract with `metadata.get_cost`, which Databento does not bill. `buy` buys the plan only
when every contract is priced and the total is at or below the cap. A file is written as `.part` and then
renamed, so a failed download leaves no final file. A contract whose final file exists is not bought again.
Errors are kept by exception type only: no key and no vendor text.
"""
from __future__ import annotations

import os
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from providers.databento import futures_history as fh

_PREFIX = "databento-ohlcv-1h-GLBX-"


def raw_path(data: Path, raw_symbol: str, first: str, last: str) -> Path:
    """The raw file of one contract and its stored days, under the data folder."""
    return Path(data) / "marketdata" / f"{_PREFIX}{raw_symbol}-{first}-{last}.dbn.zst"


def stored_files(data: Path, raw_symbol: str | None = None) -> list[Path]:
    """The raw hourly files, oldest name first. With `raw_symbol`, only the files of that contract."""
    base = Path(data) / "marketdata"
    if not base.is_dir():
        return []
    lead = f"{_PREFIX}{raw_symbol}-" if raw_symbol else _PREFIX
    return sorted(p for p in base.glob(f"{_PREFIX}*.dbn.zst") if p.name.startswith(lead))


def covered_through(data: Path, raw_symbol: str) -> str | None:
    """The newest last stored day of `raw_symbol` in its raw file names, or None without a file."""
    lasts = [p.name[-len("YYYY-MM-DD.dbn.zst"):-len(".dbn.zst")] for p in stored_files(data, raw_symbol)]
    return max(lasts) if lasts else None


def plan(client: Any, data: Path, ranges: list[dict]) -> dict:
    """Price each contract range that its raw files do not cover yet. A range is one item of
    `contract_ranges`. A contract whose files end before its last stored day (the front contract of an
    earlier run) is planned again from the next day, into a new file. Nothing stored is bought twice."""
    rows: list[dict] = []
    for r in ranges:
        first, start = r["first"], r["start"]
        done = covered_through(data, r["contract"])
        if done is not None and done < r["last"]:
            first = (date.fromisoformat(done) + timedelta(days=1)).isoformat()
            start = f"{done}T00:00:00Z"  # the UTC date on which the CME day `first` opens
        row: dict = {"root": r["root"], "contract": r["contract"], "instrument_id": int(r["instrument_id"]),
                     "request": fh.hourly_request(int(r["instrument_id"]), start, r["end"]),
                     "cost_usd": None, "error": None,
                     "path": str(raw_path(data, r["contract"], first, r["last"]))}
        if done is not None and done >= r["last"]:
            row["status"], row["path"] = "stored", str(stored_files(data, r["contract"])[-1])
        else:
            try:
                row["cost_usd"] = round(float(client.metadata.get_cost(**row["request"])), 6)
                row["status"] = "planned"
            except Exception as exc:  # noqa: BLE001 — by type only: no key, no vendor text
                row["status"], row["error"] = "unpriced", type(exc).__name__
        rows.append(row)
    return {"schema": fh.SCHEMA, "rows": rows, "total_usd": round(sum(r["cost_usd"] or 0.0 for r in rows), 6)}


def count_records(path: Path) -> int:
    """The number of records in one raw hourly file."""
    return sum(1 for _ in read_records(path))


def buy(client: Any, data: Path, the_plan: dict, *, max_usd: float,
        count: Callable[[Path], int] = count_records) -> dict:
    """Buy every planned contract, or nothing when a contract is unpriced or the total is above `max_usd`.
    An answer with no record is billed but not kept: the contract is `failed` with `empty`, so a later run
    asks again and the operator sees it."""
    out: dict = {"bought": [], "skipped": [], "refused": None, "failed": {}, "cost_usd": 0.0}
    rows = the_plan["rows"]
    unpriced = [r["contract"] for r in rows if r["status"] == "unpriced"]
    if unpriced:
        out["refused"] = f"not priced: {', '.join(unpriced)}"
        return out
    if the_plan["total_usd"] > max_usd:
        out["refused"] = f"total {the_plan['total_usd']} USD is above the cap {max_usd} USD"
        return out
    for row in rows:
        if row["status"] != "planned":
            out["skipped"].append(row["contract"])
            continue
        final = Path(row["path"])
        part = final.with_name(final.name + ".part")
        final.parent.mkdir(parents=True, exist_ok=True)
        part.unlink(missing_ok=True)  # the vendor client refuses to overwrite a file
        try:
            client.timeseries.get_range(path=str(part), **row["request"])
            out["cost_usd"] = round(out["cost_usd"] + float(row["cost_usd"]), 6)
            if count(part) == 0:
                out["failed"][row["contract"]] = "empty"
                continue
            os.replace(part, final)
            out["bought"].append(row["contract"])
        except Exception as exc:  # noqa: BLE001 — by type only
            out["failed"][row["contract"]] = type(exc).__name__
        finally:
            part.unlink(missing_ok=True)  # also on an interrupt: no half file stays
    return out


def read_records(path: Path):
    """Every record of one raw hourly file. `databento` is a box dependency, so it loads lazily."""
    import databento as db  # noqa: PLC0415 — lazy: the app imports without the SDK
    return iter(db.DBNStore.from_file(str(path)))


def read_store(path: Path):
    """The vendor store of one raw hourly file, for `futures_history.hourly_rows`. Lazy SDK import."""
    import databento as db  # noqa: PLC0415 — lazy: the app imports without the SDK
    return db.DBNStore.from_file(str(path))
