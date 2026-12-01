"""Raw TickStream tape history for the MAR-210 backtest: every print with its aggressor side, one file a day.

Why (owner direction 2026-11-20, MAR-210 step 2): the intraday "zone + confirmation" method needs a
point-in-time backtest on the tape. TickStream is the tape source. The owner asked for as much history as
the package gives. The bar import (`tickstream_archive.py`) is not enough: it stores 5-minute bars, from
2026-03-01, and only inside the current contract.

Vendor facts (tick-stream.xyz/docs, all 17 pages read 2026-11-20):
  * `/history/ticks` window by package: "1 year Realtime, 5 years Realtime + L2, 7 years L3" (`/docs/rest`).
    A range past it is "clamped, not refused" (`history_clamped: true`).
  * Store depth (`/docs/historical`): "NQ ticks and Level 2 from March 2019; ES ticks from January 2014
    ... GC, SI and CL ticks from 2017". Those are `STORE_START`.
  * Aggressor: "From March 2026 onward ... side is the exchange-reported aggressor." Before, "side is
    inferred with the standard quote rule ... (<1% of prints remain 'unknown')". Each day says which.
  * One continuous front-month series per root, unadjusted, with no contract field. A roll is not marked.
  * Paging: next `start` = the newest row's second. There is no REST rate limit (`/docs/limits`).

What a run does:
  * **Plan by default.** Without `apply` it counts the days and the stored days. No request, no write.
  * **Newest day first, back to `first`.** One CME trading day (17:00 CT the evening before to 16:00 CT)
    is one gzip CSV file and one manifest. A clamped page is the package window edge: the walk stops
    there, and that is a normal end.
  * **Resumable.** A day with a manifest whose file matches it is skipped. A file is written to a temp
    name and renamed, then the manifest is written. A stopped run leaves no half day.
  * **Every page judged.** The envelope names the root and window, `count` equals the rows, `truncated` is
    a bool, `snapshot_until` is null. A row in the end second is after the close: dropped and counted.
  * **Rows as the vendor sent them.** Order is kept. A row earlier than a row of an earlier second before
    it is kept and flagged `late`. On the box (2026-11-20) each such row was equal to an earlier row, so
    a reader that counts volume drops `late` rows. An unknown side is kept with an empty side. A page
    with an unreadable row, or a row before the open, refuses the day.
  * **Paging.** The next page starts at the newest second held. A truncated page that reaches the end
    second completes the day. Limit: a late row the vendor did not send on that page is not read. The
    bar import refuses that case. Here the day's `late_cross_second_rows` count shows it.
  * **Stops.** 401 or 403 stops the run. A network failure is retried `RETRIES` times, then stops the
    run. Free disk below `MIN_FREE_BYTES` stops the run before a read. A write failure stops the run.
    Another refusal skips that day. A partial file is always removed. Run one run per root at a time:
    a run removes the partial files that it finds at its start.

The output holds counts, codes, dates and file names. It never holds a key or a vendor message.
Layering: `dataservices/` → `providers/`.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import os
import shutil
import sys
import time
import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from dataservices import tickstream_archive
from dataservices import tickstream_bars as tb
from providers.tickstream import frames, sdk_archive

SCHEMA = "tickstream_tape_history/1"
#: The first day the vendor store holds ticks per root (`/docs/historical`, read 2026-11-20).
STORE_START = {"NQ": date(2019, 3, 1), "ES": date(2014, 1, 1), "GC": date(2017, 1, 1),
               "SI": date(2017, 1, 1), "CL": date(2017, 1, 1)}
#: From this day the side is the exchange-reported aggressor. Before, the quote rule infers it.
EXCHANGE_SIDE_FROM = date(2026, 3, 1)
PAGE_LIMIT = 100_000
MAX_PAGES_PER_DAY = 200
REQUEST_TIMEOUT_S = 120.0
RETRIES = 3
RETRY_SLEEP_S = (15.0, 60.0, 180.0)
#: The run stops before a read when the disk has less free space (the hostcare guard is 10 GiB).
MIN_FREE_BYTES = 12 * 2**30
STOP_CODES = frozenset({"unauthorized", "account_suspended", "plan_required", "data_plan_required"})
RETRY_CODES = frozenset({"network_error", "read_failed", "read_failed_upstream"})
HEADER = "ts_us,price,size,side,late\n"
_US = 1_000_000
_SIDE = {"buy": "B", "sell": "S", None: ""}


class TapeRefused(Exception):
    """A page or a stored day is refused. `code` is fixed text."""

    def __init__(self, code: str, reason: str) -> None:
        super().__init__(reason)
        self.code = code


#: The CME trading day as `[open, close)` seconds: the same window as the bar import (one session template).
session_window = tickstream_archive.session_window


def default_base() -> Path:
    """Beside the bar store, on the data volume on the box."""
    return tb.default_path().parent / "tickstream_tape"


def day_path(base: Path, root: str, day: date) -> Path:
    return Path(base) / root / f"{day.year:04d}" / f"{day.isoformat()}.csv.gz"


def _manifest_path(base: Path, root: str, day: date) -> Path:
    return day_path(base, root, day).with_suffix("").with_suffix(".json")


def manifest(base: Path, root: str, day: date) -> dict | None:
    """The stored day's manifest, or None when the day is not stored whole."""
    path = _manifest_path(base, root, day)
    data_file = day_path(base, root, day)
    if not path.exists() or not data_file.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None                       # a damaged manifest: the day is not stored, a rerun reads it
    if not isinstance(data, dict) or data.get("schema") != SCHEMA:
        return None
    return data if data.get("bytes") == data_file.stat().st_size else None


def read_day(base: Path, root: str, day: date) -> Iterator[dict]:
    """The rows of one stored day, in vendor order. Refused when the file does not match its manifest."""
    meta = manifest(base, root, day)
    if meta is None:
        raise TapeRefused("not_stored", f"{root} {day.isoformat()} is not stored")
    path = day_path(base, root, day)
    if hashlib.sha256(path.read_bytes()).hexdigest() != meta["sha256"]:
        raise TapeRefused("checksum_mismatch", f"{root} {day.isoformat()} does not match its manifest")
    with gzip.open(path, "rt", encoding="ascii", newline="") as fh:
        if fh.readline() != HEADER:
            raise TapeRefused("header_mismatch", "the file header is not the tape header")
        for line in fh:
            ts, price, size, side, late = line.rstrip("\n").split(",")
            yield {"ts_us": int(ts), "price": price, "size": size, "side": side, "late": late == "1"}


def _envelope(body: object, root: str, start_s: int, end_s: int) -> dict:
    if not isinstance(body, dict) or not isinstance(body.get("ticks"), list):
        raise TapeRefused("envelope_invalid", "a page has no tick list")
    if body.get("history_clamped") is True:
        raise TapeRefused("history_clamped", "the package window ends before this day")
    if body.get("history_clamped") is not False:
        raise TapeRefused("envelope_incomplete", "a page has no history_clamped flag")
    if body.get("symbol") != root:
        raise TapeRefused("symbol_mismatch", "a page names another symbol")
    if body.get("start") != start_s or body.get("end") != end_s:
        raise TapeRefused("window_mismatch", "a page names another window")
    if "snapshot_until" not in body:
        raise TapeRefused("envelope_incomplete", "a page has no snapshot_until field")
    if body["snapshot_until"] is not None:
        raise TapeRefused("archive_snapshot_until", "the archive ends the range at a purchase date")
    if not isinstance(body.get("truncated"), bool):
        raise TapeRefused("envelope_incomplete", "a page has no truncated flag")
    count = body.get("count")
    if isinstance(count, bool) or not isinstance(count, int) or count != len(body["ticks"]):
        raise TapeRefused("count_mismatch", "a page's count is not its number of rows")
    return body


def _fetch_day(client: Any, root: str, day: date, tmp: Path, call: Callable, sleep: Callable) -> dict:
    """Read one day page by page into `tmp`. Returns the day's counts. Raises TapeRefused or ArchiveError."""
    lo, hi = session_window(day)
    start, tail, top = lo, [], None
    stats = {"rows": 0, "pages": 0, "end_second_rows_dropped": 0,
             "late_cross_second_rows": 0, "side_counts": {"buy": 0, "sell": 0, "unknown": 0}}
    with gzip.open(tmp, "wt", encoding="ascii", newline="") as out:
        out.write(HEADER)
        while True:
            if stats["pages"] >= MAX_PAGES_PER_DAY:
                raise TapeRefused("page_budget", f"one day took more than {MAX_PAGES_PER_DAY} pages")
            try:
                body = _with_retries(lambda s=start: call(client, root, s, hi, limit=PAGE_LIMIT), sleep)
            except sdk_archive.ArchiveError as exc:
                if exc.code == "no_data" and stats["pages"]:
                    # Rows of this day are already read: "no data" now is not "no prints".
                    raise TapeRefused("no_data_mid_day", "a later page of the day answered no_data") from None
                raise
            body = _envelope(body, root, start, hi)
            stats["pages"] += 1
            page = frames.parse_ticks_page(body)
            if page.get("kind") != "ticks_page" or "rows" not in page:
                raise TapeRefused("page_unreadable", "a page could not be parsed")
            if page["rejected"]:
                raise TapeRefused("rows_rejected", "a page has an unreadable row")
            new = frames.merge_tick_pages(tail, page["rows"])
            for row in new:
                if row["ts_us"] < lo * _US:
                    raise TapeRefused("row_outside_window", "a row lies before the session open")
                if row["ts_us"] >= hi * _US:
                    stats["end_second_rows_dropped"] += 1
                    continue
                late = top is not None and row["ts_us"] < top and row["ts_us"] // _US != top // _US
                top = row["ts_us"] if top is None else max(top, row["ts_us"])
                stats["late_cross_second_rows"] += late
                stats["side_counts"][row["side"] or "unknown"] += 1
                stats["rows"] += 1
                out.write(f"{row['ts_us']},{row['price']},{row['size']},{_SIDE[row['side']]},"
                          f"{'1' if late else ''}\n")
            if not page["truncated"]:
                return stats
            if not new or not page["rows"]:
                raise TapeRefused("page_stall", "a truncated page added no row")
            # The next page starts at the NEWEST second held, not the last row's: a late last row
            # would move the start back and read rows a second time (tickstream_archive does the same).
            newest_s = max(r["ts_us"] for r in page["rows"]) // _US
            if newest_s >= hi:
                return stats              # the page reaches the end second: every row before the close is read
            start = newest_s
            tail = [r for r in tail + new if r["ts_us"] >= start * _US]


def _with_retries(read: Callable[[], object], sleep: Callable) -> object:
    for attempt in range(RETRIES + 1):
        try:
            return read()
        except sdk_archive.ArchiveError as exc:
            retryable = exc.code in RETRY_CODES or (exc.status or 0) >= 500
            if not retryable or attempt == RETRIES:
                raise
            sleep(RETRY_SLEEP_S[min(attempt, len(RETRY_SLEEP_S) - 1)])
    raise AssertionError("unreachable")  # pragma: no cover


def _store(base: Path, root: str, day: date, tmp: Path, stats: dict) -> None:
    final = day_path(base, root, day)
    data = tmp.read_bytes()
    os.replace(tmp, final)
    meta = {"schema": SCHEMA, "root": root, "day": day.isoformat(), "window": list(session_window(day)),
            "side_source": "exchange_aggressor" if day >= EXCHANGE_SIDE_FROM else "inferred_quote_rule",
            "series": "continuous_front_month_unadjusted", "bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest(), "sdk_version": sdk_archive.sdk_version(),
            "stored_at": datetime.now(UTC).isoformat(timespec="seconds"), **stats}
    mpath = _manifest_path(base, root, day)
    mtmp = mpath.with_name(f".{mpath.name}.tmp")
    mtmp.write_text(json.dumps(meta, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(mtmp, mpath)


def _days(first: date, last: date) -> list[date]:
    out, day = [], last
    while day >= first:
        if day.weekday() < 5:
            out.append(day)
        day -= timedelta(days=1)
    return out


def run(root: str, first: date, last: date, *, apply: bool = False, base_dir: Path | None = None,
        sdk_client: Any = None, call: Callable = sdk_archive.history_ticks, sleep: Callable = time.sleep,
        disk_usage: Callable = shutil.disk_usage, log: Callable[[str], None] | None = None) -> dict:
    """Plan, or (with `apply`) read and store every trading day from `last` back to `first`."""
    if root not in STORE_START:
        raise ValueError(f"root is one of {', '.join(STORE_START)}")
    if first < STORE_START[root]:
        raise ValueError(f"the vendor store holds {root} ticks from {STORE_START[root].isoformat()}")
    if last < first:
        raise ValueError("--to is on or after --from")
    base = Path(base_dir) if base_dir is not None else default_base()
    days = _days(first, last)
    stored = [d for d in days if manifest(base, root, d) is not None]
    summary: dict[str, Any] = {
        "schema": SCHEMA, "root": root, "from": first.isoformat(), "to": last.isoformat(), "apply": apply,
        "planned_days": len(days), "already_stored_days": len(stored), "stored_days": 0, "rows": 0,
        "bytes": 0, "no_print_days": [], "refused_days": {}, "window_edge": None, "stop": None,
        "free_bytes": int(disk_usage(base if base.exists() else base.anchor or ".")[2]),
        "base": str(base)}
    if not apply:
        summary["ok"] = True
        return summary
    say = log or (lambda m: print(m, file=sys.stderr, flush=True))
    run_id = f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"
    try:
        client = sdk_client if sdk_client is not None else sdk_archive.client(timeout_s=REQUEST_TIMEOUT_S)
    except sdk_archive.ArchiveError as exc:
        summary.update(stop=exc.code, ok=False)
        return summary
    # One run per root at a time. A partial file of an earlier, killed run is removed here.
    if (base / root).exists():
        for stale in (base / root).rglob(".*.tmp"):
            stale.unlink(missing_ok=True)
    done = set(stored)
    for day in days:
        if day in done:
            continue
        if disk_usage(base if base.exists() else base.anchor or ".")[2] < MIN_FREE_BYTES:
            summary["stop"] = "disk_reserve"
            break
        final = day_path(base, root, day)
        final.parent.mkdir(parents=True, exist_ok=True)
        tmp = final.with_name(f".{final.name}.{run_id}.tmp")
        try:
            stats = _fetch_day(client, root, day, tmp, call, sleep)
            if stats["rows"]:
                _store(base, root, day, tmp, stats)
        except TapeRefused as exc:
            if exc.code == "history_clamped":
                summary.update(window_edge=day.isoformat(), stop="window_edge")
                say(f"{root} {day}: package window edge")
                break
            summary["refused_days"][day.isoformat()] = exc.code
            say(f"{root} {day}: refused {exc.code}")
            continue
        except sdk_archive.ArchiveError as exc:
            if exc.code == "no_data":
                summary["no_print_days"].append(day.isoformat())
                continue
            if exc.code in STOP_CODES or exc.status in (401, 403) or exc.code in RETRY_CODES \
                    or (exc.status or 0) >= 500:
                summary["stop"] = exc.code
                say(f"{root} {day}: stop {exc.code}")
                break
            summary["refused_days"][day.isoformat()] = exc.code
            continue
        except OSError:
            summary["stop"] = "write_failed"
            say(f"{root} {day}: stop write_failed")
            break
        finally:
            tmp.unlink(missing_ok=True)   # a stored day was renamed already: this removes only a partial file
        if stats["rows"] == 0:
            summary["no_print_days"].append(day.isoformat())
            continue
        summary["stored_days"] += 1
        summary["rows"] += stats["rows"]
        summary["bytes"] += manifest(base, root, day)["bytes"]
        say(f"{root} {day}: {stats['rows']} rows, {stats['pages']} pages")
    summary["ok"] = summary["stop"] in (None, "window_edge") and not summary["refused_days"]
    summary["summary_file"] = f"{run_id}.json"
    runs = base / root / "runs"
    runs.mkdir(parents=True, exist_ok=True)
    (runs / summary["summary_file"]).write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n",
                                                encoding="utf-8")
    return summary
