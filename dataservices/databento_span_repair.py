"""Repair failed or unproven TickStream 5-minute spans from Databento `trades` (MAR-297). Owner decisions
2026-11-27: a repaired span counts as verified, only a failed or unproven span is replaced, and the daily
job buys with no question up to `CAP_USD` a UTC day.

Steps:
  * **`candidates`** reads the bar store for one root and one closed CME day. A candidate is a stored
    `failed`, `pending` or `rest_only` span, or an in-session span with no row. A `verified`,
    `outside_session` or `repaired` span is never a candidate. These are skipped and named: an identity or
    roll failure (`identity`), a day with a declared roll inside it that has no head (`roll_day`), a span
    before the roll point of a roll day (`roll_head`), a span with no row and no covering declaration
    (`no_declaration`), and a span inside one day of the live frontier (`too_recent`).
  * **`roll_point`** finds the roll point of a roll day (MAR-297). The day needs exactly one declared change
    of contract inside it. The new contract needs a Databento code. The stored spans of the day may name only
    the two contracts. The roll point is the start of the first 5-minute span of the day whose stored contract
    is the new one. The daily read uses the same rule. A day with two changes, or with two stored contracts and
    no declared change, has no roll point and stays `roll_day`.
  * The **roll head** of such a day is the new contract's trades from the session start to the roll point. It is
    a request of kind `roll_head`. It is priced and bought before the span requests of its day, under the same
    cap and log. A log line of a head carries `"kind": "roll_head"` and no `no_trades` list. After a resolved
    answer with trades, `record_roll_head` stores the head and its minutes in one transaction. An empty answer
    is logged `no_trades` and an unresolved one `symbol_not_resolved`. Neither stores a head. A stored head, or
    a logged `no_trades` range, is not requested again. The spans from the roll point on are normal candidates.
  * An empty span (the vendor has no trade in it) of status `missing` or `pending` is stored as `no_trades`
    with no bars. An empty `failed` span is stored as `no_trades` when the store finds no print and no bar.
    A `rest_only` empty span is not written. The log line keeps `no_trades` (every empty span) and adds
    `no_trades_written` (the count that was stored).
  * An empty span is `no_trades` only when the answer shows that the requested symbol resolved
    (`_symbol_resolved`). Otherwise no `no_trades` row is written and the log line names the empty spans in
    `empty_unresolved`, not in `no_trades`. An answer with no repaired span is then logged
    `symbol_not_resolved`, so a later run buys the request again.
  * **`requests`** merges adjacent candidate spans of one contract into one request. A merge stops at a span
    that is not a candidate, so no data is bought only to be discarded.
  * **`plan`** reads the vendor condition of each UTC date (free) and prices each request (free). A request
    that touches a date that is not `available` is not priced. Its date is named and tried on the next run.
    A request whose range the log already names as `no_trades` is skipped (`no_trades_logged`).
  * The vendor request ends `END_PAD_S` after the last span. Databento filters the request end on `ts_recv`,
    so a trade with `ts_event` before the span end and a later `ts_recv` is still returned.
  * **`repair`** is the one-pass form that the CLI uses with `--apply`: it prices each request and buys it at
    once, so a backlog that is larger than the time budget can price still buys. `plan` stays the free
    price-only mode (`MODE=plan`). `apply` buys requests that `plan` priced and is kept for that two-step use.
  * **`apply`** buys newest CME day first while the spend of the UTC day stays at or below the cap. The CLI
    reads the last 14 days and stops at a time budget of 1500 s (`--budget-s`). A run that runs out of time
    exits 0 with `budget_exhausted` true and the `left` count. It writes
    a `billed` log line as soon as the vendor answers, before any row is read. Then it writes the outcome as
    a second line with `billed: false`. A request that would pass the cap is logged `over_cap`.

The purchase log is the spend record: `spent_today` sums its `billed` lines. When a line cannot be read, the
spend is unknown and `apply` buys nothing.

Layering: `dataservices/` → `providers/databento`, `dataservices/tickstream_bars`, `dataservices/feed_compare`
and `marketdata/`. The caller is the operator CLI `scripts/tickstream_databento_repair.py`.
"""
from __future__ import annotations

import json
import math
import os
import time
from collections.abc import Callable
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from dataservices import feed_compare, instruments
from dataservices import tickstream_bars as tsb
from marketdata import candles
from marketdata.ticks import master_ticks, snap_root
from providers.databento import futures_history as fh

CAP_USD = 3.00
#: The closed CME days that the repair reads: 14 days (owner decision 2026-11-27).
WINDOW_DAYS = 14
LOG_NAME = "databento_repair_log.jsonl"
#: The `kind` of a request and of a log line for the head of a roll day.
ROLL_HEAD = "roll_head"
#: The stored statuses that a repair may replace. A span with no row is a candidate too (`MISSING`).
REPLACEABLE = ("failed", "pending", "rest_only")
MISSING = "missing"
#: A span inside this many seconds of the live verifier's frontier is not a candidate: the verifier owns it.
FRONTIER_GUARD_S = 86_400
#: The vendor codes of a request for data that is not yet available. Only the code is recorded.
NOT_YET_AVAILABLE = ("data_end_after_available_end", "dataset_unavailable_range")
#: Databento `trades` side → the bar store side. `N` has no side: it counts in volume only.
SIDES = {"B": "buy", "A": "sell", "N": None}
#: A float sum at the cap is not over it (1.1 + 1.9 is 3.0000000000000004 in floats).
_CAP_EPS = 1e-9
_US = 1_000_000
#: The seconds added to the request end. Databento `timeseries.get_range` docs (read 2026-11-27): the end is
#: "exclusive" and "Filters on `ts_recv` if it exists in the schema". `_span_rows` filters on `ts_event`.
END_PAD_S = 60


class Budget:
    """A wall-clock allowance in seconds. It starts when it is made. `clock` is for tests."""

    def __init__(self, seconds: float, *, clock: Callable[[], float] = time.monotonic) -> None:
        self.seconds = seconds
        self._clock = clock
        self._start = clock()

    def elapsed(self) -> float:
        return self._clock() - self._start

    def expired(self) -> bool:
        return self.elapsed() >= self.seconds


def _iso(ts_s: int) -> str:
    return datetime.fromtimestamp(ts_s, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def cme_day(start_s: int) -> date | None:
    """The CME trading day of `start_s`, or None outside a CME session. Callers outside the allowed users of
    `marketdata.candles` read the CME day here (`tests/test_candle_contract.py`)."""
    return candles.cme_trading_day(start_s)


def _utc_day(ts_s: int) -> date:
    return datetime.fromtimestamp(ts_s, UTC).date()


def _rows(store: tsb.BarStore, root: str, start_s: int, end_s: int) -> dict[int, dict[str, Any]]:
    """The stored span rows of `[start_s, end_s)` by start, with the columns that `BarStore.spans` leaves out."""
    with store._connect() as c:
        rows = c.execute("SELECT start_s, end_s, status, reason, contract, contract_since_s, live_prints, rest_prints FROM spans "
                         "WHERE root=? AND end_s > ? AND start_s < ? ORDER BY start_s",
                         (root, start_s, end_s)).fetchall()
    keys = ("start_s", "end_s", "status", "reason", "contract", "contract_since_s", "live_prints",
            "rest_prints")
    return {r[0]: dict(zip(keys, r, strict=True)) for r in rows}


def _declaration(runs: list[dict[str, Any]], s: int, e: int) -> dict[str, Any] | None:
    """The declared run in force at `s` whose verified spans reach `e` or later, or None."""
    in_force = [r for r in runs if r["contract_since_s"] <= s]
    if not in_force:
        return None
    run = max(in_force, key=lambda r: r["contract_since_s"])
    return run if run["confirmed_through_s"] >= e else None


def _changes_inside(runs: list[dict[str, Any]], ws: int, we: int) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """The pairs `(before, after)` of declared runs where a new contract takes effect inside `[ws, we)`."""
    ordered = sorted(runs, key=lambda r: r["contract_since_s"])
    return [(b, a) for b, a in zip(ordered, ordered[1:], strict=False)
            if ws <= a["contract_since_s"] < we and a["contract"] != b["contract"]]


def _roll_inside(runs: list[dict[str, Any]], rows: dict[int, dict[str, Any]], ws: int, we: int) -> bool:
    """True when a new declaration takes effect inside `[ws, we)` after an earlier one, or the stored spans
    of the day name more than one contract."""
    if _changes_inside(runs, ws, we):
        return True
    return len({r["contract"] for r in rows.values() if r["contract"]}) > 1


def _roll_point(runs: list[dict[str, Any]], rows: dict[int, dict[str, Any]], ws: int,
                we: int) -> dict[str, Any] | None:
    """`roll_point` of the declared runs and the stored span rows of one day window."""
    changes = _changes_inside(runs, ws, we)
    if len(changes) != 1:
        return None
    old, new = changes[0]
    code = feed_compare.databento_code(new["contract"])
    if code is None:
        return None
    if {r["contract"] for r in rows.values() if r["contract"]} - {old["contract"], new["contract"]}:
        return None
    firsts = [s for s, r in rows.items() if ws <= s < we and r["contract"] == new["contract"]]
    if not firsts or min(firsts) <= ws:
        return None
    return {"contract": new["contract"], "code": code, "start_s": ws, "end_s": min(firsts)}


def roll_point(store: tsb.BarStore, root: str, day: date) -> dict[str, Any] | None:
    """The roll point of a CME day, or None. See the module docstring. `start_s` is the session start and
    `end_s` is the roll point, so the head is `[start_s, end_s)`."""
    window = tsb.trading_day_window(day)
    if window is None:
        return None
    return _roll_point(store.declared_runs(root), _rows(store, root, *window), *window)


def candidates(store: tsb.BarStore, root: str, day: date, *, now_s: int) -> dict[str, Any]:
    """The spans of one root and one CME day that a repair may replace, and the spans it skips with why.
    A day that has not closed has neither."""
    out: dict[str, Any] = {"spans": [], "skipped": []}
    window = tsb.trading_day_window(day)
    if window is None or window[1] > now_s:
        return out
    ws, we = window
    rows = _rows(store, root, ws, we)
    runs = store.declared_runs(root)
    point = _roll_point(runs, rows, ws, we)
    if point is None and _roll_inside(runs, rows, ws, we):
        out["skipped"].append({"start_s": ws, "why": "roll_day"})
        return out
    head_end = None if point is None else point["end_s"]
    new_since = None if point is None else _changes_inside(runs, ws, we)[0][1]["contract_since_s"]
    live_end = store.last_live_span_end(root)
    frontier = None if live_end is None else live_end - FRONTIER_GUARD_S
    for s in range(ws - ws % tsb.SPAN_S, we, tsb.SPAN_S):
        e = s + tsb.SPAN_S
        row = rows.get(s)
        if row is None:
            if not tsb.in_session(max(s, ws), min(e, we)):
                continue
            if head_end is not None and s < head_end:
                out["skipped"].append({"start_s": s, "why": "roll_head"})
                continue
            status = MISSING
        else:
            status = row["status"]
            if status not in REPLACEABLE:
                continue
            if head_end is not None and s < head_end:
                out["skipped"].append({"start_s": s, "why": "roll_head"})
                continue
            if row["end_s"] != e:
                out["skipped"].append({"start_s": s, "why": "unaligned"})
                continue
        if frontier is None or e > frontier:
            out["skipped"].append({"start_s": s, "why": "too_recent"})
            continue
        reason = row["reason"] if row else None
        if status in ("failed", "pending") and tsb.contract_doubt(reason):
            out["skipped"].append({"start_s": s, "why": "identity"})
            continue
        if row is not None and row["contract"]:
            contract, since = row["contract"], row["contract_since_s"]
            if point is not None:
                # After the roll point of a roll day the span is the new contract, whatever its row stores.
                # The repair write replaces the row and the minutes of the span (`BarStore.repair_batch`).
                contract, since = point["contract"], new_since
        else:
            run = _declaration(runs, s, e)
            if run is None:
                out["skipped"].append({"start_s": s, "why": "no_declaration"})
                continue
            contract, since = run["contract"], run["contract_since_s"]
        out["spans"].append({"start_s": s, "end_s": e, "old_status": status, "old_reason": reason,
                             "contract": contract, "contract_since_s": since,
                             "live_prints": row["live_prints"] if row else None,
                             "rest_prints": row["rest_prints"] if row else None})
    return out


def requests(cands: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The candidate spans merged into runs of adjacent spans of one contract. A gap or a new contract
    starts a new run. A contract with no CME code gives `code` None."""
    out: list[dict[str, Any]] = []
    for span in sorted(cands, key=lambda c: c["start_s"]):
        last = out[-1] if out else None
        if last is not None and last["end_s"] == span["start_s"] and last["contract"] == span["contract"]:
            last["end_s"] = span["end_s"]
            last["spans"].append(span)
            continue
        out.append({"contract": span["contract"], "code": feed_compare.databento_code(span["contract"]),
                    "start_s": span["start_s"], "end_s": span["end_s"], "spans": [span]})
    return out


def _dates(start_s: int, end_s: int) -> list[str]:
    first, last = _utc_day(start_s), _utc_day(end_s - 1)
    return [date.fromordinal(o).isoformat() for o in range(first.toordinal(), last.toordinal() + 1)]


def _no_trades_logged(log_path: Path | None) -> set[tuple[Any, Any, Any, Any]]:
    """The `(root, contract, start, end)` of each purchase that the log names as `no_trades`. A line that
    cannot be read is ignored here: `apply` refuses on it."""
    path = None if log_path is None else Path(log_path)
    if path is None or not path.exists():
        return set()
    out = set()
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return set()
    for line in lines:
        try:
            item = json.loads(line)
        except ValueError:
            continue
        if isinstance(item, dict) and item.get("result") == "no_trades":
            out.add((item.get("root"), item.get("contract"), item.get("start"), item.get("end")))
    return out


def _buy_order(req: dict[str, Any]) -> tuple[int, bool, int, str]:
    """The order of pricing and buying: newest CME day first, a roll head before the spans of its day, then
    the span start, then the root."""
    return (-date.fromisoformat(req["day"]).toordinal(), req.get("kind") != ROLL_HEAD, req["start_s"], req["root"])


def _head_found(store: tsb.BarStore, root: str, day: date, *, now_s: int, empty: set[tuple[Any, Any, Any, Any]],
                out: dict[str, Any]) -> dict[str, Any] | None:
    """The unpriced head request of a closed roll day, or None. None when the head is stored, when its range
    is logged as `no_trades`, or when the roll point is inside one day of the live frontier."""
    window = tsb.trading_day_window(day)
    point = None if window is None or window[1] > now_s else roll_point(store, root, day)
    if point is None or store.roll_head(root, day.isoformat()) is not None:
        return None
    named = {"start_s": point["start_s"], "root": root, "day": day.isoformat()}
    live_end = store.last_live_span_end(root)
    if live_end is None or point["end_s"] > live_end - FRONTIER_GUARD_S:
        out["skipped"].append({**named, "why": "too_recent"})
        return None
    if (root, point["contract"], _iso(point["start_s"]), _iso(point["end_s"])) in empty:
        out["skipped"].append({**named, "why": "no_trades_logged"})
        return None
    return {**point, "kind": ROLL_HEAD, "spans": [], "root": root, "day": day.isoformat()}


def _storable_empty(store: tsb.BarStore, root: str, span: dict[str, Any]) -> bool:
    """Whether the store would accept `no_trades` over this span. It is a failed span with no live or REST
    print and no stored bar. This is the proof in `BarStore.repair_batch`. A log line of the old rule
    (nothing stored) must not block such a span. The log is the spend record and stays as it is."""
    return (span["old_status"] == "failed" and tsb.empty_failed(span["live_prints"], span["rest_prints"])
            and not store.has_bars(root, span["start_s"], span["end_s"]))


def _found(store: tsb.BarStore, roots: tuple[str, ...], days: list[date], *, now_s: int,
           log_path: Path | None) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """The `plan` result skeleton (with `skipped`) and the unpriced requests of each root and day, newest
    CME day first. Reads the store and the log only: no vendor call."""
    out: dict[str, Any] = {"requests": [], "not_available_dates": [], "skipped": [], "total_usd": 0.0,
                           "stopped": None, "left_unpriced": 0}
    found: list[dict[str, Any]] = []
    empty = _no_trades_logged(log_path)
    for day in sorted(days, reverse=True):
        for root in roots:
            cands = candidates(store, root, day, now_s=now_s)
            out["skipped"] += [{**s, "root": root, "day": day.isoformat()} for s in cands["skipped"]]
            head = _head_found(store, root, day, now_s=now_s, empty=empty, out=out)
            if head is not None:
                found.append(head)
            for req in requests(cands["spans"]):
                if req["code"] is None:
                    out["skipped"].append({"start_s": req["start_s"], "why": "unmapped", "root": root,
                                           "day": day.isoformat()})
                    continue
                if (root, req["contract"], _iso(req["start_s"]), _iso(req["end_s"])) in empty and not any(
                        _storable_empty(store, root, s) for s in req["spans"]):
                    out["skipped"].append({"start_s": req["start_s"], "why": "no_trades_logged", "root": root,
                                           "day": day.isoformat()})
                    continue
                found.append({**req, "root": root, "day": day.isoformat()})
    return out, found


def _available(client: Any, found: list[dict[str, Any]], out: dict[str, Any],
               stop: Callable[[], bool] | None) -> list[dict[str, Any]] | None:
    """The requests of `found` whose UTC dates are all `available`, from one free read of the dataset
    conditions. The other dates go to `out["not_available_dates"]`. None when the read failed: `out["refused"]`
    names it by type."""
    first_date = min(_dates(r["start_s"], r["end_s"] + END_PAD_S)[0] for r in found)
    try:
        conditions = {c["date"]: c["condition"] for c in fh.dataset_conditions(client, first_date, stop=stop)}
    except Exception as exc:  # noqa: BLE001 — by type only: no key, no vendor text
        out["refused"] = f"the dataset condition was not read ({type(exc).__name__})"
        return None
    named: set[str] = set()
    todo: list[dict[str, Any]] = []
    for req in found:
        bad = [d for d in _dates(req["start_s"], req["end_s"] + END_PAD_S) if conditions.get(d) != "available"]
        if bad:
            for d in bad:
                if d not in named:
                    named.add(d)
                    out["not_available_dates"].append({"date": d, "condition": conditions.get(d, "absent")})
            continue
        todo.append(req)
    return todo


def plan(client: Any, store: tsb.BarStore, roots: tuple[str, ...], days: list[date], *, now_s: int,
         log_path: Path | None = None, budget: Budget | None = None, stop_usd: float | None = None,
         progress: Callable[[str], None] | None = None) -> dict[str, Any]:
    """The priced requests of each root and day, newest CME day first. Free: metadata only. A request that
    touches a UTC date whose vendor condition is not `available` is not priced. Its dates are named. A
    request that `log_path` already names as `no_trades` is skipped. Pricing stops when `budget` has
    expired (`stopped` is `budget`) or when the priced total reaches `stop_usd` (`stopped` is `cap`), and only
    when a request is left unpriced. `left_unpriced` counts those requests. `progress` gets one line for each
    priced request."""
    out, found = _found(store, roots, days, now_s=now_s, log_path=log_path)
    if not found:
        return out
    stop = budget.expired if budget is not None else None
    if stop is not None and stop():
        return {**out, "stopped": "budget", "left_unpriced": len(found)}
    todo = _available(client, found, out, stop)
    if todo is None:
        return out
    t0 = time.monotonic()
    todo.sort(key=_buy_order)
    for i, req in enumerate(todo):
        if budget is not None and budget.expired():
            out["stopped"], out["left_unpriced"] = "budget", len(todo) - i
            break
        if stop_usd is not None and out["total_usd"] >= stop_usd:
            out["stopped"], out["left_unpriced"] = "cap", len(todo) - i
            break
        request = fh.trades_request(req["code"], _iso(req["start_s"]), _iso(req["end_s"] + END_PAD_S))
        usd = fh.cost_usd(client, request, stop=stop)
        out["requests"].append({**req, "request": request, "usd": usd})
        out["total_usd"] += usd
        if progress is not None:
            secs = budget.elapsed() if budget is not None else time.monotonic() - t0
            progress(f"priced {req['root']} {req['day']} {usd:.2f} USD, {secs:.0f} s")
    return out


def spent_today(log_path: Path, utc_day: date) -> float | None:
    """The USD of the billed log lines of `utc_day`. None when a line cannot be read: the spend is unknown."""
    path = Path(log_path)
    if not path.exists():
        return 0.0
    total = 0.0
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeDecodeError):
        return None
    for line in lines:
        if not line.strip():
            continue
        try:
            item = json.loads(line)
        except ValueError:
            return None
        if not isinstance(item, dict) or not isinstance(item.get("utc_day"), str) \
                or not isinstance(item.get("billed"), bool):
            return None
        if item["utc_day"] != utc_day.isoformat() or not item["billed"]:
            continue
        usd = item.get("usd")
        if isinstance(usd, bool) or not isinstance(usd, int | float) or not math.isfinite(usd) or usd < 0:
            return None
        total += usd
    return total


def _append(log_path: Path, line: dict[str, Any]) -> None:
    path = Path(log_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(line, sort_keys=True) + "\n")
        f.flush()
        os.fsync(f.fileno())


def _not_yet_code(exc: Exception) -> str | None:
    text = str(exc)
    return next((code for code in NOT_YET_AVAILABLE if code in text), None)


def _decimal(value: float) -> Decimal:
    return Decimal(int(value)) if float(value).is_integer() else Decimal(str(value))


def _span_rows(root: str, trades: list[dict[str, Any]], s: int,
               e: int) -> tuple[list[dict[str, Any]], int, int]:
    """The trades of `[s, e)` inside a CME session as bar store rows, the count of unknown sides, and the
    count of trades dropped because the price or the size is not a finite number."""
    out, unknown, dropped = [], 0, 0
    ticks = master_ticks(instruments.store_path())
    for t in trades:
        ts_s = t["ts_us"] // _US
        if not s <= ts_s < e or candles.cme_trading_day(ts_s) is None:
            continue
        if not (math.isfinite(t["price"]) and math.isfinite(t["size"])):
            dropped += 1
            continue
        raw = t.get("side")
        if raw not in SIDES:
            unknown += 1
        out.append({"ts_us": t["ts_us"], "price": snap_root(root, Decimal(str(t["price"])), ticks),
                    "size": _decimal(t["size"]), "side": SIDES.get(raw)})
    return out, unknown, dropped


def no_trades_item(span: dict[str, Any], now_s: int, *,
                   reason: str = tsb.NO_TRADES_REASON) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """The store item that marks one candidate span as a span with no trades."""
    return ({"start_s": span["start_s"], "end_s": span["end_s"], "status": tsb.NO_TRADES,
             "reason": reason, "contract": span["contract"],
             "contract_since_s": span["contract_since_s"], "live_prints": None, "rest_prints": 0,
             "decided_at_s": now_s}, [])


def _outcome(root: str, req: dict[str, Any], trades: list[dict[str, Any]], now_s: int) -> dict[str, Any]:
    """The store items of one bought request, and what its log line names. It raises on a row it cannot build."""
    items, expected, empty, unknown, dropped, rest_only = [], {}, [], 0, 0, []
    for span in req["spans"]:
        s, e = span["start_s"], span["end_s"]
        rows, bad, lost = _span_rows(root, trades, s, e)
        unknown += bad
        dropped += lost
        if span["old_status"] == "rest_only":
            rest_only.append({"start_s": s, "tickstream_prints": span["rest_prints"], "databento_trades": len(rows)})
        if not rows:
            empty.append(s)
            if span["old_status"] in (MISSING, "pending"):
                items.append(no_trades_item(span, now_s))
                expected[s] = None if span["old_status"] == MISSING else span["old_status"]
            elif span["old_status"] == "failed":
                reason = f"{tsb.NO_TRADES_REASON}; was failed: {span['old_reason'] or ''}"
                items.append(no_trades_item(span, now_s, reason=reason))
                expected[s] = "failed"
            continue
        reason = f"databento-trades; repaired a {span['old_status']} span: {span['old_reason'] or ''}"
        items.append(({"start_s": s, "end_s": e, "status": tsb.REPAIRED, "reason": reason,
                       "contract": span["contract"], "contract_since_s": span["contract_since_s"],
                       "live_prints": None, "rest_prints": len(rows), "decided_at_s": now_s},
                      tsb.minute_bars(rows, span["contract"])))
        expected[s] = None if span["old_status"] == MISSING else span["old_status"]
    return {"items": items, "expected": expected, "line": {
        "repaired_spans": sum(1 for span, _ in items if span["status"] == tsb.REPAIRED),
        "no_trades": empty, "no_trades_written": sum(1 for span, _ in items if span["status"] == tsb.NO_TRADES), "unknown_sides": unknown,
        "dropped_non_finite": dropped, "rest_only": rest_only}}


def _symbol_resolved(answer: Any, symbol: str) -> bool:
    """True only when the metadata of `answer` shows that `symbol` resolved on each day of the request. Never
    raises: an answer that does not show it counts as not resolved.

    The installed databento-dbn `Metadata` (read 2026-11-27): `partial` holds the "Symbols that did not
    resolve for at least one day in the query time range". `not_found` holds the "Symbols that did not resolve
    for any day in the query time range". `mappings` holds "Symbol mappings containing a native symbol and
    its mapping intervals". `DBNStore.metadata` returns that `Metadata`."""
    try:
        meta = answer.metadata
        if symbol in list(meta.not_found) or symbol in list(meta.partial):
            return False
        mappings = meta.mappings
        return isinstance(mappings, dict) and bool(mappings.get(symbol))
    except Exception:  # noqa: BLE001 — an answer that cannot show the resolution is not resolved
        return False


def _unresolved(done: dict[str, Any]) -> dict[str, Any]:
    """`done` of `_outcome` with no `no_trades` item, for an answer whose symbol did not resolve. Its log
    line names the empty spans in `empty_unresolved`, so no reader takes them as spans with no trade."""
    items = [(span, bars) for span, bars in done["items"] if span["status"] != tsb.NO_TRADES]
    kept = {span["start_s"] for span, _ in items}
    line = {k: v for k, v in done["line"].items() if k != "no_trades"}
    line.update(no_trades_written=0, empty_unresolved=done["line"]["no_trades"], symbol_resolved=False)
    return {"items": items, "expected": {s: v for s, v in done["expected"].items() if s in kept}, "line": line}


def _log_base(req: dict[str, Any], usd: float | None, utc_day: date,
              now_s: int) -> tuple[dict[str, Any], dict[str, Any]]:
    """The fields that every log line of one request carries, and its short form for the result lists."""
    base = {"run_at": _iso(now_s), "utc_day": utc_day.isoformat(), "cme_day": req["day"], "root": req["root"],
            "contract": req["contract"], "code": req["code"], "start": _iso(req["start_s"]),
            "end": _iso(req["end_s"]), "spans": len(req["spans"]), "usd": usd, "billed_usd": None}
    brief = {"root": req["root"], "day": req["day"], "contract": req["contract"], "start_s": req["start_s"],
             "end_s": req["end_s"], "usd": usd}
    if req.get("kind") == ROLL_HEAD:
        base["kind"] = brief["kind"] = ROLL_HEAD
    return base, brief


def _finish_head(answer: Any, trades: list[dict[str, Any]], store: tsb.BarStore, req: dict[str, Any], *,
                 base: dict[str, Any], brief: dict[str, Any], log_path: Path, out: dict[str, Any],
                 now_s: int) -> None:
    """The outcome of a bought head, after its `billed` line. The head is stored only when the symbol resolved
    and the head has trades. The log line has no `no_trades` list: no span is named empty."""
    root, contract = req["root"], req["contract"]
    try:
        rows, unknown, dropped = _span_rows(root, trades, req["start_s"], req["end_s"])
        bars = tsb.minute_bars(rows, contract) if rows else []
    except Exception as exc:  # noqa: BLE001 — the spend is logged first; the failure is named by type
        _append(log_path, {**base, "result": "rows_failed", "billed": False, "error": type(exc).__name__})
        out["rows_failed"].append({**brief, "error": type(exc).__name__})
        return
    resolved = _symbol_resolved(answer, req["request"]["symbols"][0])
    line = {"databento_trades": len(trades), "head_trades": len(rows), "unknown_sides": unknown,
            "dropped_non_finite": dropped, "symbol_resolved": resolved}
    if not resolved:
        _append(log_path, {**base, "result": "symbol_not_resolved", "billed": False, **line})
        out["symbol_not_resolved"].append(brief)
        return
    if not rows:
        _append(log_path, {**base, "result": "no_trades", "billed": False, **line})
        return
    head = {"day": req["day"], "contract": contract, "start_s": req["start_s"], "end_s": req["end_s"],
            "trades": len(rows), "recorded_at_s": now_s}
    try:
        stored = store.record_roll_head(root, head, bars)
    except Exception as exc:  # noqa: BLE001 — the spend is logged above; the failure is named by type
        _append(log_path, {**base, "result": "store_failed", "billed": False, "error": type(exc).__name__})
        out["bought"].append({**brief, "written": [], "store_failed": type(exc).__name__})
        return
    _append(log_path, {**base, "result": "bought", "billed": False, "head_stored": stored, **line})
    out["bought"].append({**brief, "written": [req["start_s"]] if stored else [], "head_stored": stored})


def _buy_one(client: Any, store: tsb.BarStore, req: dict[str, Any], *, base: dict[str, Any],
             brief: dict[str, Any], log_path: Path, out: dict[str, Any], now_s: int) -> float:
    """Buy one priced request that fits the cap, write its log lines and its repaired spans, and add it to the
    `out` lists. The `billed` line comes before any row is read. Returns the USD to add to the spend of the UTC
    day: the price when the vendor billed it (or may have), else 0.0."""
    usd = base["usd"]
    try:
        answer = client.timeseries.get_range(**req["request"])
        trades = fh.trade_rows(answer)
    except Exception as exc:  # noqa: BLE001 — recorded by code or type only, never the vendor text
        code = _not_yet_code(exc)
        if code is not None:
            _append(log_path, {**base, "result": "not_yet_available", "billed": False, "error": code})
            out["not_yet_available"].append({**brief, "code": code})
            return 0.0
        # Not verified whether the vendor billed it: the quote counts toward the cap.
        _append(log_path, {**base, "result": "vendor_error", "billed": True, "error": type(exc).__name__})
        out["vendor_error"].append({**brief, "error": type(exc).__name__})
        return usd
    # The spend is logged first: a row that cannot be built must not hide a billed purchase.
    _append(log_path, {**base, "result": "billed", "billed": True, "databento_trades": len(trades)})
    if req.get("kind") == ROLL_HEAD:
        _finish_head(answer, trades, store, req, base=base, brief=brief, log_path=log_path, out=out, now_s=now_s)
        return usd
    try:
        done = _outcome(req["root"], req, trades, now_s)
    except Exception as exc:  # noqa: BLE001 — the spend is logged above; the failure is named by type
        _append(log_path, {**base, "result": "rows_failed", "billed": False, "error": type(exc).__name__})
        out["rows_failed"].append({**brief, "error": type(exc).__name__})
        return usd
    result = "bought" if done["line"]["repaired_spans"] else "no_trades"
    if done["line"]["no_trades"] and not _symbol_resolved(answer, req["request"]["symbols"][0]):
        # An empty answer for a symbol that did not resolve is not a span with no trades (missing is not zero).
        done = _unresolved(done)
        result = "bought" if done["line"]["repaired_spans"] else "symbol_not_resolved"
        out["symbol_not_resolved"].append(brief)
    items, empty = done["items"], done["line"].get("no_trades", [])
    _append(log_path, {**base, "result": result, "billed": False, "databento_trades": len(trades), **done["line"]})
    out["no_trades"] += [{"root": req["root"], "start_s": s} for s in empty]
    if not items:
        return usd
    try:
        written = store.repair_batch(req["root"], items, expected=done["expected"])
    except Exception as exc:  # noqa: BLE001 — the spend is logged above; the failure is named by type
        _append(log_path, {**base, "result": "store_failed", "billed": False, "error": type(exc).__name__})
        out["bought"].append({**brief, "written": [], "store_failed": type(exc).__name__})
        return usd
    out["bought"].append({**brief, "written": written["written"]})
    out["changed"] += [{"root": req["root"], "start_s": s} for s in written["changed"]]
    return usd


def apply(client: Any, store: tsb.BarStore, the_plan: dict[str, Any], *, log_path: Path, cap_usd: float,
          now_s: int, budget: Budget | None = None,
          progress: Callable[[str], None] | None = None) -> dict[str, Any]:
    """Buy the planned requests newest CME day first while the spend of the UTC day stays at or below
    `cap_usd`, and write the repaired spans. A bought request gets its `billed` log line before any row is
    read, then an outcome line with `billed: false`. When `budget` has expired before a request, `apply`
    stops with no log line and counts the requests left in `left_unbought`. `progress` gets one line for each
    request that is handled."""
    out: dict[str, Any] = {"bought": [], "over_cap": [], "no_trades": [], "changed": [], "not_yet_available": [],
                           "vendor_error": [], "rows_failed": [], "symbol_not_resolved": [], "refused": None,
                           "budget_exhausted": False, "left_unbought": 0}
    if the_plan.get("refused"):
        return {**out, "refused": the_plan["refused"]}
    utc_day = _utc_day(now_s)
    spent = spent_today(log_path, utc_day)
    if spent is None:
        return {**out, "refused": "the purchase log has a line that cannot be read: the spend of today is unknown"}
    if isinstance(cap_usd, bool) or not isinstance(cap_usd, int | float) or not math.isfinite(cap_usd):
        return {**out, "refused": "the cap is not a number"}
    over = False
    ordered = sorted(the_plan["requests"], key=_buy_order)
    for i, req in enumerate(ordered):
        if budget is not None and budget.expired():
            out["budget_exhausted"], out["left_unbought"] = True, len(ordered) - i
            break
        if progress is not None:
            progress(f"buying {req['root']} {req['day']} {i + 1}/{len(ordered)}")
        usd = req["usd"]
        base, brief = _log_base(req, usd, utc_day, now_s)
        over = over or not (isinstance(usd, int | float) and math.isfinite(usd) and spent + usd <= cap_usd + _CAP_EPS)
        if over:
            _append(log_path, {**base, "result": "over_cap", "billed": False, "spent_before": spent})
            out["over_cap"].append(brief)
            continue
        spent += _buy_one(client, store, req, base=base, brief=brief, log_path=log_path, out=out, now_s=now_s)
    return out


def repair(client: Any, store: tsb.BarStore, roots: tuple[str, ...], days: list[date], *, now_s: int,
           log_path: Path, cap_usd: float, budget: Budget | None = None,
           progress: Callable[[str], None] | None = None) -> dict[str, Any]:
    """Price and buy each request in one pass, newest CME day first (MAR-297). A request is priced (free),
    checked against the cap and bought at once, so a backlog that is larger than the budget can price still
    buys. Returns `{"plan": ..., "result": ...}` in the shapes of `plan` and `apply`. The plan part holds the
    requests that were priced and handled. It has `stopped` (`budget`, `cap` or `price_error`) and
    `left_unpriced`. A request that is priced just before the budget ends is not bought and counts in
    `left_unpriced`, so `left_unbought` is 0. The first request that does not fit the cap gets one `over_cap`
    line with its price. The pass then stops (`stopped` is `cap`) and counts every later request in
    `left_unpriced`, with no log line and no vendor call. With the spend of today at the cap the run stops
    before the condition read, so `left_unpriced` may include requests on dates that are not available. A
    price that raises ends the pass with `stopped` `price_error` and `result["price_error"]` (the error type
    only), and the purchases made so far stay in the result (the CLI exits 2 then, so the owner sees a plan or entitlement error). A price that raises
    because the budget ended during its retries is a `budget` stop. The `billed` line comes before any row."""
    res: dict[str, Any] = {"bought": [], "over_cap": [], "no_trades": [], "changed": [], "not_yet_available": [],
                           "vendor_error": [], "rows_failed": [], "symbol_not_resolved": [], "refused": None,
                           "budget_exhausted": False, "left_unbought": 0, "price_error": None}
    out, found = _found(store, roots, days, now_s=now_s, log_path=log_path)
    utc_day = _utc_day(now_s)
    spent = spent_today(log_path, utc_day)
    if spent is None:
        return {"plan": out, "result": {**res, "refused": "the purchase log has a line that cannot be read: "
                                                        "the spend of today is unknown"}}
    if isinstance(cap_usd, bool) or not isinstance(cap_usd, int | float) or not math.isfinite(cap_usd):
        return {"plan": out, "result": {**res, "refused": "the cap is not a number"}}
    if not found:
        return {"plan": out, "result": res}
    stop = budget.expired if budget is not None else None
    if stop is not None and stop():
        return {"plan": {**out, "stopped": "budget", "left_unpriced": len(found)},
                "result": {**res, "budget_exhausted": True}}
    if spent >= cap_usd - _CAP_EPS:
        return {"plan": {**out, "stopped": "cap", "left_unpriced": len(found)}, "result": res}
    todo = _available(client, found, out, stop)
    if todo is None:
        return {"plan": out, "result": res}
    todo.sort(key=_buy_order)
    t0 = time.monotonic()
    for i, req in enumerate(todo):
        if budget is not None and budget.expired():
            out["stopped"], out["left_unpriced"] = "budget", len(todo) - i
            break
        request = fh.trades_request(req["code"], _iso(req["start_s"]), _iso(req["end_s"] + END_PAD_S))
        try:
            usd = fh.cost_usd(client, request, stop=stop)
        except Exception as exc:  # noqa: BLE001 — by type only: no key, no vendor text
            # A retry that `stop` ended because the budget is over is a budget stop, not a vendor failure.
            if budget is not None and budget.expired():
                out["stopped"], out["left_unpriced"] = "budget", len(todo) - i
            else:
                out["stopped"], out["left_unpriced"] = "price_error", len(todo) - i
                res["price_error"] = type(exc).__name__
            break
        if budget is not None and budget.expired():
            out["stopped"], out["left_unpriced"] = "budget", len(todo) - i
            break
        priced = {**req, "request": request, "usd": usd}
        out["requests"].append(priced)
        out["total_usd"] += usd
        if progress is not None:
            secs = budget.elapsed() if budget is not None else time.monotonic() - t0
            progress(f"priced {req['root']} {req['day']} {usd:.2f} USD, {secs:.0f} s")
        base, brief = _log_base(req, usd, utc_day, now_s)
        over = not (isinstance(usd, int | float) and math.isfinite(usd) and spent + usd <= cap_usd + _CAP_EPS)
        if over:
            _append(log_path, {**base, "result": "over_cap", "billed": False, "spent_before": spent})
            res["over_cap"].append(brief)
            out["stopped"], out["left_unpriced"] = "cap", len(todo) - i - 1
            break
        if progress is not None:
            progress(f"buying {req['root']} {req['day']} {i + 1}/{len(todo)}")
        spent += _buy_one(client, store, priced, base=base, brief=brief, log_path=log_path, out=res, now_s=now_s)
    res["budget_exhausted"] = out["stopped"] == "budget"
    return {"plan": out, "result": res}
