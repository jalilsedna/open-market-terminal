"""How deep is the TickStream tick archive for each root on THIS key? A bounded, read-only measurement.

Why (owner decision 2026-11-10, MAR-118): the futures price path needs daily history for 6E, 6B, GC,
ES and NQ. The vendor's pages disagree about what a package serves (the pricing page names NQ history
only; the historical page lists other roots from other dates; a range past the package window is
"clamped, not refused"). A build on a guess can be useless for four of the five roots. This module
measures it.

What a run does, and only that:
  * **One `/symbols` read** names each root's declared contract and `contractSince`.
  * **A fixed ladder of probes per root** (`LADDER_DAYS` calendar days before today). Each probe is ONE
    `history.ticks` call for `WINDOW_S` seconds at `PROBE_UTC` on the weekday at or before that date,
    with `limit=PROBE_LIMIT`. The hour is inside the US cash session in winter and in summer, so each
    of the roots trades in it on a business day.
  * **One fallback** for a probe with no print (an empty answer, or the vendor's `no_data` code; a
    holiday is the usual cause): the weekday before. A second such answer stays `no_prints`.
  * **Serial requests, SDK retries off** (`providers/tickstream/sdk_archive.py`), at most
    `MAX_REQUESTS` a run. It writes nothing and stores nothing.
  * **It stops early.** A 401 or a 429 stops the run. A 403 stops that root. `FAILURES_STOP` failed reads
    in a row (network, timeout) stop the run. The steps not asked are `not_attempted`.

What an answer says, and what it does not:
  * `served`: the vendor answered the requested window, `history_clamped` is false, `snapshot_until` is
    null and at least one print lies in it. The archive reaches that date for this root on this key.
    These are the conditions the archive import accepts (`tickstream_archive._check_envelope`).
  * `snapshot_limited`: as `served`, but `snapshot_until` is set. The archive import refuses such a page.
  * `clamped`: `history_clamped` is true. That date is outside the package window.
  * `no_prints`: the vendor answered, not clamped, and no print lies in the window on two weekdays.
    This is NO evidence either way: missing is not zero.
  * `refused`: the vendor refused the read. Its stable code is kept (for example a 403 with `requires`).
  * `failed`: the read itself failed (network, timeout, an answer that is not JSON). No evidence.
  * `invalid`: the envelope does not name the root and the window asked for. Nothing is read from it.
  * `deepest_served_days` is the deepest ladder step that is `served`. The true depth is at least that.
    An upper bound comes only from `shallowest_clamped_days`. This module never states an exact first
    date. `inconsistent` is true when a clamped step is shallower than a served step.
  * A served probe proves prints at one minute of one day. It does not prove a complete history.
    `prints_in_window` stops at `PROBE_LIMIT`: it is not a measure of activity.

The output holds counts, codes, dates, timestamps and a contract code that matches `_CONTRACT`. It
never holds a key, a price, a raw print or a vendor message.
"""
from __future__ import annotations

import re
from collections.abc import Callable
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

from providers.tickstream import frames, sdk_archive

SCHEMA = "tickstream_history_probe/1"
#: The owner's five futures (`AGENTS.md`, MAR-35), and YM, SI and HG of the live feed (MAR-225).
ROOTS = ("6E", "6B", "GC", "ES", "NQ", "YM", "SI", "HG")
#: Calendar days before today. 7 = inside the recent REST window; the rest step out to 7 years.
LADDER_DAYS = (7, 30, 60, 90, 180, 365, 730, 1825, 2555)
#: 15:00 UTC = 10:00 New York in winter, 11:00 in summer: the US cash session in both.
PROBE_UTC = time(15, 0)
WINDOW_S = 60
PROBE_LIMIT = 50
REQUEST_TIMEOUT_S = 30.0
#: One `/symbols` read, and two calls a ladder step at most (the probe and its fallback).
MAX_REQUESTS = 1 + 2 * len(ROOTS) * len(LADDER_DAYS)
#: Failed reads in a row (not refusals) that stop the run.
FAILURES_STOP = 3
#: `ArchiveError` codes that are our own reading of a failed call, not a vendor refusal.
FAILED_CODES = frozenset({"network_error", "not_json", "read_failed", "unknown_error"})
#: The vendor's code for a range with no data (`tickstream_archive.SESSION_ONLY_CODES`).
NO_DATA_CODE = "no_data"
_CONTRACT = re.compile(r"[A-Z0-9]{1,12}")
_US = 1_000_000

Fetch = Callable[[str, int, int, int], object]


def probe_day(today: date, days_back: int) -> date:
    """The weekday at or before `today - days_back`."""
    day = today - timedelta(days=days_back)
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day


def _previous_weekday(day: date) -> date:
    day -= timedelta(days=1)
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day


def _window(day: date) -> tuple[int, int]:
    start = int(datetime.combine(day, PROBE_UTC, tzinfo=UTC).timestamp())
    return start, start + WINDOW_S


def judge(body: object, root: str, start_s: int, end_s: int) -> dict[str, Any]:
    """One archive answer → `{status, ...}` (module docstring). Pure."""
    if not isinstance(body, dict) or not isinstance(body.get("ticks"), list):
        return {"status": "invalid", "reason": "the answer has no tick list"}
    if body.get("symbol") != root:
        return {"status": "invalid", "reason": "the answer names another symbol"}
    clamped = body.get("history_clamped")
    if clamped is True:
        return {"status": "clamped", "reason": "the vendor clamped the range (the package window)"}
    if clamped is not False:
        return {"status": "invalid", "reason": "the answer has no history_clamped flag"}
    if body.get("start") != start_s or body.get("end") != end_s:
        return {"status": "invalid", "reason": "the answer names another window than the one requested"}
    inside = sorted(ts for row in body["ticks"]
                    if isinstance(row, dict) and isinstance(ts := row.get("ts"), int)
                    and not isinstance(ts, bool) and start_s * _US <= ts < end_s * _US)
    until = body.get("snapshot_until", "absent")
    readable_until = until is None or (isinstance(until, int) and not isinstance(until, bool))
    out: dict[str, Any] = {"rows": len(body["ticks"]), "prints_in_window": len(inside),
                           "truncated": body.get("truncated") if isinstance(body.get("truncated"), bool) else None,
                           "snapshot_until": until if readable_until else "unreadable"}
    if not inside:
        return {**out, "status": "no_prints",
                "reason": "the vendor answered and no print lies in the window: no evidence either way"}
    out = {**out, "first_print_us": inside[0], "last_print_us": inside[-1]}
    if until is not None:
        why = ("the answer has no snapshot_until field" if until == "absent"
               else "snapshot_until is not null")
        return {**out, "status": "snapshot_limited", "reason": f"{why}: the archive import refuses such a page"}
    return {**out, "status": "served"}


class _Run:
    """The run's request budget and its early stops."""

    def __init__(self, budget: int) -> None:
        self.budget, self.failures, self.stop = budget, 0, None


#: The run state for a caller that probes its own roots (`dataservices/source_rule_audit.py`, MAR-230).
RunState = _Run


def _ask(fetch: Fetch, root: str, day: date, run_state: _Run, root_stop: list[str]) -> dict[str, Any]:
    start_s, end_s = _window(day)
    base = {"day": day.isoformat(), "start_s": start_s, "end_s": end_s}
    for why in (run_state.stop, root_stop[0] if root_stop else None,
                "the request budget of the run is spent" if run_state.budget <= 0 else None):
        if why:
            return {**base, "status": "not_attempted", "reason": why}
    run_state.budget -= 1
    try:
        body = fetch(root, start_s, end_s, PROBE_LIMIT)
    except sdk_archive.ArchiveError as exc:
        if exc.code == NO_DATA_CODE:
            run_state.failures = 0
            return {**base, "status": "no_prints", "code": exc.code,
                    "reason": "the vendor answered no_data for the window: no evidence either way"}
        # A set HTTP status is a vendor answer: a refusal, whatever its code (`sdk_archive._call` maps an
        # odd vendor code to `unknown_error` and keeps the status). Only a read with no status failed.
        refused = isinstance(exc.status, int) and not isinstance(exc.status, bool) and exc.status != 0
        if not refused and exc.code in FAILED_CODES:
            run_state.failures += 1
            if run_state.failures >= FAILURES_STOP:
                run_state.stop = f"{FAILURES_STOP} reads in a row failed: the run stopped"
            return {**base, "status": "failed", "code": exc.code}
        run_state.failures = 0
        if exc.status in (401, 429):
            run_state.stop = f"the vendor answered {exc.status}: the run stopped"
        elif exc.status == 403:
            root_stop.append(f"the vendor answered 403 for {root}: the root stopped")
        return {**base, "status": "refused", "code": exc.code, "http_status": exc.status,
                "requires": exc.requires}
    run_state.failures = 0
    return {**base, **judge(body, root, start_s, end_s)}


def probe_root(root: str, today: date, fetch: Fetch, run_state: _Run) -> dict[str, Any]:
    """The ladder for one root."""
    steps = []
    root_stop: list[str] = []
    for days_back in LADDER_DAYS:
        day = probe_day(today, days_back)
        answer = _ask(fetch, root, day, run_state, root_stop)
        if answer["status"] == "no_prints":
            second = _ask(fetch, root, _previous_weekday(day), run_state, root_stop)
            answer = {**second, "first_try": {"day": answer["day"], "status": "no_prints"}}
        steps.append({"days_back": days_back, **answer})
    served = [s["days_back"] for s in steps if s["status"] == "served"]
    clamped = [s["days_back"] for s in steps if s["status"] == "clamped"]
    return {"root": root, "steps": steps,
            "deepest_served_days": max(served) if served else None,
            "shallowest_clamped_days": min(clamped) if clamped else None,
            "inconsistent": bool(served and clamped and min(clamped) < max(served)),
            "undecided_days": [s["days_back"] for s in steps if s["status"] not in ("served", "clamped")]}


def declarations(body: object) -> dict[str, dict[str, Any]]:
    """Each root's `/symbols` declaration: `{contract, contract_since_s}` or a named gap. Pure."""
    rows = body.get("futures") if isinstance(body, dict) else body
    refs = [r for r in (frames.parse_symbol_ref(x) for x in (rows if isinstance(rows, list) else []))
            if r.get("kind") == "symbol_ref"]
    out: dict[str, dict[str, Any]] = {}
    for root in ROOTS:
        found = {(r.get("contract"), r.get("contract_since_s")) for r in refs if r["symbol"] == root}
        if len(found) != 1:
            out[root] = {"declared": False, "reason": "the root is not in /symbols" if not found
                         else "/symbols holds more than one declaration of the root"}
            continue
        contract, since = next(iter(found))
        readable = isinstance(contract, str) and _CONTRACT.fullmatch(contract) is not None
        out[root] = {"declared": readable and since is not None,
                     "contract": contract if readable else None, "contract_since_s": since}
        if contract and not readable:
            out[root]["reason"] = "the contract code is not upper-case letters and digits"

    return out


def run(*, today: date | None = None, fetch: Fetch | None = None,
        symbols: Callable[[], object] | None = None,
        progress: Callable[[dict[str, Any]], None] | None = None) -> dict[str, Any]:
    """Probe every root. `fetch` and `symbols` default to the official SDK through `sdk_archive`.
    `progress` gets each root's result when it is complete, so an interrupted run keeps what it read."""
    today = today or datetime.now(UTC).date()
    summary: dict[str, Any] = {"schema": SCHEMA, "today": today.isoformat(), "roots": list(ROOTS),
                               "ladder_days": list(LADDER_DAYS), "probe_utc": PROBE_UTC.isoformat(),
                               "window_s": WINDOW_S, "max_requests": MAX_REQUESTS,
                               "sdk_version": sdk_archive.sdk_version()}
    if fetch is None or symbols is None:
        try:
            sdk_client = sdk_archive.client(timeout_s=REQUEST_TIMEOUT_S)
        except sdk_archive.ArchiveError as exc:
            return {**summary, "ok": False, "code": exc.code, "reason": exc.reason}
        fetch = fetch or (lambda root, s, e, limit: sdk_archive.history_ticks(sdk_client, root, s, e, limit=limit))
        symbols = symbols or (lambda: sdk_archive.symbols(sdk_client))
    run_state = _Run(MAX_REQUESTS - 1)
    try:
        summary["declarations"] = declarations(symbols())
    except sdk_archive.ArchiveError as exc:
        summary["declarations"] = {"ok": False, "code": exc.code}
    summary["results"] = []
    for root in ROOTS:
        result = probe_root(root, today, fetch, run_state)
        summary["results"].append(result)
        if progress is not None:
            progress(result)
    summary["requests_sent"] = MAX_REQUESTS - run_state.budget
    summary["stopped"] = run_state.stop
    summary["ok"] = all(not r["undecided_days"] and not r["inconsistent"] for r in summary["results"])
    return summary
