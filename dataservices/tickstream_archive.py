"""Bounded offline import of TickStream archive sessions into the bar store (owner decision 2026-11-01).

Why: the owner's NQ research needs 20 eligible sessions before its target, and the recent REST
`/ticks` window keeps 7 days. The archive `GET /v1/history/ticks` serves older prints. The owner
declared it included in the subscription, and asked for the official SDK
(`providers/tickstream/sdk_archive.py`).

What a run does, and only that:
  * **Plan by default.** Without `apply` it reads the store read-only and the clock. It sends no
    request and writes nothing. `scripts/tickstream_archive_import.py` is the only caller. No
    scheduler, boot hook or request path runs it.
  * **Bounded.** One root a run (`ROOTS`), whole CME trading days (`session_window`: 17:00 CT the
    evening before to 16:00 CT, `marketdata.candles.cme_day_window`), at most `MAX_SESSIONS` weekdays
    in at most `MAX_RANGE_DAYS` calendar days, not before `ARCHIVE_EARLIEST` and before the store's
    frontier. Serial requests, each with a page, row-limit, time and run budget. A request names whole
    seconds, `start` = a page start and `end` = the session close. A session is `[open, close)`.
  * **Why the whole trading day (MAR-118, owner decision 2026-11-10).** A daily bar of
    `tickstream_bars.read_bars` is `closed` only when every in-session span of its CME trading day is
    decided (`window_status`). The first import (2026-11-01) read the regular session only, 09:30-16:00
    New York. That left the other 198 spans of each day absent, so no daily bar could close. A span the
    regular-session import stored is kept as it is; a rerun over the same days fills the rest.
  * **A span with no print stays missing.** A holiday, a half day or a quiet overnight span leaves its
    daily bar `ended_unproven`, not closed. Such a day is never `already_stored`: a rerun reads it again.
  * **The vendor's `end` includes the whole end second.** This was measured on the box 2026-11-01 with
    the real SDK. On 2026-10-05, page 3 held 381 rows at or after `end` (1791230400000752 to
    1791230400998865). On 2026-09-28, page 5 held 481. Each page had `truncated` false. The docs say
    only "Range parameters are Unix seconds". A row in `[close, close + 1 s)` is after the close. It is
    dropped before the merge, counted in `end_second_rows_dropped`, and never stored or counted as a print.
  * **One contract epoch.** One `/symbols` read names the root's declared contract and its
    `contractSince` (`tickstream_tape.declared_contract`). A session that opens before it is refused
    `before_contract_epoch`, never relabelled: the archive root is one continuous series and an
    expiry is not addressable. A second read at the end must confirm the same declaration, or a
    later roll that took effect after every imported session. Otherwise nothing is written.
  * **The contract of a root with no `contractSince` (MAR-232).** GC, SI, HG, 6E and 6B declare none
    (`JOIN_ROOTS`). No `/symbols` read is made for them. Each session gets its contract by ONE of two
    methods, in this order. The session names the method in `contract_method`, and each span's reason says it.
    1. `tickstream_declaration` (`DECLARATION_RULE`). The live verifier stored a `verified` span under a
       declaration (contract C, epoch E), with E at or before the session open, and a `verified` span
       under the same declaration that ends at or after the session close. No declaration of another
       contract starts after E and before the close. The two-read rule (MAR-225)
       then names C from E to that span's end. No stored span inside the session names another contract.
       The spans carry C and E. A stored Databento bar of the day is a cross-check only (`cross_check`).
    2. `databento_daily_join` (owner decision 2026-11-21, `JOIN_RULE`). A session's open, high, low and
       close from its prints must each equal the stored Databento daily bar of that CME day
       (`databento_futures.read_daily`, 0 ticks of tolerance). Then each span carries that bar's contract,
       and the session open is its epoch.
    3. `databento_daily_join_edge_gap` (owner decision 2026-11-26, MAR-292, `JOIN_EDGE_GAP_RULE`). High and
       low equal the bar, and each differing open or close has 1 to `EDGE_GAP_MAX_S` seconds with no print
       at that edge. The session records `edge_gap_s` and the differences in ticks.
    Otherwise the session is refused `contract_not_proven` with the differences in ticks.
    A session with neither proof is refused `reference_absent` before any request. A stored span inside the
    session that names another contract than the declaration refuses it `declaration_conflict`. A run in
    which every remaining session is refused before a request is `refused`, never a pass.
  * **Every page judged before use.** The envelope must name the root and the requested window,
    carry `count` equal to its rows, a bool `truncated`, `history_clamped: false` and a present,
    null `snapshot_until`. Rows are parsed by `frames.parse_ticks_page` (an unreadable row refuses,
    a swap inside one second is kept in vendor order and counted).
  * **A row that comes back across a second** (owner decision 2026-11-20, MAR-225). It is a row earlier
    than the newest row before it on the page, in another second (`late_spans`). The vendor names no
    trade ID, so the row is not proven to be a repeat or a new print. Its whole 5-minute span is
    dropped and stays missing, named in `spans_late_row`. The other spans of the session are stored.
    Before, such a row refused the whole session (box 2026-11-20: 10 of 24 YM sessions).
    A truncated page that reaches the close and holds such a row still refuses `order_cross_second`.
    A row before the page start, or at or after `close + 1 s`, refuses `row_outside_window`. The next
    page starts at the newest row's second, and `frames.merge_tick_pages` drops the repeated rows while
    it keeps genuinely repeated prints. A truncated page that adds no row and has not reached the end
    second is a stall.
  * **When a session is complete.** There are two typed answers, in `completion`.
    `vendor_not_truncated`: the vendor answered `truncated: false` for the rest of the window.
    `truncated_page_reached_end_second`: a truncated page holds a row at or after the close. The page
    holds no row that comes back across a second. So no session row follows that row on the page.
    The docs reading recorded in `providers/tickstream/sdk_archive.py` (2026-11-01) says rows come oldest first, so the rows not
    sent are not before that row. The next page would start at the close, which is not a valid range,
    and it could hold only rows that are dropped. No request is sent. The limit: the measured order is
    not strict (153 swaps across seconds on one page). A swap that a page boundary splits is not
    visible on any page. Tick completeness stays not proven (`LIMITATIONS`).
  * **Bars, not ticks.** Each finished 5-minute span becomes 1-minute bars (`tickstream_bars.minute_bars`)
    and its rows are dropped. Raw prints are never stored, printed or logged.
  * **Additive and atomic.** A session's new spans are written in ONE transaction
    (`BarStore.record_batch`), status `rest_only`, never `verified`. A span already stored (any
    status) is kept as it is, with its bars. An in-session span with no print stays missing (absent
    is not proven quiet). A session that is not read whole writes nothing. A rerun skips stored spans.
  * **A durable, secret-free summary** per run: `<store dir>/tickstream_archive/<run_id>.json`,
    written atomically. Counts, codes and fixed reasons only.

Layering: `dataservices/` → `providers/`, `marketdata/` and the standard library.
"""
from __future__ import annotations

import json
import os
import time
import uuid
from collections import Counter
from collections.abc import Callable
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from dataservices import databento_futures as dbf
from dataservices import instruments
from dataservices import research_sources as rs
from dataservices import tickstream_bars as tb
from dataservices.tickstream_tape import TickstreamTapeRefused, declared_contract
from marketdata import candles
from marketdata.contract_identity import same_contract
from marketdata.recorder import RecorderBusy, _FeedLock
from providers.tickstream import frames, sdk_archive, transport

SUMMARY_SCHEMA = "tickstream_archive_import/1"
#: NQ (owner brief 2026-11-01), ES (owner decision 2026-11-10, MAR-118) and YM (owner order 2026-11-17,
#: MAR-225): the roots whose `/symbols` declaration carries a `contractSince`. GC, SI, HG, 6E and 6B roll
#: on a calendar and declare none.
ROOTS = ("NQ", "ES", "YM")
#: The roots whose `/symbols` declaration has no `contractSince` (MAR-232, owner decision 2026-11-21: the
#: price join). A session of these roots gets its contract from the stored Databento daily bar of its CME
#: day (`join_contract`). Box 2026-11-21: on 23 of 23 sampled days on the same contract, the last archive
#: print before 16:00 CT was equal to that bar's close. TickStream rolls before the Databento volume roll,
#: so a session in that window has a different close and is refused.
JOIN_ROOTS = ("GC", "SI", "HG", "6E", "6B")
JOIN_RULE = ("the session's open, high, low and close from the archive prints must each be equal to the stored "
             "Databento daily bar of the same CME day (futures_daily, one contract, 0 ticks of tolerance). The "
             "session then carries that bar's contract. Any difference, or no stored bar, refuses the session")
#: The longest time with no print at a session edge that explains an open or close difference (owner
#: decision 2026-11-26, MAR-292: 5 minutes). The gap must be at least 1 second.
EDGE_GAP_MAX_S = 300
JOIN_EDGE_GAP_RULE = ("the session's high and low equal the Databento daily bar (0 ticks). An open or close that "
                      f"differs is explained when the session has no print for 1 to {EDGE_GAP_MAX_S} seconds at that "
                      "edge. Any other difference refuses the session. The session records the difference in ticks")
#: The first method (MAR-232, 2026-11-24): the TickStream declaration that the live verifier confirmed.
DECLARATION_RULE = (
    "the bar store holds a verified span under the TickStream declaration (contract C, epoch E) with E at or "
    "before the session open, and a verified span under the same declaration that ends at or after the session "
    "close. No declaration of another contract starts after E and before the close, and no stored span inside "
    "the session names another contract. The session then carries C and E")
JOIN_LIMITATIONS = (
    "a session that the TickStream declaration covers carries the vendor's contract. Its epoch is the first "
    "/symbols read that named it, not a vendor date (the two-read rule, MAR-225). A /symbols read that named "
    "no contract does not end that run, and a restart continues it from the store",
    "a session that no declaration covers gets its contract from the price join to the stored Databento daily "
    "bar. Two contracts with the same open, high, low and close on one day cannot be told apart",
    "a session after TickStream rolled and before the Databento volume roll is refused when no declaration "
    "covers it: the Databento store has no daily bar of the second contract",
)
#: From March 2026 the archive's ticks are the vendor's own live capture with the exchange-reported
#: aggressor. Before, the side is inferred (docs/historical). Older sessions are out of scope.
ARCHIVE_EARLIEST = date(2026, 3, 1)
MAX_SESSIONS = 25
MAX_RANGE_DAYS = 62
PAGE_LIMIT = 100_000
#: A regular session measured 3 to 5 pages on the box (2026-11-01). A whole trading day is 23 hours.
MAX_PAGES_PER_SESSION = 40
MAX_PAGES_PER_RUN = 300
REQUEST_TIMEOUT_S = 60.0
MAX_RUN_S = 1800
SPANS_PER_SESSION = 276  # 17:00 CT to 16:00 CT, 23 hours, in 5-minute spans
METHOD = ("Tickstream(api_key, timeout, retries=0).history.ticks(symbol, start=<seconds>, "
          "end=<seconds>, limit=<rows>)")
DOCS_READ = "tick-stream.xyz/docs historical, sdks, limits, symbols; SDK 1.1.0 wheel — read 2026-11-01"
LIMITATIONS = (
    "the archive rows are REST prints only. They are NOT cross-verified with the live tape",
    "the vendor documents no trade ID or sequence number. Tick completeness cannot be proven",
    "the order of prints inside one second is the vendor's order and is not verified",
    "a session before the declared contract epoch is not imported: the archive root is one continuous "
    "series and an expiry is not addressable",
    "the session template is the CME trading day, 17:00 CT the evening before to 16:00 CT, every weekday. "
    "No exchange holiday calendar is integrated: a holiday answers no_data, and a half day or a span with no "
    "print leaves that daily bar not closed. A rerun reads such a day again",
    "a span with a row that comes back across a second is dropped. It also leaves that daily bar not closed, "
    "and a rerun drops it again",
)
#: A vendor refusal that ends only its own session. Every other refusal stops the run.
SESSION_ONLY_CODES = frozenset({"no_data"})
_US = 1_000_000


def _iso(s: int | None) -> str | None:
    return rs._iso_s(s)


def session_window(day: date) -> tuple[int, int]:
    """The CME trading day `day` as `[open, close)` in whole seconds: 17:00 CT the evening before to
    16:00 CT. The one session template of this import (`SPANS_PER_SESSION` spans)."""
    window = candles.cme_day_window(day)
    if window is None:
        raise ValueError(f"{day.isoformat()} is not a CME trading day")
    return window


def _reason(run_id: str, version: str | None, swaps: int) -> str:
    out = (f"REST /v1/history/ticks archive via the official SDK tickstream {version}, import {run_id}; "
           "NOT cross-verified with the live tape")
    if swaps:
        out += (f"; {swaps} {'print is' if swaps == 1 else 'prints are'} out of order in one second "
                "and kept in vendor order")
    return out


class _Refused(Exception):
    def __init__(self, code: str, reason: str) -> None:
        super().__init__(reason)
        self.code, self.reason = code, reason


# --- the plan ------------------------------------------------------------------------------------ #

def _validate(root: str, first: date, last: date, today: date) -> list[date]:
    if root not in ROOTS + JOIN_ROOTS:
        raise ValueError(f"root is one of {', '.join(ROOTS + JOIN_ROOTS)}")
    if first > last:
        raise ValueError("from is on or before to")
    if first < ARCHIVE_EARLIEST:
        raise ValueError(f"from is on or after {ARCHIVE_EARLIEST.isoformat()} (exchange-reported aggressor era)")
    if last >= today:
        raise ValueError("to is before today (UTC): only ended sessions are imported")
    if (last - first).days > MAX_RANGE_DAYS:
        raise ValueError(f"the range is at most {MAX_RANGE_DAYS} calendar days")
    days = rs.weekdays(first, last)
    if not days:
        raise ValueError("the range holds no weekday")
    if len(days) > MAX_SESSIONS:
        raise ValueError(f"the range holds more than {MAX_SESSIONS} weekdays")
    return days


def _stored(store: tb.BarStore | None, root: str, lo: int, hi: int) -> dict[int, str]:
    if store is None:
        return {}
    return {sp["start_s"]: sp["status"] for sp in store.spans(root, lo, hi)}


def _frontier(store: tb.BarStore | None, root: str, now_s: int) -> tuple[int, str]:
    """The newest second a session may close at, and why. The live verifier decides spans in order from
    its frontier on. A span keeps its first decision. So an import never writes after the frontier. A
    `rest_only` span is this import's own (or the REST-only backfill's) and owns no time: a root with no
    live span has no verifier, and only the pending window of a live decision bounds it."""
    last = store.last_live_span_end(root) if store is not None else None
    if last is not None:
        return last, ("the session closes after the bar store's newest span the live verifier decided. "
                      "The live verifier owns that time")
    return now_s - tb.PENDING_MAX_S, (f"the session closed less than {tb.PENDING_MAX_S // 86_400} days ago. "
                                     "A live verifier may still decide that time; no live span bounds this root")


def _refillable(store: tb.BarStore | None, root: str, lo: int, hi: int) -> dict[int, str]:
    """The failed spans of the session that this import may refill (`tb.archive_refillable`, MAR-292)."""
    return store.failed_refillable(root, lo, hi) if store is not None else {}


def _kept(store: tb.BarStore | None, root: str, lo: int, hi: int) -> dict[int, str]:
    """The stored spans of the session that a read keeps: every stored span but a refillable failed one."""
    refill = _refillable(store, root, lo, hi)
    return {s: st for s, st in _stored(store, root, lo, hi).items() if s not in refill}


def _plan_sessions(store: tb.BarStore | None, root: str, days: list[date], now_s: int) -> list[dict[str, Any]]:
    frontier, why_frontier = _frontier(store, root, now_s)
    out = []
    for day in days:
        lo, hi = session_window(day)
        stored = _stored(store, root, lo, hi)
        refill = _refillable(store, root, lo, hi)
        row = {"session_date": day.isoformat(), "open": _iso(lo), "close": _iso(hi), "open_s": lo, "close_s": hi,
               "spans_stored_before": len(stored), "stored_statuses_before": dict(sorted(Counter(stored.values()).items())),
               "spans_to_refill": len(refill)}
        if hi > frontier:
            out.append({**row, "state": "refused", "code": "after_store_frontier", "reason": why_frontier})
        elif len(stored) >= SPANS_PER_SESSION and not refill:
            out.append({**row, "state": "already_stored", "code": None,
                        "reason": "every span of the session is already decided. No request is needed"})
        else:
            out.append({**row, "state": "to_import", "code": None, "reason": None})
    return out


# --- one session --------------------------------------------------------------------------------- #

class _Budget:
    def __init__(self, max_pages: int, deadline: float, clock: Callable[[], float]) -> None:
        self.max_pages, self.deadline, self.clock = max_pages, deadline, clock
        self.pages = 0

    def exhausted(self) -> str | None:
        if self.pages >= self.max_pages:
            return f"the run page budget ({self.max_pages}) is used"
        if self.clock() >= self.deadline:
            return f"the run time budget ({MAX_RUN_S} s) is used"
        return None


def _check_envelope(body: object, root: str, start_s: int, end_s: int) -> dict:
    if not isinstance(body, dict) or not isinstance(body.get("ticks"), list):
        raise _Refused("envelope_invalid", "an archive page has no tick list")
    if body.get("symbol") != root:
        raise _Refused("symbol_mismatch", "an archive page names another symbol")
    if body.get("start") != start_s or body.get("end") != end_s:
        raise _Refused("window_mismatch", "an archive page names another window than the one requested")
    if body.get("history_clamped") is True:
        raise _Refused("history_clamped", "the vendor clamped the history window (the package window)")
    if body.get("history_clamped") is not False:
        raise _Refused("envelope_incomplete", "an archive page has no history_clamped flag")
    if "snapshot_until" not in body:
        raise _Refused("envelope_incomplete", "an archive page has no snapshot_until field")
    if body["snapshot_until"] is not None:
        raise _Refused("archive_snapshot_until", "the archive ends the range at an earlier purchase date")
    if not isinstance(body.get("truncated"), bool):
        raise _Refused("envelope_incomplete", "an archive page has no truncated flag")
    count = body.get("count")
    if isinstance(count, bool) or not isinstance(count, int) or count != len(body["ticks"]):
        raise _Refused("count_mismatch", "an archive page's count is not its number of rows")
    return body


def late_spans(rows: list[dict]) -> set[int]:
    """The spans of the rows that come back across a second: a row earlier than the newest row before it
    on the page, in another second. Pure. The vendor names no trade ID, so such a row is not proven to be
    a repeat or a new print (box 2026-11-20: YM and ES rows 11 to 41 s late, each equal to an earlier row,
    and YM rows 0.6 s late at the cash open). The whole span is dropped and stays missing."""
    out: set[int] = set()
    top = None
    for r in rows:
        if top is not None and r["ts_us"] < top and r["ts_us"] // _US != top // _US:
            out.add(tb.span_of(r["ts_us"] // _US))
        top = r["ts_us"] if top is None else max(top, r["ts_us"])
    return out


def join_contract(ohlc: dict[str, Decimal] | None, ref: dict[str, Any] | None, tick: Decimal,
                  ) -> tuple[str | None, dict[str, float] | None]:
    """The contract of a session by the price join (`JOIN_RULE`), and the differences in ticks. Pure.

    `ohlc` holds the session's open, high, low and close from its prints. `ref` is the stored Databento
    daily bar of the same CME day (`databento_futures.read_daily` row), or None. The contract is returned
    only when all four values are equal on the tick grid. Otherwise it is None."""
    if ohlc is None or ref is None:
        return None, None
    diffs = {k: (Decimal(str(ohlc[k])) - Decimal(str(ref[k]))) / tick for k in ("open", "high", "low", "close")}
    ticks = {k: float(round(v, 1)) for k, v in diffs.items()}
    if all(v == 0 for v in diffs.values()):
        return ref["contract"], ticks
    return None, ticks


def join_contract_edge_gap(ohlc: dict[str, Decimal] | None, ref: dict[str, Any] | None, tick: Decimal,
                           edges: dict[str, int] | None) -> tuple[str | None, dict[str, float] | None]:
    """The contract of a session by the edge-gap price join (`JOIN_EDGE_GAP_RULE`), and the differences in
    ticks. Pure. `edges` holds `open_gap_s` (seconds from the session open to its first print) and
    `close_gap_s` (seconds from its last print to the session close). The contract is returned when high and
    low equal the reference bar, and each differing open or close has an edge gap of 1 to `EDGE_GAP_MAX_S`
    seconds. Otherwise it is None."""
    if ohlc is None or ref is None or edges is None:
        return None, None
    diffs = {k: (Decimal(str(ohlc[k])) - Decimal(str(ref[k]))) / tick for k in ("open", "high", "low", "close")}
    ticks = {k: float(round(v, 1)) for k, v in diffs.items()}
    if diffs["high"] != 0 or diffs["low"] != 0:
        return None, ticks
    for key, gap in (("open", edges["open_gap_s"]), ("close", edges["close_gap_s"])):
        if diffs[key] != 0 and not 1 <= gap <= EDGE_GAP_MAX_S:
            return None, ticks
    return ref["contract"], ticks


def declared_run(runs: list[dict[str, Any]], window_contracts: set[str], lo: int, hi: int,
                 ) -> tuple[dict[str, Any] | None, str | None]:
    """The TickStream declaration that covers the session `[lo, hi)` (`DECLARATION_RULE`), and a conflict
    reason. Pure. `runs` is `BarStore.declared_runs`. `window_contracts` holds the contracts that stored spans
    inside the session name. Returns (run, None) when one run covers the session, (None, reason) when a
    covering run meets another contract inside the session, and (None, None) when no run covers it."""
    cover = [r for r in runs if r["contract_since_s"] <= lo and r["confirmed_through_s"] >= hi]
    if not cover:
        return None, None
    run = max(cover, key=lambda r: r["contract_since_s"])
    if len({r["contract"] for r in cover}) > 1:
        return None, "two TickStream declarations with different contracts cover the session"
    # A declaration of another contract that starts after E and before the close: the runtime may have
    # continued (C, E) over a restart (`tickstream_runtime._first_observed`), so the run is not proven unbroken.
    later = sorted({r["contract"] for r in runs if r["contract"] != run["contract"]
                    and run["contract_since_s"] < r["contract_since_s"] < hi})
    if later:
        return None, (f"a TickStream declaration of {', '.join(later)} starts after the declared "
                      f"{run['contract']} and before the session close")
    other = window_contracts - {run["contract"]}
    if other:
        return None, (f"a stored span inside the session names {', '.join(sorted(other))}, not the declared "
                      f"{run['contract']}")
    return run, None


def _read_session(sdk_client: Any, root: str, lo: int, hi: int, *, contract: str | None, since: int | None,
                  stored: dict[int, str], run_id: str, version: str | None, now_s: int,
                  budget: _Budget, page_limit: int) -> dict[str, Any]:
    """The whole session through `history.ticks`, page by page, into span items (bars only). It also
    returns the session's open, high, low and close (`ohlc`), from every print it read: the price join of
    `JOIN_ROOTS` needs them. A root of `JOIN_ROOTS` passes `contract` None. Its caller sets the contract."""
    pending: dict[int, list[dict]] = {s: [] for s in range(lo, hi, tb.SPAN_S)}
    swaps: Counter[int] = Counter()
    late: set[int] = set()
    items: list[tuple[dict, list[dict]]] = []
    first_ts = last_ts = None
    ohlc: dict[str, Any] | None = None
    stats: dict[str, Any] = {"pages": 0, "prints": 0, "spans_new": 0, "spans_kept": 0, "spans_empty": 0,
                             "spans_late_row": [], "swaps_in_second": 0, "end_second_rows_dropped": 0}

    def finish(upto_s: int) -> None:
        for s in [s for s in pending if s + tb.SPAN_S <= upto_s]:
            rows = pending.pop(s)
            if s in stored:
                stats["spans_kept"] += 1
            elif s in late:             # a stored span is kept above, and is not named here
                stats["spans_late_row"].append(_iso(s))
            elif not rows:
                stats["spans_empty"] += 1
            else:
                stats["spans_new"] += 1
                stats["swaps_in_second"] += swaps[s]
                items.append(({"start_s": s, "end_s": s + tb.SPAN_S, "status": "rest_only",
                               "reason": _reason(run_id, version, swaps[s]), "contract": contract,
                               "contract_since_s": since, "live_prints": None, "rest_prints": len(rows),
                               "decided_at_s": now_s}, tb.minute_bars(rows, contract)))

    tail: list[dict] = []
    page_start = lo
    while True:
        if stats["pages"] >= MAX_PAGES_PER_SESSION:
            raise _Refused("session_page_cap", f"the session needs more than {MAX_PAGES_PER_SESSION} pages")
        why = budget.exhausted()
        if why:
            raise _Refused("run_budget_exhausted", why)
        budget.pages += 1
        stats["pages"] += 1
        body = _check_envelope(sdk_archive.history_ticks(sdk_client, root, page_start, hi, limit=page_limit),
                               root, page_start, hi)
        page = frames.parse_ticks_page(body)
        if page["kind"] != "ticks_page":
            raise _Refused("envelope_invalid", "an archive page has no tick list")
        if page["rejected"]:
            raise _Refused("rows_rejected", f"{page['rejected']} unreadable archive row(s)")
        rows = page["rows"]
        if any(not page_start * _US <= r["ts_us"] < (hi + 1) * _US for r in rows):
            raise _Refused("row_outside_window", "an archive row lies outside the requested window")
        # Owner decision 2026-11-20 (MAR-225): a row that comes back across a second taints only its own span.
        page_late = late_spans(rows)
        late |= page_late
        inside = [r for r in rows if r["ts_us"] < hi * _US]
        stats["end_second_rows_dropped"] += len(rows) - len(inside)
        new = frames.merge_tick_pages(tail, inside)
        # A next page restarts at the whole second, so a swap split across pages is inside one page
        # again and carries the parser's flag (tests/test_tickstream_archive.py).
        for r in new:
            s = tb.span_of(r["ts_us"] // _US)
            pending[s].append(r)
            swaps[s] += "out_of_order_in_second" in r["flags"]
            # The open is the earliest print (the first one in vendor order on a tie). The close is the
            # latest print (the last one in vendor order on a tie).
            p = r["price"]
            if ohlc is None:
                ohlc = {"open": p, "high": p, "low": p, "close": p}
                first_ts = last_ts = r["ts_us"]
                continue
            ohlc["high"], ohlc["low"] = max(ohlc["high"], p), min(ohlc["low"], p)
            if r["ts_us"] < first_ts:
                ohlc["open"], first_ts = p, r["ts_us"]
            if r["ts_us"] >= last_ts:
                ohlc["close"], last_ts = p, r["ts_us"]
        stats["prints"] += len(new)
        if not page["truncated"]:
            stats["completion"] = "vendor_not_truncated"
            finish(hi)
            break
        if len(inside) < len(rows):     # why this is complete: the module docstring
            if page_late:
                raise _Refused("order_cross_second", "a truncated archive page that reached the close went "
                               "back across a second, so the rows not sent are not proven to be after it")
            stats["completion"] = "truncated_page_reached_end_second"
            finish(hi)
            break
        if not new:
            raise _Refused("stalled", "a truncated archive page added no new print (one second holds more than a page)")
        top_s = max(r["ts_us"] for r in rows) // _US
        tail = [r for r in tail + new if r["ts_us"] // _US == top_s]
        finish(top_s)
        page_start = top_s
    if stats["prints"] == 0:
        raise _Refused("no_data", "the archive holds no print for the session (a holiday or a gap)")
    # The edge gaps in whole seconds: the first print after the open, the close after the last print.
    edges = None if first_ts is None else {"open_gap_s": max(0, first_ts // _US - lo),
                                           "close_gap_s": max(0, hi - 1 - last_ts // _US)}
    return {**stats, "items": items, "ohlc": ohlc, "edges": edges}


# --- a run --------------------------------------------------------------------------------------- #

def _write_summary(directory: Path, summary: dict[str, Any]) -> str:
    directory.mkdir(parents=True, exist_ok=True)
    final = directory / f"{summary['run_id']}.json"
    tmp = directory / f".{summary['run_id']}.json.tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as fh:
        json.dump(summary, fh, indent=2, sort_keys=True)
        fh.write("\n")
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, final)
    return final.name


def _declaration(root: str, fetch_symbols: Callable[[], str]) -> dict[str, Any]:
    try:
        decl = declared_contract(root, fetch_symbols=fetch_symbols)
    except TickstreamTapeRefused as exc:
        raise _Refused("declaration_unavailable", str(exc)) from None
    return {"contract": decl["contract"], "contract_since_s": decl["contract_since_s"],
            "contract_since": _iso(decl["contract_since_s"])}


def run(root: str, first: date, last: date, *, apply: bool = False, now_s: int | None = None,
        store_path: Path | None = None, fetch_symbols: Callable[[], str] = transport.fetch_symbols,
        make_client: Callable[[], Any] | None = None, clock: Callable[[], float] = time.monotonic,
        max_pages_run: int = MAX_PAGES_PER_RUN, page_limit: int = PAGE_LIMIT,
        reference_path: Path | None = None) -> dict[str, Any]:
    """One run (module docstring). Returns the summary. Raises ValueError only for invalid arguments.
    `reference_path` is the Databento daily store of the price join (`JOIN_ROOTS` only)."""
    now = int(time.time()) if now_s is None else now_s
    days = _validate(root, first, last, datetime.fromtimestamp(now, tz=UTC).date())
    joined = root in JOIN_ROOTS
    join_tick: Decimal | None = None
    tick_refusal: instruments.Refusal | None = None
    if joined:  # the tick of the contract join is the master's; a refusal ends the run before any request
        got_tick = instruments.tick_size(root)
        if isinstance(got_tick, instruments.Refusal):
            tick_refusal = got_tick
        else:
            join_tick = got_tick
    if isinstance(page_limit, bool) or not 1 <= page_limit <= sdk_archive.HISTORY_MAX_LIMIT:
        raise ValueError(f"page_limit is 1..{sdk_archive.HISTORY_MAX_LIMIT}")
    path = Path(store_path) if store_path is not None else tb.default_path()
    run_id = f"tsa_{uuid.uuid4().hex[:16]}"
    started = clock()
    version = sdk_archive.sdk_version()
    summary: dict[str, Any] = {
        "schema": SUMMARY_SCHEMA, "run_id": run_id, "mode": "apply" if apply else "plan", "root": root,
        "range": {"from": first.isoformat(), "to": last.isoformat(), "weekdays": len(days)},
        "started_at": _iso(now), "ok": False, "outcome": None, "reason": None,
        "provenance": {"endpoint": sdk_archive.ENDPOINT, "method": METHOD, "docs": DOCS_READ,
                       "sdk": {"distribution": sdk_archive.SDK_DISTRIBUTION, "version_pinned": sdk_archive.SDK_VERSION,
                               "version_installed": version},
                       "status_written": "rest_only", "source_name": tb.SOURCE_REST_ONLY, "cross_verified": False},
        "bounds": {"max_sessions": MAX_SESSIONS, "max_range_days": MAX_RANGE_DAYS,
                   "archive_earliest": ARCHIVE_EARLIEST.isoformat(), "page_limit": page_limit,
                   "max_pages_per_session": MAX_PAGES_PER_SESSION, "max_pages_per_run": max_pages_run,
                   "request_timeout_s": REQUEST_TIMEOUT_S, "max_run_s": MAX_RUN_S, "sdk_retries": 0,
                   "session_window": "the CME trading day, 17:00-16:00 America/Chicago, [open, close) in whole seconds"},
        "declaration": {"start": None, "end": None, "epoch_constraint": None},
        "requests": {"history_ticks": 0, "symbols": 0},
        "sessions": [], "limitations": list(LIMITATIONS) + (list(JOIN_LIMITATIONS) if joined else [])}
    if tick_refusal is not None:
        summary.update(outcome="refused", refusal_code=f"instrument_master_{tick_refusal.reason}",
                       reason=f"the instrument master refuses {root} ({tick_refusal.reason}): {tick_refusal.detail}")
        return _finish(summary, None)
    refs: dict[str, dict[str, Any]] = {}
    if joined:
        ref = dbf.read_daily(root, days[0], days[-1], path=reference_path)
        refs = {r["date"]: r for r in ref["rows"]} if ref.get("ok") else {}
        summary["contract_rule"] = {"rule": "tickstream_declaration_then_databento_daily_join",
                                    "methods": {"tickstream_declaration": DECLARATION_RULE,
                                                "databento_daily_join": JOIN_RULE},
                                    "declarations": [],
                                    "text": f"first, {DECLARATION_RULE}. Otherwise, {JOIN_RULE}",
                                    "reference": {"provider": ref.get("provider"), "series": ref.get("series"),
                                                  "close_basis": ref.get("close_basis"), "ok": bool(ref.get("ok")),
                                                  "reason": ref.get("reason"), "days": len(refs)},
                                    "tick": str(float(join_tick))}
    lock = None
    try:
        if not apply:
            with tb.read_snapshot(path) as ro:
                summary["sessions"], _ = _assign_method(summary, _plan_sessions(ro, root, days, now), refs,
                                                        joined, ro, root)
            if not any(s["state"] == "to_import" for s in summary["sessions"]) and any(
                    s.get("code") in PRE_REQUEST_CODES for s in summary["sessions"]):
                summary.update(outcome="refused", reason=_absent_reason(summary))
                return _finish(summary, None)
            summary.update(outcome="planned",
                           reason="plan only: no request was sent and nothing was written. Add --apply to import")
            return _finish(summary, None)
        path.parent.mkdir(parents=True, exist_ok=True)
        out_dir = path.parent / "tickstream_archive"
        lock = _FeedLock(path.parent / "tickstream_archive.lock")
        try:
            lock.acquire()
        except RecorderBusy:
            lock = None
            summary.update(outcome="refused", reason="another archive import is running on this store")
            return _finish(summary, None)
        store = tb.BarStore(path)
        plan, declared = _assign_method(summary, _plan_sessions(store, root, days, now), refs, joined, store, root)
        summary["sessions"] = plan
        todo = [s for s in plan if s["state"] == "to_import"]
        if not todo and any(s.get("code") in PRE_REQUEST_CODES for s in plan):
            summary.update(outcome="refused", reason=_absent_reason(summary))
            return _finish(summary, out_dir)
        if not todo:
            summary.update(outcome="nothing_to_do", reason="no session in the range needs an import")
            return _finish(summary, out_dir)
        try:
            sdk_client = (make_client or (lambda: sdk_archive.client(timeout_s=REQUEST_TIMEOUT_S)))()
        except sdk_archive.ArchiveError as exc:
            summary.update(outcome="refused", reason=exc.reason, refusal_code=exc.code)
            return _finish(summary, out_dir)
        if joined:
            # No `/symbols` read: the declaration names no epoch for these roots (MAR-232).
            decl = {"contract": None, "contract_since_s": None}
            summary["declaration"]["epoch_constraint"] = f"first, {DECLARATION_RULE}. Otherwise, {JOIN_RULE}"
        else:
            summary["requests"]["symbols"] += 1
            try:
                decl = _declaration(root, fetch_symbols)
            except _Refused as exc:
                summary.update(outcome="refused", reason=exc.reason, refusal_code=exc.code)
                return _finish(summary, out_dir)
            summary["declaration"]["start"] = decl
            summary["declaration"]["epoch_constraint"] = (
                f"{root} is declared {decl['contract']} since {decl['contract_since']}. A session that opens "
                "before it belongs to another contract epoch and is not imported. The archive root is one "
                "continuous series and an expiry is not addressable")
        budget = _Budget(max_pages_run, started + MAX_RUN_S, clock)
        read: list[tuple[dict, dict]] = []
        stop: str | None = None
        for sess in todo:
            if stop:
                sess.update(state="not_attempted", code="run_stopped", reason=stop)
                continue
            if not joined and sess["open_s"] < decl["contract_since_s"]:
                sess.update(state="refused", code="before_contract_epoch",
                            reason=f"the session opens before {decl['contract']} became the declared contract")
                continue
            before = budget.pages
            try:
                got = _read_session(sdk_client, root, sess["open_s"], sess["close_s"], contract=decl["contract"],
                                    since=decl["contract_since_s"],
                                    stored=_kept(store, root, sess["open_s"], sess["close_s"]),
                                    run_id=run_id, version=version, now_s=now, budget=budget, page_limit=page_limit)
            except sdk_archive.ArchiveError as exc:
                sess.update(state="refused", code=exc.code, reason=exc.reason, vendor_status=exc.status,
                            requires=exc.requires, pages=budget.pages - before)
                if exc.code not in SESSION_ONLY_CODES:
                    stop = f"the run stopped after a refusal of an earlier session ({exc.code})"
                continue
            except _Refused as exc:
                sess.update(state="refused" if exc.code != "run_budget_exhausted" else "incomplete",
                            code=exc.code, reason=exc.reason, pages=budget.pages - before)
                if exc.code == "run_budget_exhausted":
                    stop = exc.reason
                continue
            except Exception as exc:  # noqa: BLE001 — an unexpected fault ends the run; its type only
                sess.update(state="refused", code="read_failed", pages=budget.pages - before,
                            reason=f"the session read failed ({type(exc).__name__})")
                stop = "the run stopped after an unexpected read failure"
                continue
            finally:
                summary["requests"]["history_ticks"] = budget.pages
            if joined:
                day = sess["session_date"]
                ref_bar = refs.get(day)
                joined_contract, ticks = join_contract(got["ohlc"], ref_bar, join_tick)
                if joined_contract is None and declared.get(day) is None:
                    joined_contract, ticks = join_contract_edge_gap(got["ohlc"], ref_bar, join_tick,
                                                                    got.get("edges"))
                    if joined_contract is not None:
                        sess["contract_method"] = "databento_daily_join_edge_gap"
                        sess["edge_gap_s"] = got["edges"]
                sess.update(pages=got["pages"], prints=got["prints"])
                if ref_bar is not None:
                    sess.update(reference_contract=ref_bar["contract"], differences_ticks=ticks)
                run_d = declared.get(day)
                if run_d is not None:
                    contract, since = run_d["contract"], run_d["contract_since_s"]
                    sess["cross_check"] = _cross_check(joined_contract, ref_bar, contract, day)
                    note = (f"contract {contract} declared by TickStream /symbols from {_iso(since)}, confirmed by "
                            f"the live verifier through {_iso(run_d['confirmed_through_s'])}")
                elif joined_contract is None:
                    sess.update(state="refused", code="contract_not_proven",
                                reason=(f"the session's open, high, low and close are not all equal to the Databento "
                                        f"daily bar of {ref_bar['contract']}. Nothing of it is written"))
                    continue
                else:
                    contract, since = joined_contract, sess["open_s"]
                    exact = sess.get("contract_method") != "databento_daily_join_edge_gap"
                    note = (f"contract {contract} proven by an exact open, high, low and close join to the "
                            f"Databento daily bar of {day}" if exact else
                            f"contract {contract} proven by a high and low join to the Databento daily bar of "
                            f"{day}, with an edge gap that explains the open or close ({ticks})")
                sess["contract"] = contract
                _label(got["items"], contract, since, note)
            sess.update(state="read", pages=got["pages"], prints=got["prints"], spans_new=got["spans_new"],
                        spans_kept=got["spans_kept"], spans_empty=got["spans_empty"],
                        spans_late_row=got["spans_late_row"],
                        swaps_in_second=got["swaps_in_second"],
                        end_second_rows_dropped=got["end_second_rows_dropped"], completion=got["completion"])
            read.append((sess, got))
        if read:
            why = None
            if not joined:
                summary["requests"]["symbols"] += 1
                try:
                    end_decl = _declaration(root, fetch_symbols)
                except _Refused as exc:
                    end_decl = None
                    why = f"the declaration could not be re-read at the end ({exc.reason}). Nothing was written"
                else:
                    last_close = max(s["close_s"] for s, _ in read)
                    same = ((end_decl["contract"], end_decl["contract_since_s"])
                            == (decl["contract"], decl["contract_since_s"]))
                    why = None if same or end_decl["contract_since_s"] >= last_close else (
                        "the declaration changed to an epoch that starts before an imported session closed. "
                        "Nothing was written")
                summary["declaration"]["end"] = end_decl
            stop = stop or why
            for sess, got in read:
                if why:
                    sess.update(state="not_written", code="declaration_not_confirmed", reason=why)
                    continue
                try:
                    written = store.refill_batch(root, got["items"])
                except Exception as exc:  # noqa: BLE001 — a store fault: this session rolled back
                    sess.update(state="not_written", code="store_write_failed",
                                reason=f"the bar store write failed ({type(exc).__name__}). The session rolled back")
                    stop = stop or "a store write failed"
                    continue
                sess.update(state="stored", spans_written=written,
                            spans_lost_to_concurrent_writer=len(got["items"]) - written)
        states = Counter(s["state"] for s in summary["sessions"])
        bad = states["refused"] + states["incomplete"] + states["not_attempted"] + states["not_written"]
        summary["outcome"] = "complete" if not bad else "partial" if states["stored"] else "refused"
        summary["reason"] = stop or ("every planned session was stored or is already stored" if not bad else
                                     "some sessions were refused. Each one names its code and reason")
        summary["after"] = _after(store, root, days)
        return _finish(summary, out_dir)
    finally:
        if lock is not None:
            lock.release()


#: The codes that refuse a `JOIN_ROOTS` session before any request.
PRE_REQUEST_CODES = frozenset({"reference_absent", "declaration_conflict"})


def _assign_method(summary: dict[str, Any], plan: list[dict[str, Any]], refs: dict[str, dict[str, Any]],
                   joined: bool, store: tb.BarStore | None, root: str,
                   ) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]]]:
    """Name the contract method of each `JOIN_ROOTS` session to import (module docstring), or refuse it
    before any request. Returns the plan and the covering declaration per session date."""
    declared: dict[str, dict[str, Any]] = {}
    if not joined:
        return plan, declared
    runs = store.declared_runs(root) if store is not None else []
    summary["contract_rule"]["declarations"] = [
        {"contract": r["contract"], "contract_since": _iso(r["contract_since_s"]),
         "confirmed_through": _iso(r["confirmed_through_s"])} for r in runs]
    for sess in plan:
        if sess["state"] != "to_import":
            continue
        lo, hi = sess["open_s"], sess["close_s"]
        inside = {sp["contract"] for sp in store.spans(root, lo, hi) if sp["contract"]} if store is not None else set()
        run_d, conflict = declared_run(runs, inside, lo, hi)
        if conflict:
            sess.update(state="refused", code="declaration_conflict", contract_method=None,
                        reason=f"{conflict}, so the contract cannot be proven")
        elif run_d is not None:
            declared[sess["session_date"]] = run_d
            sess["contract_method"] = "tickstream_declaration"
        elif sess["session_date"] in refs:
            sess["contract_method"] = "databento_daily_join"
        else:
            sess.update(state="refused", code="reference_absent", contract_method=None,
                        reason=("no TickStream declaration covers the session and no Databento daily bar of this "
                                "CME day is stored, so the contract cannot be proven"))
    return plan, declared


def _cross_check(joined_contract: str | None, ref_bar: dict[str, Any] | None, contract: str, day: str) -> str:
    """How the price join compares with a declared contract. A label only: it never refuses the session."""
    if ref_bar is None:
        return "reference_absent"
    if joined_contract is not None and same_contract(joined_contract, contract, reference=date.fromisoformat(day)):
        return "join_equal"
    return "join_differs"


def _absent_reason(summary: dict[str, Any]) -> str:
    if any(s.get("code") == "declaration_conflict" for s in summary["sessions"]):
        return ("every session to import was refused before a request. Each one names its code and reason "
                "(reference_absent or declaration_conflict)")
    ref = summary["contract_rule"]["reference"]
    if not ref["ok"]:
        return (f"the Databento daily store could not serve the range ({ref['reason']}), and no TickStream "
                "declaration covers a session to import. No contract can be proven")
    return ("no session to import has a TickStream declaration or a stored Databento daily bar, so no contract "
            "can be proven")


def _label(items: list[tuple[dict, list[dict]]], contract: str, since_s: int, note: str) -> None:
    """Give every span and bar of a `JOIN_ROOTS` session its proven contract and epoch, and name the method in
    the span reason. A declared session keeps the declaration's epoch. A joined session's epoch is the session
    open: the join proves the contract for the whole session and no earlier. The research snapshot needs an
    epoch at or before the span start (`research_history._check_span`)."""
    for span, bars in items:
        span["contract"], span["contract_since_s"] = contract, since_s
        span["reason"] += f"; {note}"
        for bar in bars:
            bar["contract"] = contract


def _after(store: tb.BarStore, root: str, days: list[date]) -> dict[str, Any]:
    """Store counts after the run, per session: how many spans are decided and with which status.
    A count, not an admission: the research snapshot judges the rows."""
    full = 0
    for day in days:
        lo, hi = session_window(day)
        statuses = [sp["status"] for sp in store.spans(root, lo, hi)]
        full += len(statuses) == SPANS_PER_SESSION and all(s in ("rest_only", "verified", tb.REPAIRED, tb.NO_TRADES) for s in statuses)
    return {"sessions_with_every_span_rest_only_or_verified": full,
            "basis": "span statuses read from the bar store after the run. Admission is the research snapshot's"}


def _finish(summary: dict[str, Any], out_dir: Path | None) -> dict[str, Any]:
    """Totals and refusal counts, then the summary file when `out_dir` is given (apply runs)."""
    summary["ok"] = summary["outcome"] in ("planned", "nothing_to_do", "complete")
    for s in summary["sessions"]:
        s.pop("open_s", None)
        s.pop("close_s", None)
    totals = Counter(s["state"] for s in summary["sessions"])
    summary["totals"] = {"sessions": len(summary["sessions"]), **dict(sorted(totals.items())),
                         "spans_written": sum(s.get("spans_written", 0) for s in summary["sessions"]),
                         "prints_read": sum(s.get("prints", 0) for s in summary["sessions"])}
    summary["refusals"] = dict(sorted(Counter(s["code"] for s in summary["sessions"] if s.get("code")).items()))
    summary["summary_file"] = f"{summary['run_id']}.json" if out_dir is not None else None
    if out_dir is not None:
        _write_summary(out_dir, summary)
    return summary
