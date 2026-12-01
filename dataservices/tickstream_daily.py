"""Contract-scale daily futures bars from the TickStream bar store (MAR-118, owner decision 2026-11-10).

Why: the index futures had no price of their own on the daily path since brief 76 R6. An ETF stand-in
served NQ and ES (`market.futures_history`, stamped as a substitute, removed by MAR-119), and every other
root had none.
The owner decided that TickStream becomes the futures price path for NQ and ES. Since MAR-190 group 2 it
is the default daily source of the futures entry plan (the setting `futures_price_provider` was removed).

What a bar is, and is not:
  * **One CME trading day**, 17:00 CT the evening before to 16:00 CT (`marketdata.candles.cme_day_window`),
    built by `tickstream_bars.read_bars` from the stored 1-minute bars. It is served only when the day is
    `closed` (every in-session span verified) or `closed_rest_only` (every span covered, some by the
    archive import or the REST-only backfill, not cross-verified). Any other day is omitted and named in
    `omitted`: absent is not quiet, and a thin day is never filled.
  * **Its close is the last trade of the day, not the exchange settlement.** `close_basis` says so.
  * **An edge gap of `EDGE_GAP_MAX_MIN` minutes or less is admitted and marked** (owner decision
    2026-11-26, MAR-292). Box 2026-11-26, NQ, ES and YM, 74 days: every day whose first and last minute
    are stored equals the Databento daily bar exactly. Every day that differs misses 1 to 4 minutes at
    the open or 1 to 3 at the close. Such a day carries `_edge_gap` (`open_min`, `close_min`,
    `bound_min`), and its open and close are the first and last stored trade. A longer edge gap omits
    the day as `edge_gap`.
  * **A day with 1 to `UNPROVEN_SPANS_MAX` undecided in-session spans is served and marked**
    `_unproven_spans` (`spans`, `bound`), when no span of it failed (owner decision 2026-11-26, MAR-292).
    Its status stays `ended_unproven`, and its prices come from the stored minutes. More undecided spans
    omit the day. This applies to every reader of this series, the entry plan included.
  * **A day with a span that the archive refilled after a vendor loss event is served and marked**
    `_upstream_gap` (`spans`, the count of such spans). Owner decision 2026-11-26 (MAR-292).
  * **A `no_trades` span is a decided span with no trade** (MAR-292). Databento shows no trade in it, for
    example after a holiday halt (2026-11-26, NQ, ES and YM halted at 12:00 CT). A served day with such
    spans carries `_no_trade_spans` (`spans`). A leading or trailing run of them is not an edge gap: the
    edge gap is measured from the first and to the last span that is not `no_trades`. A day whose every
    in-session span is `no_trades` has no bar and is in `omitted` as `no_trades`.
  * **One declared contract a bar** (`contract`). The root is the vendor's unadjusted front-month
    continuous series. A day whose minutes fall in two contracts is `roll_partial` and is omitted. The
    first bar of a new contract carries `_roll_before: True`: a return across it mixes two contracts
    and is not a price move. A reader that computes a return reads that flag.
    A roll day with a stored Databento head is served (MAR-297). The roll point is the start of the first
    5-minute span whose stored contract is the new one. The bar is the head minutes plus the new-contract minutes from the
    roll point. The old contract's minutes are never read. The status, the unproven-span rule and the
    close-side edge rule cover `[roll point, day end)` only. The row carries `_roll_head` and lists
    `databento-trades` in `_sources`. A head with no trades, or a first head minute later than
    `EDGE_GAP_MAX_MIN` after the session start, omits the day as `roll_head_thin`. So does a head that ends
    before the roll point, or whose last minute is more than `EDGE_GAP_MAX_MIN` before it. A day with no head
    stays `roll_partial`.
  * **The store decides what exists.** The feed runtime keeps the live roots; the archive import adds
    whole days (`tickstream_archive`). A root with nothing stored answers no rows, and `reason` says so.
    The store keeps `rest_only` spans beyond `KEEP_DAYS` (`BarStore.prune`), so an imported history stays.
  * **Reads the store only.** No vendor request, no key, nothing written. One SQLite read per call.

Layering: `dataservices/` → `marketdata/` and the standard library. The one reader is `services/entry._futures_bars`,
for the operator's own entry plan only (`_bars_for` passes no other caller's read here). `market.futures_history`
does not read this series: the verdict readers compute on the stored Databento series (MAR-230 decisions of
2026-11-20, MAR-256). The entry monitor does not read it: a closed day is not a current price.
"""
from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from dataservices import tickstream_bars as tb
from marketdata import candles

#: The provider stamp of a served row: the same names the entry plan's intraday bars carry.
SOURCE_VERIFIED = tb.SOURCE_VERIFIED
SOURCE_REST_ONLY = tb.SOURCE_REST_ONLY
SERIES = "vendor_continuous_front"
CLOSE_BASIS = "last_trade"
#: The roots the owner selected (2026-11-10). Each declares a `contractSince` in `/symbols`.
ROOTS = ("NQ", "ES")
_SERVED = ("closed", "closed_rest_only")
#: The longest run of minutes with no stored bar at the session open or close that a served day may
#: have (owner decision 2026-11-26, MAR-292). A longer gap omits the day.
EDGE_GAP_MAX_MIN = 5
#: The most in-session 5-minute spans with no stored decision that a served day may have, of 276 (owner
#: decision 2026-11-26, MAR-292). Such a day is marked `_unproven_spans`. More spans, or any failed span,
#: omit the day.
UNPROVEN_SPANS_MAX = 6
#: The reason text of a span that the archive refilled after a vendor loss event (`tb.refill_batch`). A served
#: day with such a span carries `_upstream_gap` (`spans`): TickStream support (2026-11-23) says the lost prints
#: are not in REST either, so the day may lack prints (owner decision 2026-11-26, MAR-292).
UPSTREAM_REFILL = f"{tb.REFILLED_NOTE}{tb.LOSS_EVENT_PREFIX}"
#: The `omitted` reason of a CME day whose every in-session span is `no_trades` (MAR-292).
NO_TRADES_DAY = "Databento shows no trade in any in-session span of the day"


class NoDailySeries(RuntimeError):
    """The TickStream daily series has nothing to serve for a root, and why: the store's own reason (absent
    store, a store fault, no CME day in the range, no closed day). It is a typed refusal (`kind`), so a
    reader degrades it and never answers HTTP 500; it is not a provider in trouble, so it never counts
    toward a breaker; and its message is the reader's note, so "no closed day" is never shown as
    "provider throttled"."""
    kind = "no_daily_series"
    counts_toward_breaker = False
    user_facing = True

    def __init__(self, root: str, reason: str) -> None:
        super().__init__(f"TickStream daily series, {root}: {reason}")
        self.root = root
        self.reason = reason


def root_of(symbol: str) -> str:
    """`NQ=F` or `NQ` → `NQ`."""
    raw = (symbol or "").strip().upper()
    return raw[:-2] if raw.endswith("=F") else raw


def _provider(bar: dict[str, Any]) -> str:
    """The source name of a served day. A day of repaired spans only names Databento trades (MAR-297)."""
    if bar.get("source") == tb.SOURCE_REPAIRED:
        return tb.SOURCE_REPAIRED
    return SOURCE_VERIFIED if bar["status"] == "closed" else SOURCE_REST_ONLY


def _row(bar: dict[str, Any], day: date, roll_before: bool) -> dict[str, Any]:
    return {"date": day.isoformat(), "open": float(bar["open"]), "high": float(bar["high"]),
            "low": float(bar["low"]), "close": float(bar["close"]), "volume": float(bar["volume"]),
            "contract": bar["contract"], "trades": bar["trades"],
            "_provider": _provider(bar),
            "_status": bar["status"], "_series": SERIES, "_close_basis": CLOSE_BASIS,
            **({"_roll_before": True} if roll_before else {})}


def read_daily(symbol: str, first: date, last: date, *, now_s: int | None = None,
               path: Path | None = None, roots: tuple[str, ...] = ROOTS) -> dict[str, Any]:
    """The served daily bars of `symbol` for the trading days `first..last`, oldest first, and what was
    not served. `rows` is empty with a `reason` when the root is not selected, the store is absent or no
    day in the range is closed. Never raises for a store fault: `ok: False` and its type.
    `roots` is the selected roots: the entry plan keeps `ROOTS`, the daily recorder passes all of its
    roots (`scripts/tickstream_daily_record.py`, MAR-292)."""
    root = root_of(symbol)
    base: dict[str, Any] = {"root": root, "from": first.isoformat(), "to": last.isoformat(), "rows": [],
                            "omitted": [], "contracts": [], "series": SERIES, "close_basis": CLOSE_BASIS}
    if root not in roots:
        return {**base, "ok": False, "reason": f"{root} is not a TickStream daily root ({', '.join(roots)})"}
    if first > last:
        return {**base, "ok": False, "reason": "from is on or before to"}
    store_path = Path(path) if path is not None else tb.default_path()
    if not store_path.exists():
        return {**base, "ok": False, "reason": "the TickStream bar store does not exist on this box"}
    now = int(datetime.now(UTC).timestamp()) if now_s is None else now_s
    lo = next((w[0] for w in (candles.cme_day_window(d) for d in _days(first, last)) if w), None)
    hi = next((w[1] for w in (candles.cme_day_window(d) for d in reversed(_days(first, last))) if w), None)
    if lo is None or hi is None:
        return {**base, "ok": False, "reason": "the range holds no CME trading day"}
    try:
        with tb.read_snapshot(store_path) as ro:
            bars = tb.read_bars(ro, root, candles.DAILY, lo, hi, now_s=now) if ro is not None else []
            minutes = ro.bars(root, lo, hi) if ro is not None else []
            minute_starts = [b["start_s"] for b in minutes]
            all_spans = ro.spans(root, lo, hi) if ro is not None else []
            roll_inputs = {}
            for bar in bars:
                if ro is not None and bar["status"] == "roll_partial":
                    found = _roll_inputs(ro, root, bar, all_spans)
                    if found:
                        roll_inputs[bar["start_s"]] = found
            # A repaired span keeps the old reason text, but its lost prints were replaced (MAR-297).
            loss_refills = [sp["start_s"] for sp in all_spans
                            if sp["status"] != tb.REPAIRED and UPSTREAM_REFILL in (sp["reason"] or "")]
            repairs = [sp["start_s"] for sp in all_spans if sp["status"] == tb.REPAIRED]
            span_status = {sp["start_s"]: sp["status"] for sp in all_spans}
    except Exception as exc:  # noqa: BLE001 — a store fault: its type only, never a path
        return {**base, "ok": False, "reason": f"the bar store read failed ({type(exc).__name__})"}
    rows: list[dict[str, Any]] = []
    omitted: list[dict[str, Any]] = []
    previous: str | None = None
    for bar in bars:
        day = candles.cme_trading_day(bar["start_s"])
        if day is None:
            continue
        head_open_min: int | None = None
        if bar["status"] == "roll_partial" and bar["start_s"] in roll_inputs:
            head, roll, head_bars = roll_inputs[bar["start_s"]]
            head_open_min = (head_bars[0]["start_s"] - bar["start_s"]) // 60 if head_bars else None
            head_close_min = (roll - 60 - head_bars[-1]["start_s"]) // 60 if head_bars else None
            if (not head["trades"] or head_open_min is None or head_open_min > EDGE_GAP_MAX_MIN
                    or head["end_s"] != roll or head_close_min > EDGE_GAP_MAX_MIN):
                omitted.append({"date": day.isoformat(), "status": "roll_head_thin",
                                "reason": "the Databento head of the roll day has no trade, or its first "
                                          f"trade is later than {EDGE_GAP_MAX_MIN} minutes after the open, or it "
                                          f"ends more than {EDGE_GAP_MAX_MIN} minutes before the roll point"})
                continue
            merged = _roll_day_bar(bar, head, roll, head_bars, minutes, all_spans, now)
            if merged is not None:
                bar = merged
        undecided = 0
        if bar["status"] == "ended_unproven" and bar["contract"]:
            inside = [sp for sp in all_spans if sp["end_s"] > bar["start_s"] and sp["start_s"] < bar["end_s"]]
            failed, count = tb.span_tally(inside, bar["start_s"], bar["end_s"])
            if not failed and 1 <= count <= UNPROVEN_SPANS_MAX:
                undecided = count
        if (bar["status"] in _SERVED or undecided) and bar["contract"]:
            gap = _edge_gap(minute_starts, *_trim_no_trades(span_status, bar["start_s"], bar["end_s"]))
            if "_roll_head" in bar:
                gap = {**gap, "open_min": head_open_min}      # the open side is the head's, not the roll point's
            if max(gap["open_min"], gap["close_min"]) > EDGE_GAP_MAX_MIN:
                omitted.append({"date": day.isoformat(), "status": "edge_gap",
                                "reason": f"the session edge has no stored minute for longer than "
                                          f"{EDGE_GAP_MAX_MIN} minutes (open {gap['open_min']} min, "
                                          f"close {gap['close_min']} min)"})
                continue
            row = _row(bar, day, previous is not None and bar["contract"] != previous)
            if "_roll_head" in bar:
                row["_roll_head"] = bar["_roll_head"]
                row["_sources"] = bar["_sources"]
            if gap["open_min"] or gap["close_min"]:
                row["_edge_gap"] = gap
            refilled = sum(1 for s in loss_refills if bar["start_s"] <= s < bar["end_s"])
            if refilled:
                row["_upstream_gap"] = {"spans": refilled}
            repaired = sum(1 for s in repairs if bar["start_s"] <= s < bar["end_s"])
            if repaired:
                row["_repaired"] = {"spans": repaired}
            no_trades = sum(1 for s, st in span_status.items()
                            if st == tb.NO_TRADES and bar["start_s"] <= s < bar["end_s"])
            if no_trades:
                row["_no_trade_spans"] = {"spans": no_trades}
            if undecided:
                row["_unproven_spans"] = {"spans": undecided, "bound": UNPROVEN_SPANS_MAX}
            rows.append(row)
            previous = bar["contract"]
        else:
            omitted.append({"date": day.isoformat(), "status": bar["status"], "reason": bar.get("reason")})
    with_bar = {candles.cme_trading_day(bar["start_s"]) for bar in bars}
    for d in _days(first, last):
        window = candles.cme_day_window(d)
        if d not in with_bar and window is not None and window[1] <= now and _all_no_trades(span_status, *window):
            omitted.append({"date": d.isoformat(), "status": tb.NO_TRADES, "reason": NO_TRADES_DAY})
    omitted.sort(key=lambda o: o["date"])
    contracts = sorted({r["contract"] for r in rows})
    out = {**base, "rows": rows, "omitted": omitted, "contracts": contracts, "ok": bool(rows)}
    if not rows:
        out["reason"] = "no closed trading day of the root in the range: each day is listed in omitted"
    return out


def _roll_inputs(ro: tb.BarStore, root: str, bar: dict[str, Any],
                 spans: list[dict[str, Any]]) -> tuple[dict[str, Any], int, list[dict[str, Any]]] | None:
    """The stored head of a `roll_partial` day, its roll point and its minutes, or None. The roll point is
    the start of the first 5-minute span of the day whose stored contract is the head's (MAR-297)."""
    day = candles.cme_trading_day(bar["start_s"])
    head = ro.roll_head(bar["root"], day.isoformat()) if day is not None else None
    if head is None:
        return None
    new = [sp["start_s"] for sp in spans
           if bar["start_s"] <= sp["start_s"] < bar["end_s"] and sp["contract"] == head["contract"]]
    if not new:
        return None
    roll = min(new)
    return head, roll, ro.roll_head_bars(root, head["contract"], bar["start_s"], roll)


def _roll_day_bar(bar: dict[str, Any], head: dict[str, Any], roll: int, head_bars: list[dict[str, Any]],
                  minutes: list[dict[str, Any]], all_spans: list[dict[str, Any]], now: int) -> dict[str, Any] | None:
    """The day bar of a roll day: the head minutes plus the new-contract minutes from the roll point.
    The status covers `[roll, day end)` only. None when a minute after the roll point is of another contract."""
    post = [m for m in minutes if roll <= m["start_s"] < bar["end_s"]]
    if not post or any(m["contract"] != head["contract"] for m in post):
        return None
    inside = [sp for sp in all_spans if sp["end_s"] > roll and sp["start_s"] < bar["end_s"]]
    status, reason = tb.window_status(inside, roll, bar["end_s"], now_s=now)
    source = tb._source(status, inside, roll, bar["end_s"])
    every = head_bars + post
    return {**bar, "start_s": roll, "contract": head["contract"], "status": status, "reason": reason,
            "source": source, "open": every[0]["open"], "high": max(b["high"] for b in every),
            "low": min(b["low"] for b in every), "close": post[-1]["close"],
            "volume": sum(b["volume"] for b in every), "trades": sum(b["trades"] for b in every),
            "_roll_head": {"contract": head["contract"], "start_s": head["start_s"], "end_s": head["end_s"],
                           "trades": head["trades"]},
            "_sources": tb._sources(source, 1)}


def _trim_no_trades(span_status: dict[int, str], start_s: int, end_s: int) -> tuple[int, int]:
    """The window `[start_s, end_s)` without its leading and trailing runs of `no_trades` spans (MAR-292).
    An `outside_session` span neither stops a run nor counts. Any other span, or no span, stops it."""
    starts = list(range(start_s - start_s % tb.SPAN_S, end_s, tb.SPAN_S))
    lo, hi = start_s, end_s
    for s in starts:
        st = span_status.get(s)
        if st == tb.NO_TRADES:
            lo = s + tb.SPAN_S
        elif st != "outside_session":
            break
    for s in reversed(starts):
        st = span_status.get(s)
        if st == tb.NO_TRADES:
            hi = s
        elif st != "outside_session":
            break
    return lo, max(lo, hi)


def _all_no_trades(span_status: dict[int, str], start_s: int, end_s: int) -> bool:
    """True when the window has an in-session span and each in-session span of it is `no_trades`."""
    in_session = [s for s in range(start_s - start_s % tb.SPAN_S, end_s, tb.SPAN_S)
                  if tb.in_session(max(s, start_s), min(s + tb.SPAN_S, end_s))]
    return bool(in_session) and all(span_status.get(s) == tb.NO_TRADES for s in in_session)


def _edge_gap(minute_starts: list[int], start_s: int, end_s: int) -> dict[str, int]:
    """The minutes with no stored bar at the open and at the close of the window `[start_s, end_s)`.
    `minute_starts` is the sorted start of every stored 1-minute bar of the read."""
    inside = [s for s in minute_starts if start_s <= s < end_s]
    if not inside:
        span = (end_s - start_s) // 60
        return {"open_min": span, "close_min": span, "bound_min": EDGE_GAP_MAX_MIN}
    return {"open_min": (inside[0] - start_s) // 60, "close_min": (end_s - 60 - inside[-1]) // 60,
            "bound_min": EDGE_GAP_MAX_MIN}


def day_window(day: date) -> tuple[int, int] | None:
    """The CME trading day `day` as a half-open UTC window, or None for a weekend day."""
    return candles.cme_day_window(day)


def last_closed_day(now_s: int, settle_s: int) -> date:
    """The newest CME trading day whose close is `settle_s` or more before `now_s`."""
    d = datetime.fromtimestamp(now_s, tz=UTC).date() + timedelta(days=1)
    while True:
        w = candles.cme_day_window(d)
        if w is not None and w[1] + settle_s <= now_s:
            return d
        d -= timedelta(days=1)


def newest_contract_run(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The served rows of the newest contract only. The series is the vendor's unadjusted front month: a
    row flagged `_roll_before` starts a new contract, and a level, return, swing or ATR built across it
    would carry the calendar spread as if it were a move. The reader of the series (the entry plan) takes
    this run, as the intraday path keeps
    one contract (`services/entry._tickstream_bars`). The run is short right after a roll: that is a
    thin sample, named by the readers' own minimums, never filled from the contract before."""
    for i in range(len(rows) - 1, -1, -1):
        if rows[i].get("_roll_before"):
            return rows[i:]
    return rows


def _days(first: date, last: date) -> list[date]:
    out, d = [], first
    while d <= last:
        out.append(d)
        d = date.fromordinal(d.toordinal() + 1)
    return out
