"""Turning an issued GO into tracked positions, and a closed position into a labeled row.

Pure and I/O-free. The *state machine* that decides *"has price reached this level"* lives in
`services.entry_monitor._next_status` and is reused verbatim — this module only decides what
to track, when time runs out, and what a finished track is called.

**Every rule here is PRE-REGISTERED** (`docs/vision.md` §5). The numbers below were chosen on
reasoning, before any data existed, and are deliberately not tunable from the UI: picking a
trailing rule or a horizon by trying several IS a search, and this repo has already measured
what a search costs (`DSR(registry)` 0.005 — every apparent edge evaporated once the search
that found it was charged for). If one of these constants is ever changed, the record before
and after the change is two different studies and must not be pooled.

**Two fill models, deliberately.** The same signal is tracked twice:

  * `zone`   — price must trade into the published entry zone, like a resting limit order.
               Faithful to the plan; a signal that never fills produces no trade.
  * `signal` — entered at the price at the moment the GO fired, like a market order.
               Never loses a sample; measures the *call* rather than the *plan*.

Neither is "the right one". The gap between them is the interesting number: it prices what
the entry zones are actually worth, which no single-model tracker can answer.
"""
from __future__ import annotations

import json

# --- pre-registered constants (see the module docstring before changing any of these) ----- #

#: Bars a signal may wait unfilled before the setup is abandoned as stale. Only meaningful for
#: the `zone` model — the `signal` model fills at issue by construction.
UNFILLED_MAX_BARS = 5

#: Vertical barrier: bars a filled position may run before it is closed at market. 20 matches
#: the horizon `walkforward`/`selector` already use, so these outcomes are comparable with the
#: existing studies instead of being a fourth incompatible unit.
OPEN_MAX_BARS = 20

#: Trailing rule, in full: when the first target is banked, the stop moves to the entry price.
#: One rule, no parameter, and it maps onto the `target1_hit` transition that already exists.
#: An ATR-trail would introduce a multiplier, and a multiplier is a knob, and a knob is a search.
BREAKEVEN_AT_T1 = True

FILL_MODELS = ("zone", "signal")

#: Statuses the shared state machine treats as still-running.
OPEN_STATUSES = ("waiting", "triggered", "target1_hit")
#: Statuses that mean the position was actually entered (so time-in-trade is counted).
FILLED_STATUSES = ("triggered", "target1_hit")


def parse_plan(detail: str | dict | None) -> dict | None:
    """Extract the frozen entry plan from a `signal_events.detail` snapshot.

    Returns `{direction, zone_low, zone_high, stop, target, target2, signal_price}` or None
    when the snapshot is absent or unusable. **A signal with no usable plan is not tracked at
    all** rather than tracked against invented levels — the same rule as a factor with no data
    casting no vote. `notify._plan_snapshot` already returns None when the plan failed, so an
    untracked GO means "the engine published no levels", which is itself worth counting.
    """
    if isinstance(detail, str):
        try:
            detail = json.loads(detail)
        except (ValueError, TypeError):
            return None
    if not isinstance(detail, dict):
        return None
    direction = str(detail.get("direction") or "").upper()
    if direction not in ("LONG", "SHORT"):
        return None
    entry = detail.get("entry")
    if not isinstance(entry, dict):
        return None
    lo, hi = _num(entry.get("low")), _num(entry.get("high"))
    if lo is None or hi is None:
        return None
    if lo > hi:
        lo, hi = hi, lo
    targets = detail.get("targets")
    targets = targets if isinstance(targets, list) else []
    t1 = _num(targets[0]) if len(targets) > 0 else None
    t2 = _num(targets[1]) if len(targets) > 1 else None
    stop = _num(detail.get("stop"))
    # A plan with no stop cannot be tracked to a barrier — it has no loss side, so every
    # outcome would be a win-or-timeout and the record would flatter the system by omission.
    if stop is None or t1 is None:
        return None
    return {"direction": direction, "zone_low": lo, "zone_high": hi, "stop": stop,
            "target": t1, "target2": t2, "signal_price": _num(detail.get("last_price"))}


#: Why an issued GO is on the record WITHOUT a tracked position. Pre-registered here, beside the
#: tracking rules, because "which GOs count" is part of the measurement, not a display detail.
#:   no_plan       — the engine published no usable levels (no stop / no target / no zone)
#:   continuation  — a GO still standing at the day rollover, re-stamped onto the new day
#:                   (`carried_over` in its detail). The engine issued it ONCE; its FIRST issue
#:                   is already on the record (tracked, or not_tracked with its own reason — a
#:                   plan-less GO that stands overnight was never tracked on either day), and
#:                   tracking the re-stamp would count one market move twice and weight
#:                   long-standing GOs by how many midnights they saw.
#:   missed_window — issued after the record started, but first seen by the tracker past
#:                   `_MAX_ISSUE_AGE_H` (the tracker was down). A gap in the record, stated.
NOT_TRACKED_REASONS = ("no_plan", "continuation", "missed_window", "reissue")


def _same_level(a, b) -> bool:
    fa, fb = _num(a), _num(b)
    return fa is not None and fb is not None and abs(fa - fb) <= 1e-9 * max(1.0, abs(fa), abs(fb))


def reissue_of(symbol: str | None, plan: dict, open_tracks: list[dict]) -> dict | None:
    """The open track a new GO merely RE-ISSUES, or None when it is a new trade.

    Owner decision B (2026-09-27): a GO re-issued while its trade is still open is the same
    trade, not a new one — it joins the record as a `reissue` entry instead of opening tracks
    that would count one idea many times (the box record held ~10 identical USDCHF LONG tracks,
    events 831–849, and 128 GOs on GC=F). SAME TRADE = same symbol, same direction, same stop
    (the track's ORIGINAL stop, before any breakeven move) and same first target, while a
    track of it is still open. Entry and the second target may drift; a new stop or a new first
    target is a new trade. Going forward only: tracks already on the record are untouched.
    """
    sym = str(symbol or "").upper()
    for t in open_tracks or []:
        if (str(t.get("symbol") or "").upper() == sym
                and str(t.get("direction") or "").upper() == plan.get("direction")
                and _same_level(t.get("original_stop", t.get("stop")), plan.get("stop"))
                and _same_level(t.get("target"), plan.get("target"))):
            return t
    return None


def is_continuation(detail: str | dict | None) -> bool:
    """Whether a `signal_events.detail` marks a standing GO re-stamped at the day rollover
    (`notify._with_carry`). Only an explicit `carried_over: true` counts — an unreadable
    detail is NOT a continuation, so a parse failure can never hide a real new issue."""
    if isinstance(detail, str):
        try:
            detail = json.loads(detail)
        except (ValueError, TypeError):
            return False
    return isinstance(detail, dict) and detail.get("carried_over") is True


def tracks_from_signal(event: dict, plan: dict) -> list[dict]:
    """Both tracked positions for one issued signal — one per fill model.

    The `zone` track starts `waiting` (price has to come to it). The `signal` track starts
    already `triggered` at the issue price, with a zero-width zone so the shared state machine
    treats it as filled. Both carry the identical stop/targets, so any difference in their
    outcomes is attributable to the fill and nothing else.
    """
    base = {
        "signal_event_id": event.get("id"),
        "symbol": str(event.get("symbol") or "").upper(),
        "asset": event.get("asset"),
        "direction": plan["direction"],
        "stop": plan["stop"], "original_stop": plan["stop"],
        "target": plan["target"], "target2": plan["target2"],
        "issued_at": event.get("ts"),
        "signal_price": plan.get("signal_price"),
        "score": event.get("score"), "conviction": event.get("conviction"),
        "confidence": event.get("confidence"),
        "bars_seen": 0, "breakeven": 0,
    }
    zone = {**base, "fill_model": "zone", "status": "waiting",
            "zone_low": plan["zone_low"], "zone_high": plan["zone_high"],
            "entry_price": None, "triggered_at": None}
    # The signal-model fill price: the issue-time price when the snapshot carried one, else the
    # zone midpoint. Never invented from a later quote — that would be lookahead.
    px = plan.get("signal_price")
    if px is None:
        px = (plan["zone_low"] + plan["zone_high"]) / 2.0
    signal = {**base, "fill_model": "signal", "status": "triggered",
              "zone_low": px, "zone_high": px,
              "entry_price": px, "triggered_at": event.get("ts")}
    return [zone, signal]


def breakeven_stop(track: dict) -> float | None:
    """The stop after the first target is banked, or None to leave it alone.

    Moves to the entry price — see `BREAKEVEN_AT_T1`. Returns None when the rule is off, the
    entry is unknown, or the stop is *already* at-or-better than breakeven, so this can only
    ever tighten a stop and never loosen one (loosening a stop after a partial would turn a
    recorded loss into a bigger one and is the exact shape of a record that flatters itself).
    """
    if not BREAKEVEN_AT_T1:
        return None
    entry = _num(track.get("entry_price"))
    stop = _num(track.get("stop"))
    if entry is None:
        return None
    if stop is not None:
        better = stop >= entry if (track.get("direction") or "").upper() == "LONG" else stop <= entry
        if better:
            return None
    return entry


def timeout_status(track: dict) -> str | None:
    """`expired` (never filled in time), `timeout` (filled, ran out of bars), or None.

    Time is counted in `bars_seen` — distinct dates on which the tracker actually observed a
    price — not in wall-clock days. Weekends, holidays and provider gaps must not age a
    position that had no chance to move, and a cadence change to the scheduler must not
    silently redefine the horizon.
    """
    bars = int(track.get("bars_seen") or 0)
    status = track.get("status")
    if status == "waiting":
        return "expired" if bars >= UNFILLED_MAX_BARS else None
    if status in FILLED_STATUSES:
        return "timeout" if bars >= OPEN_MAX_BARS else None
    return None


#: Terminal statuses → the triple-barrier label recorded in `trade_outcomes.barrier`.
#: `expired` and `invalidated` both mean "never became a position"; they are kept distinct
#: because one ran out of time and the other was proven wrong before it filled, and collapsing
#: them would hide how often the engine's zones are simply never reached.
TERMINAL_STATUSES = ("target_hit", "stopped", "invalidated", "expired", "timeout")


def label_track(track: dict, *, exit_price: float | None = None) -> dict | None:
    """A finished track → the labeled `trade_outcomes` row (without `pnl_pct`, which the
    service fills using the ledger's single implementation). None while still running.

    `exit_price` is required for `timeout` (closed at market, so the price is whatever the
    monitor last saw) and ignored otherwise — every other exit happens *at a published level*,
    and recording it at the level rather than at an observed tick is what keeps the record
    reproducible from the frozen plan alone.
    """
    status = (track.get("status") or "").lower()
    if status not in TERMINAL_STATUSES:
        return None
    stop, target, target2 = (_num(track.get("stop")), _num(track.get("target")),
                             _num(track.get("target2")))
    entry = _num(track.get("entry_price"))
    if status == "target_hit":
        exit_, barrier = (target2, "target2") if target2 is not None else (target, "target")
    elif status == "stopped":
        # A stop that was moved to breakeven is labeled as such: recording it as a plain `stop`
        # would misreport a scratch as a full loss, and the trailing rule's whole effect would
        # be invisible in the ledger it is supposed to be measured in.
        exit_ = stop
        barrier = "breakeven" if int(track.get("breakeven") or 0) else "stop"
    elif status == "timeout":
        exit_, barrier = _num(exit_price), "timeout"
    else:                                   # invalidated / expired — never filled
        exit_, barrier = None, status
    return {
        "source": "auto_signal", "ref": str(track.get("id")),
        "symbol": track.get("symbol"), "asset": track.get("asset"),
        "direction": track.get("direction"),
        "entry_price": entry, "exit_price": exit_, "stop": stop,
        "target": target2 if target2 is not None else target,
        "barrier": barrier,
        "entry_ts": track.get("triggered_at"), "exit_ts": track.get("closed_at"),
        "detail": {"fill_model": track.get("fill_model"),
                   "signal_event_id": track.get("signal_event_id"),
                   "issued_at": track.get("issued_at"),
                   "zone_low": track.get("zone_low"), "zone_high": track.get("zone_high"),
                   "target1": target, "target2": target2,
                   "original_stop": _num(track.get("original_stop")),
                   "breakeven": bool(int(track.get("breakeven") or 0)),
                   "bars_seen": int(track.get("bars_seen") or 0),
                   "score": track.get("score"), "conviction": track.get("conviction")},
    }


def _num(x) -> float | None:
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if v == v else None  # drop NaN
