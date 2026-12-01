"""Session & week rhythm — deterministic timing context (no data, no prediction).

The trading week and day have a rhythm: Monday *evaluates*, Tue–Thu *execute*, Friday
*closes out*; within a day Tokyo sets the tone, London confirms, New York delivers the
final word — with the London/NY **golden overlap** (08:30–10:30 CT) the highest-conviction
window. This module turns "where are we in that rhythm" into a small, auditable read + a
**conviction modifier** the rest of the system can weigh a setup by.

Purely time/calendar based — **never directional**. It says *how much conviction to put
behind a setup*, not which way to trade. Advisory heuristic, not a proven edge; surfaced
as context and (opt-in, later) a non-directional confidence nudge. All times in Central
Time with DST handled via `zoneinfo`. Pure / I-O-free — unit-tested.
"""
from __future__ import annotations

from datetime import datetime, time, timedelta

from marketdata import cme_hours

_CT = cme_hours.CT

# Session windows in CT (start, end); Tokyo crosses midnight.
_SESSIONS: dict[str, tuple[time, time]] = {
    "Tokyo": (time(19, 0), time(1, 0)),
    "London": (time(2, 30), time(10, 30)),
    "New York": (time(8, 30), time(15, 0)),
}
_GOLDEN = (time(8, 30), time(10, 30))       # London/NY overlap — highest volume
_NY_LUNCH = (time(11, 30), time(12, 30))    # reduced participation

# weekday() → (regime, base conviction factor, one-line role)
_DAY_REGIME: dict[int, tuple[str, float, str]] = {
    0: ("evaluation", 0.70, "evaluation day — the week's map isn't set; lower conviction"),
    1: ("execution", 1.00, "execution day — highest-reliability window"),
    2: ("execution", 1.00, "execution day — highest-reliability window"),
    3: ("execution", 1.00, "execution day — highest-reliability window"),
    4: ("closing_out", 0.85, "closing-out day — profit-taking + weekend-gap risk"),
    5: ("weekend", 0.50, "weekend — markets largely closed"),
    6: ("weekend", 0.50, "weekend — futures/FX reopen Sunday evening CT"),
}

# --- Market calendars ------------------------------------------------------------------ #
# THE single market-hours rule in the system. Freshness labelling ("is this price live?"),
# the actionability read on the dashboard board, and the session panel all resolve through
# `market_status()` — do NOT add a second hours table anywhere else (a UTC one lived in
# web/app.js until 2026-08-01 and drifted from this one, which is how a Saturday XAUUSD tick
# came to be labelled "● LIVE").
#
# Weekly schedule only — there is NO holiday calendar here, so a US market holiday still
# reads "open". `market_status()` says so via `holiday_aware: False`; callers must not
# present it as more than it is. The CME/FX hours live in `marketdata/cme_hours.py` (brief 65
# S3) so the closed-candle contract reads the same table; equity hours stay here.
_WEEK_OPEN = cme_hours.WEEK_OPEN
_WEEK_CLOSE = cme_hours.WEEK_CLOSE
_CME_BREAK = cme_hours.CME_BREAK
_EQUITY_HOURS = (time(8, 30), time(15, 0))  # NYSE regular session in CT (09:30–16:00 ET)

# asset class (services/custom_watchlist.FETCHERS vocabulary) → calendar kind
_MARKET_KIND: dict[str, str] = {
    "crypto": "always",
    "forex": "fx_week",     # metals (XAUUSD/XAGUSD) resolve as forex here
    "futures": "cme",
    "equity": "equity",
    "etf": "equity",
}

# Participation-shift reference points (CT) worth tracking as the day develops.
_REFERENCE_POINTS: list[tuple[time, str]] = [
    (time(2, 30), "London opens"),
    (time(6, 0), "NY early activity — first directional confirmation often visible"),
    (time(8, 30), "NY opens — London/NY overlap begins"),
    (time(9, 30), "London repositioning / profit-taking"),
    (time(10, 30), "London closes"),
    (time(11, 30), "NY lunch — reduced participation"),
    (time(14, 0), "NY repositioning / profit-taking"),
    (time(15, 0), "NY closes"),
]


def _in_window(t: time, start: time, end: time) -> bool:
    """Is `t` within [start, end)? Handles a window that crosses midnight (start > end)."""
    return (start <= t < end) if start <= end else (t >= start or t < end)


def _active_sessions(t: time) -> list[str]:
    return [name for name, (s, e) in _SESSIONS.items() if _in_window(t, s, e)]


def _next_reference(t: time) -> dict | None:
    for rt, label in _REFERENCE_POINTS:
        if rt > t:
            return {"time_ct": rt.strftime("%H:%M"), "label": label}
    return {"time_ct": _REFERENCE_POINTS[0][0].strftime("%H:%M"),
            "label": _REFERENCE_POINTS[0][1] + " (tomorrow)"}


def _conviction_label(mod: float) -> str:
    if mod >= 1.1:
        return "high-conviction window"
    if mod >= 0.95:
        return "normal conviction"
    if mod >= 0.7:
        return "lower conviction"
    return "low conviction (quiet/closed)"


def _to_ct(now: datetime | None) -> datetime:
    """Normalize `now` to CT. tz-aware is converted; naive is taken as already-CT."""
    if now is None:
        return datetime.now(_CT)
    return now.astimezone(_CT) if now.tzinfo else now.replace(tzinfo=_CT)


def _next_at(dt: datetime, at: time, weekdays: tuple[int, ...]) -> datetime:
    """The next moment at wall-clock `at` on one of `weekdays`, strictly after `dt` (CT)."""
    for step in range(0, 9):
        day = (dt + timedelta(days=step)).date()
        if day.weekday() not in weekdays:
            continue
        cand = datetime.combine(day, at, tzinfo=_CT)
        if cand > dt:
            return cand
    return dt  # unreachable for the calendars above; never raises into a view


def _fx_week_open(dt: datetime) -> bool:
    """Is the FX/futures trading week open at `dt`? Sunday 17:00 CT → Friday 16:00 CT."""
    wd, t = dt.weekday(), dt.time()
    if wd == 5:                       # Saturday — closed all day
        return False
    if wd == _WEEK_OPEN[0]:           # Sunday — opens in the evening
        return t >= _WEEK_OPEN[1]
    if wd == _WEEK_CLOSE[0]:          # Friday — closes mid-afternoon
        return t < _WEEK_CLOSE[1]
    return True


def market_status(asset: str | None, now: datetime | None = None) -> dict:
    """Is the market for `asset` open right now, and if not, when does it reopen?

    The one place the system decides "open" — freshness labels, the actionable-board read and
    the session panel all resolve here so they cannot disagree. `asset` uses the
    `custom_watchlist.FETCHERS` vocabulary (crypto/forex/futures/equity/etf); an unknown or
    missing asset degrades to `state: "unknown"` rather than guessing a calendar.

    Weekly schedule only — **no holiday calendar** (`holiday_aware` is always False), so a US
    market holiday reads open. Never present this as more than a weekly-hours read.
    """
    dt = _to_ct(now)
    kind = _MARKET_KIND.get(str(asset or "").strip().lower())
    base = {"asset": (asset or None), "as_of_ct": dt.strftime("%Y-%m-%d %H:%M CT"),
            "holiday_aware": False}

    if kind is None:
        return {**base, "open": None, "state": "unknown", "note": "unknown asset class",
                "reopens_ct": None, "reopens_in_s": None}
    if kind == "always":
        return {**base, "open": True, "state": "open", "note": "24/7 — always open",
                "reopens_ct": None, "reopens_in_s": None}

    if kind == "equity":
        start, end = _EQUITY_HOURS
        is_open = dt.weekday() < 5 and start <= dt.time() < end
        nxt = None if is_open else _next_at(dt, start, (0, 1, 2, 3, 4))
        note = "US cash session open" if is_open else (
            "US equities closed — weekend" if dt.weekday() >= 5 else "US equities closed — outside 08:30–15:00 CT")
    elif _fx_week_open(dt):
        # Week is open; CME still halts an hour a day Mon–Thu. FX trades straight through.
        brk_start, brk_end = _CME_BREAK
        in_break = kind == "cme" and dt.weekday() <= 3 and brk_start <= dt.time() < brk_end
        if in_break:
            is_open, note = False, "CME daily maintenance halt"
            nxt = _next_at(dt, brk_end, (0, 1, 2, 3, 4))
        else:
            is_open, note, nxt = True, "trading week open", None
    else:
        is_open = False
        nxt = _next_at(dt, _WEEK_OPEN[1], (_WEEK_OPEN[0],))
        note = ("weekend — reopens Sunday evening CT" if dt.weekday() != 4
                else "week closed — reopens Sunday evening CT")

    return {**base, "open": is_open, "state": "open" if is_open else (
                "break" if note == "CME daily maintenance halt" else "closed"),
            "note": note,
            "reopens_ct": nxt.strftime("%a %H:%M CT") if nxt else None,
            "reopens_in_s": int((nxt - dt).total_seconds()) if nxt else None}


def us_equity_day_complete(now: datetime | None = None) -> bool:
    """Whether today's US cash session has CLOSED (after 15:00 CT on a weekday) or it is a
    weekend — i.e. a quote's cumulative volume is a full session's. `market_status` cannot say
    this: its `open: False` is the same before the open and after the close. Weekly hours only,
    like the rest of this module (no holiday calendar)."""
    dt = _to_ct(now)
    return dt.weekday() >= 5 or dt.time() >= _EQUITY_HOURS[1]


def markets(now: datetime | None = None) -> dict[str, dict]:
    """`market_status` for every known asset class — one read the surfaces can cache."""
    return {a: market_status(a, now) for a in _MARKET_KIND}


def session_state(now: datetime | None = None) -> dict:
    """The current rhythm read. `now` may be tz-aware (converted to CT) or naive-CT;
    defaults to real time. Returns day regime, active sessions, golden-overlap flag, a
    **conviction modifier** (× on top of a setup's confidence — non-directional) with a
    label, the next reference point, and a plain-English one-liner."""
    dt = _to_ct(now)
    t = dt.time()
    regime, day_factor, role = _DAY_REGIME[dt.weekday()]
    # A session window is only "active" if the week is actually open — otherwise the read said
    # "weekend · London session" and claimed a golden overlap on a Saturday, the same
    # looks-open-while-shut defect as the "● LIVE" label (2026-08-01).
    week_open = _fx_week_open(dt)
    active = _active_sessions(t) if week_open else []
    in_golden = _in_window(t, *_GOLDEN) and week_open
    in_lunch = _in_window(t, *_NY_LUNCH)

    # Session multiplier on top of the day factor: golden overlap boosts, NY lunch and a
    # dead window (no major session live on a weekday) trim.
    if in_golden:
        sess_mult, sess_note = 1.15, "London/NY golden overlap — peak participation"
    elif in_lunch:
        sess_mult, sess_note = 0.9, "NY lunch — thin"
    elif not active and regime != "weekend":
        sess_mult, sess_note = 0.9, "between sessions — thin"
    else:
        sess_mult, sess_note = 1.0, (", ".join(active) + " session" if active else "quiet")

    modifier = round(min(1.2, max(0.4, day_factor * sess_mult)), 2)
    day_name = dt.strftime("%a")
    # Anchor the weekday to CT explicitly + carry the CT calendar date. The whole rhythm is
    # Chicago-time (CME/FX sessions), so during CT evening it can be e.g. "Wed" while a UTC
    # timestamp elsewhere already reads the next date — labelling "Wed CT (07-01)" keeps the
    # badge from looking wrong to an operator whose local clock has rolled over.
    day_ct = f"{day_name} {dt.strftime('%m-%d')} CT"
    read = f"{day_ct} · {regime.replace('_', '-')} · {sess_note} — {_conviction_label(modifier)}"

    return {
        "as_of_ct": dt.strftime("%Y-%m-%d %H:%M CT"),
        "weekday": day_name,
        "day_regime": regime,
        "day_role": role,
        "active_sessions": active,
        "golden_overlap": in_golden,
        "conviction_modifier": modifier,
        "conviction_label": _conviction_label(modifier),
        "session_note": sess_note,
        "next_reference": _next_reference(t),
        # Per-asset market hours — the ONE rule every surface labels freshness/actionability
        # by. Shipped here so a single /session-clock read feeds the whole dashboard.
        "markets": markets(dt),
        "read": read,
        "disclaimer": "Timing rhythm — a conviction/sizing context, never a direction "
                      "signal or an order. Heuristic, not a proven edge.",
    }
