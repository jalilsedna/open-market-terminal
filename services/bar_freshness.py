"""How current is an intraday bar series — classified from the BARS' own timestamps, never fetch time.

🔴 WHY THIS EXISTS (2026-09-17). The live intraday readers — `orb.orb_today` / `orb_scan`,
`vwap_trend.read`, `intramom.read`, `killzone.killzone_setup` — each take "the latest session in the
bars" and present it as TODAY: "Today's ORB … triggered — trade live", "Session VWAP", "Today's
setup". None of them asked whether that latest session IS today's. A feed that stopped (an
entitlement change, a 24-hour inner memo — fixed separately, a provider outage) produced a confident,
actionable-looking read about a session that ended days ago.

This module answers one question, the same way for all of them, and returns it in the approved
freshness contract (`services/freshness.py`, `docs/freshness-contract.json`):

* **stale** — the feed has not reached the session the calendar says is the most recent one, or (US
  equities, session open) the last bar is older than the interval plus a delay tolerance. Broken
  freshness; never a current claim.
* **closed** — the market is closed and the last bar belongs to the most recent session. That
  session is complete, not live.
* **unknown** — the market is open and the last bar belongs to the most recent session. The provider
  delay is unmeasured, so the read is never "live". Also: no parseable bar timestamp, or a bar dated
  after the current session.

`tradeability_verified` is always False here: no feed behind these readers has a measured delay.
`current` is True for `closed`, and for `unknown` inside an open session. Market hours come from
`services/session_clock.market_status`, the single hours table. It has **no holiday calendar**, so on
a US holiday a complete previous session reads `stale` — the safe direction for an actionability
gate, and said in the reason.

`classify_daily` asks the same question of a DAILY series, on the same calendar (brief 60 PR2).

Pure and I/O-free: `now` is injectable, and nothing here fetches.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from services import session_clock
from services.freshness import freshness_metadata

_ET = ZoneInfo("America/New_York")
_CT = ZoneInfo("America/Chicago")
_UTC = ZoneInfo("UTC")

#: US cash session open, in ET — the moment "today" becomes the most recent equity session.
_EQUITY_OPEN_ET = (9, 30)

#: Beyond one bar length, how old an in-session US equity bar may be before the feed counts as
#: stalled rather than delayed. A provider delay allowance, NOT a measured delay: the intraday feed's real
#: delay on this plan has never been measured (docs/openbb-removal.md §C.4).
DELAY_TOLERANCE_S = 20 * 60

_UNIT_MINUTES = {"m": 1, "min": 1, "h": 60, "hour": 60}


def interval_minutes(interval: object) -> int | None:
    """`5m` → 5, `15min` → 15, `1h` → 60, `4hour` → 240; None for anything else."""
    s = str(interval or "").strip().lower()
    digits = "".join(ch for ch in s if ch.isdigit())
    unit = s[len(digits):].strip()
    if not digits or unit not in _UNIT_MINUTES:
        return None
    return int(digits) * _UNIT_MINUTES[unit]


def _parse(raw: object) -> datetime | None:
    s = str(raw or "").strip().replace("T", " ")
    for fmt, width in (("%Y-%m-%d %H:%M:%S", 19), ("%Y-%m-%d %H:%M", 16)):
        try:
            return datetime.strptime(s[:width], fmt)
        except ValueError:
            continue
    return None


def _prev_weekday(d: date) -> date:
    d -= timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def _on_or_before_weekday(d: date) -> date:
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def expected_session(asset: str, now: datetime) -> date:
    """The date of the most recent session that has STARTED, by the weekly calendar."""
    a = (asset or "").lower()
    if a in ("equity", "etf"):
        et = now.astimezone(_ET)
        today = et.date()
        started = et.weekday() < 5 and (et.hour, et.minute) >= _EQUITY_OPEN_ET
        return today if started else _prev_weekday(today) if today.weekday() < 5 else _on_or_before_weekday(today)
    if a == "crypto":
        return now.astimezone(_UTC).date()
    ct = now.astimezone(_CT)
    if ct.weekday() < 5 or session_clock.market_status(a, now).get("open"):
        return ct.date()                     # includes Sunday evening, when the FX/CME week reopens
    return _on_or_before_weekday(ct.date())


def _result(state: str, *, current: bool, reason: str, provider: str | None, last: datetime | None,
            expected: date, market: dict, age: float | None) -> dict:
    meta = freshness_metadata(state=state, observed_at=last.strftime("%Y-%m-%d %H:%M:%S") if last else None,
                              age_seconds=age, provider=provider, tradeability_verified=False)
    meta.update({
        "current": current,
        "reason": reason,
        "last_session": last.date().isoformat() if last else None,
        "expected_session": expected.isoformat(),
        "market_state": market.get("state"),
        "holiday_aware": False,
    })
    return meta


def classify(rows: list[dict] | None, *, asset: str, interval: str, provider: str | None,
             now: datetime | None = None, tz_shift_hours: int = 0) -> dict:
    """Freshness of an oldest→newest intraday series, in the `freshness_metadata` shape plus
    `current`, `reason`, `last_session`, `expected_session`, `market_state`, `holiday_aware`.

    `tz_shift_hours` is the same shift the consumer applies to put bars on its clock (ET for the US
    equity readers), so the classification sees the bars exactly as the reader does.
    """
    now = now or datetime.now(_UTC)
    if now.tzinfo is None:
        now = now.replace(tzinfo=_UTC)
    a = (asset or "").lower()
    market = session_clock.market_status(a, now)
    expected = expected_session(a, now)

    last = _parse((rows or [{}])[-1].get("date")) if rows else None
    if last is None:
        return _result("unknown", current=False, reason="no parseable bar timestamp", provider=provider,
                       last=None, expected=expected, market=market, age=None)
    last = last + timedelta(hours=tz_shift_hours)
    last_day = last.date()

    equity = a in ("equity", "etf")
    if not equity:
        # These feeds' bar clock is not verified, so a bar's date can sit one day either side of the
        # calendar's (a UTC-stamped bar after 19:00 CT already carries tomorrow's date). Allow exactly
        # that much and no more.
        earliest = expected - timedelta(days=1) if a == "crypto" else _prev_weekday(expected)
        if earliest <= last_day <= expected + timedelta(days=1):
            last_day = expected
    if last_day < expected:
        hol = " (the hours table has no holiday calendar — a holiday also reads this way)"
        return _result("stale", current=False, provider=provider, last=last, expected=expected, market=market,
                       age=None, reason=f"the feed stops at the {last_day.isoformat()} session; the most "
                                        f"recent session is {expected.isoformat()}{hol}")
    if last_day > expected:
        return _result("unknown", current=False, provider=provider, last=last, expected=expected, market=market,
                       age=None, reason=f"bar dated {last_day.isoformat()}, after the current session")

    minutes = interval_minutes(interval)
    if equity and minutes:
        # US equity bars are read on US/Eastern by every consumer here (ORB, VWAP trend, Noise Area).
        bar_end = last.replace(tzinfo=_ET) + timedelta(minutes=minutes)
        age = max(0.0, (now - bar_end).total_seconds())
        if market.get("open"):
            if age > minutes * 60 + DELAY_TOLERANCE_S:
                return _result("stale", current=False, provider=provider, last=last, expected=expected,
                               market=market, age=round(age),
                               reason=f"session open but the last bar is {round(age / 60)} min old — "
                                      "the feed has stalled or is delayed beyond tolerance")
            return _result("unknown", current=True, provider=provider, last=last, expected=expected,
                           market=market, age=round(age),
                           reason="session in progress; provider delay unmeasured, bar clock read as US/Eastern")
        return _result("closed", current=True, provider=provider, last=last, expected=expected, market=market,
                       age=round(age), reason="US cash session closed — the last session is complete, not live")

    note = "market open" if market.get("open") else f"market {market.get('state') or 'closed'}"
    state = "unknown" if market.get("open") else "closed"
    return _result(state, current=True, provider=provider, last=last, expected=expected, market=market,
                   age=None, reason=f"{note}; bars reach the most recent session — checked by date only "
                                    "(±1 day: the bar clock is not verified)")


def _bar_day(raw: object) -> date | None:
    try:
        return date.fromisoformat(str(raw or "").strip()[:10])
    except ValueError:
        return None


def completed_crypto(rows: list[dict] | None, *, today: date | None = None) -> list[dict]:
    """The COMPLETED bars of a live crypto daily answer, oldest→newest. Pure.

    A bar dated the current UTC day or later is still forming. The NEWEST bar served is never read
    as complete either, whatever its date (`docs/defects.md` §7 item 64): Twelve Data documents crypto
    timestamps as UTC but daily bars "in the exchange local time", and Coinbase Pro's daily candle
    boundary is not established. So a day counts as complete only once the provider has served a
    LATER bar. When the answer carries today's forming bar, this is exactly the UTC-date rule. When it
    does not, yesterday is not presumed closed: the series reads one day older, and stale.
    `today` is the UTC date (default: now).

    Idempotent on a validated answer (§7 item 65): `market.crypto_history` already serves only its
    completed days and says through which (`_validation.completed_through`), so those rows are kept
    as they are — judging them again would drop a completed day as if it were forming."""
    dated = sorted(((d, r) for r in rows or [] if isinstance(r, dict)
                    and (d := _bar_day(r.get("date"))) is not None), key=lambda x: x[0])
    if not dated:
        return []
    today = today or datetime.now(_UTC).date()
    stamp = next((v.get("completed_through") for _d, r in dated
                  if isinstance(v := r.get("_validation"), dict) and "completed_through" in v), None)
    if stamp is not None and (through := _bar_day(stamp)) is not None:
        return [r for d, r in dated if d <= through and d < today]
    cutoff = min(today, dated[-1][0])
    return [r for d, r in dated if d < cutoff]


def classify_daily(rows: list[dict] | None, *, asset: str, provider: str | None,
                   now: datetime | None = None) -> dict:
    """Freshness of an oldest→newest DAILY series, from its last bar's own date — the same shape
    and calendar as `classify`, never the time the payload was fetched.

    A daily bar is published once its session closes, so the series is current when its last bar
    reaches the session BEFORE the most recent one (`expected_session`) or later; crypto trades
    every UTC day, so one day back. A bar may sit one day after the calendar's session (a
    UTC-stamped bar, clock unverified); later than that is `unknown`. Weekly calendar only — no
    holiday calendar — so across a holiday a current series can read `stale`, the safe direction,
    and the reason says so. Never `live`: a daily bar is at best a completed session, state
    `complete` (MAR-189).

    Brief 60 PR2 (A3): the majors board's stale-survivor label. Brief 72 PR2 reuses this one.
    """
    now = now or datetime.now(_UTC)
    if now.tzinfo is None:
        now = now.replace(tzinfo=_UTC)
    a = (asset or "").lower()
    market = session_clock.market_status(a, now)
    expected = expected_session(a, now)
    last_day = _bar_day((rows or [{}])[-1].get("date")) if rows else None

    def result(state: str, reason: str) -> dict:
        meta = freshness_metadata(state=state, observed_at=last_day.isoformat() if last_day else None,
                                  age_seconds=None, provider=provider, tradeability_verified=False)
        meta.update({
            "current": state == "complete",
            "reason": reason,
            "last_session": last_day.isoformat() if last_day else None,
            "expected_session": expected.isoformat(),
            "market_state": market.get("state"),
            "holiday_aware": False,
        })
        return meta

    if last_day is None:
        return result("unknown", "no parseable bar date")
    earliest = expected - timedelta(days=1) if a == "crypto" else _prev_weekday(expected)
    if last_day > expected + timedelta(days=1):
        return result("unknown", f"bar dated {last_day.isoformat()}, after the current session")
    if last_day < earliest:
        return result("stale", f"the daily series stops at the {last_day.isoformat()} session; the "
                               f"most recent session is {expected.isoformat()} (the hours table has no "
                               "holiday calendar — a holiday also reads this way)")
    # MAR-189 (owner decision 2026-11-14): a current daily series is `complete`, not `delayed`.
    return result("complete", f"daily bars reach the {last_day.isoformat()} session — a completed "
                             "session at best, never live; checked by date on the weekly calendar")
