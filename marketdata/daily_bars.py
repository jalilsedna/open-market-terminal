"""Daily bar integrity — ONE rule for stored and recent daily history (`docs/defects.md` §7 item 57).

The checks a provider's daily OHLC series must pass before anything reads it, shared by the two
places that take daily FX/metals history from Twelve Data: the validated ingest
(`services/bar_history_ingest.py` `validate`, which STORES it) and the live FX/metals read
(`dataservices/market.py` `fx_history`, which SERVES it). Until §7 item 57 only the ingest checked: the
live read passed Twelve Data's weekend bars, its conflicting duplicate Sunday 2026-10-04 and its
impossible deep-history OHLC bars straight to every reader, and a long read carried the very bars
the stored series had rejected. The live crypto DAILY read (`dataservices/market.py`
`crypto_history`) applies it too since §7 item 62 — every day a session, no reduced window, and
since §7 item 64 no missing day at all.

It rejects, never repairs: a failing bar is reported with its date, never corrected, and nothing is
filled in. Pure and standard-library only (`tests/test_marketdata_layering.py`), so `dataservices/` and
`services/` can both import it.
"""

from __future__ import annotations

import math
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

#: The FX/metals session calendar is Monday–Friday (owner decision 2026-10-20). Twelve Data also
#: serves Saturday/Sunday FX bars (box 2026-10-20: 109–165 per pair, every recent weekend) and
#: duplicated Sunday 2026-10-04 with two different closes; weekend bars are not sessions. DAILY
#: bars only: intraday FX and every other asset class keep no calendar here.
SESSION_WEEKDAYS = {"forex": range(5)}
#: The largest step allowed between consecutive daily bars. Crypto trades every calendar day and
#: may miss NONE (owner decision 2026-10-21, `docs/defects.md` §7 item 64): consecutive bars are
#: one day apart. That decision replaced an undocumented allowance — one missing day at a time and
#: up to `MAX_MISSING_FRACTION` of the span — which the crypto read therefore no longer applies.
#: FX/metals trade weekdays: up to a weekend plus a holiday.
MAX_GAP_DAYS = {"crypto": 1, "forex": 6}
#: The whole-series missing-session share the stored FX/metals ingest tolerates. With no missing
#: day allowed, it bounds nothing for crypto.
MAX_MISSING_FRACTION = 0.02
#: The deepest daily window a crypto/FX consumer reads (regime / VoC / factor history: 1460 days).
#: A reduced window shorter than this is never accepted.
MIN_HISTORY_DAYS = 1460
#: The only failures a reduced window may start after: each is located on a date. Identity,
#: interval, quote, venue, an unparseable or future-dated row, freshness and revisions never are —
#: they say the ANSWER is wrong, not one stretch of its history.
WINDOWABLE = ("ohlc:", "gaps:", "timestamps: not strictly increasing")
#: The reason a series with no checked bar carries.
NO_BARS = "no complete daily bars"
OHLC = ("open", "high", "low", "close")


def finite_ohlc(row: dict) -> bool:
    """Are the bar's open, high, low and close all finite numbers? Pure. `float()` parses "NaN",
    "inf" and "-Infinity" (and `json.loads` decodes the bare literals), and NaN fails every
    comparison, so a non-finite price passes any check that only compares. Volume is not a price
    and is not judged here. The live crypto read (`dataservices/market.py` `crypto_history`,
    `docs/defects.md` §7 item 60) applies this first, at every interval, then `check` on a daily
    answer (§7 item 62); `check` applies it with the rest."""
    try:
        return all(math.isfinite(float(row[k])) for k in OHLC)
    except (KeyError, TypeError, ValueError):
        return False


#: The FX/metals trading day rolls at the New York close (17:00 America/New_York): from then until UTC
#: midnight the next day's bar is already printing, dated the NEXT calendar day. Box-observed
#: 2026-10-25 ~23:11Z (Sunday): Twelve Data served XAUUSD and USDCAD bars dated 2026-10-26, and the live
#: read, checked against the UTC date, refused both whole histories as "dated after today"
#: (`docs/defects.md` §7 item 77).
FX_ROLL_ZONE = "America/New_York"
FX_ROLL_HOUR = 17


def fx_trading_date(now: datetime) -> date:
    """The FX/metals trading date at `now` (timezone-aware): New York's calendar date, plus one day from
    the 17:00 New York roll onwards. Pure."""
    if now.tzinfo is None:
        raise ValueError("fx_trading_date needs a timezone-aware datetime")
    ny = now.astimezone(ZoneInfo(FX_ROLL_ZONE))
    return ny.date() + timedelta(days=1) if ny.hour >= FX_ROLL_HOUR else ny.date()


def day(value: object) -> date | None:
    """A plain `YYYY-MM-DD` daily date, or None. Pure."""
    text = str(value or "")
    if len(text) != 10:
        return None
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def check(rows: list[dict], asset: str, *, today: date, include_today: bool = False,
          max_missing_fraction: float | None = MAX_MISSING_FRACTION) -> dict:
    """Check one daily series against the session calendar, timestamp, duplicate, OHLC and gap
    rules. Pure. Returns `rows` (the session bars checked, ascending as given), `off` (bars dated
    outside the asset's session calendar — not sessions: dropped before every check, never a
    repair), `reasons` (why the series fails; [] when it passes), `defects` (every LOCATED defect,
    by date: the bound of any reduced window), `days`, `missing` and `max_gap_days`.

    A duplicate day fails whether its two bars agree or not: it is a located defect either way,
    never collapsed to one bar. `today`'s bar is still printing: left out unless `include_today`
    (the live read serves it; the ingest never stores it). `max_missing_fraction=None` skips the
    whole-series missing-session share, an acceptance statistic of a full ingest; a hole beyond
    `MAX_GAP_DAYS` is located and checked either way."""
    reasons: list[str] = []
    sessions = SESSION_WEEKDAYS.get(asset)
    off: list[dict] = []
    if sessions is not None:
        kept: list[dict] = []
        for r in rows:
            d = day(r.get("date"))
            # An undated bar is kept so the timestamp check below still rejects it.
            (off if d is not None and d.weekday() not in sessions else kept).append(r)
        rows = kept
    if any((d := day(r.get("date"))) is not None and d > today for r in rows):
        reasons.append("timestamps: a bar is dated after today")
    checked = [r for r in rows
               if (d := day(r.get("date"))) is None or d < today or (include_today and d == today)]
    days = [day(r.get("date")) for r in checked]
    if any(d is None for d in days):
        reasons.append("timestamps: a bar is not a plain YYYY-MM-DD daily date")
    good_days = [d for d in days if d is not None]
    if any(b <= a for a, b in zip(good_days, good_days[1:], strict=False)):
        reasons.append("timestamps: not strictly increasing (duplicate or unordered bars)")
    defects: list[dict] = [{"check": "timestamps", "date": a.isoformat()}
                           for a, b in zip(good_days, good_days[1:], strict=False) if b <= a]
    bad_ohlc = 0
    for r in checked:
        try:
            o, h, lo, c = (float(r[k]) for k in OHLC)
            # NaN / ±inf parse as floats and fail every comparison below, so they would pass as a
            # possible bar (`docs/defects.md` §7 item 59): a non-finite price is impossible too.
            bad = (not finite_ohlc(r)
                   or min(o, h, lo, c) <= 0 or lo > min(o, c) or h < max(o, c))
        except (KeyError, TypeError, ValueError):
            bad = True
        if bad:
            bad_ohlc += 1
            defects.append({"check": "ohlc", "date": str(r.get("date"))})
    if bad_ohlc:
        reasons.append(f"ohlc: {bad_ohlc} impossible bar(s) (non-finite, non-positive, or low/high outside the body)")
    if not checked:
        reasons.append(NO_BARS)

    missing, biggest = 0, 0
    if len(good_days) >= 2:
        for a, b in zip(good_days, good_days[1:], strict=False):
            step = (b - a).days
            if asset == "forex":
                expected = sum(1 for i in range(1, step) if (a + timedelta(days=i)).weekday() < 5)
            else:
                expected = step - 1
            missing += max(0, expected)
            biggest = max(biggest, step)
            if step > MAX_GAP_DAYS.get(asset, 6):
                defects.append({"check": "gap", "date": b.isoformat(), "after": a.isoformat()})
        expected_total = len(good_days) + missing
        if max_missing_fraction is not None and missing > max_missing_fraction * expected_total:
            reasons.append(f"gaps: {missing} missing session(s) of {expected_total}")
        if biggest > MAX_GAP_DAYS.get(asset, 6):
            reasons.append(f"gaps: a {biggest}-day hole between consecutive bars")
    return {"rows": checked, "off": off, "reasons": reasons, "defects": defects, "days": good_days,
            "missing": missing, "max_gap_days": biggest}


def windowable(result: dict) -> bool:
    """Is every reason `check` gave LOCATED, so a reduced window after the last defect may be
    tried? Pure."""
    return bool(result["defects"]) and all(x.startswith(WINDOWABLE) for x in result["reasons"])


def window_cutoff(defects: list[dict]) -> date:
    """The last day a reduced window must exclude: a bad or out-of-order bar's own date, or the bar
    BEFORE a hole (the window may start on the bar after it — nothing is bridged). Pure."""
    return max(date.fromisoformat(d.get("after") or d["date"]) for d in defects)


def window_reason(defects: list[dict]) -> str:
    """Why a reduced window starts where it does, in one sentence. Pure."""
    cutoff = window_cutoff(defects)
    last = max(defects, key=lambda d: d.get("after") or d["date"])
    where = (f"a hole {last['after']} → {last['date']}" if last["check"] == "gap"
             else f"{last['check']} on {last['date']}")
    return (f"{len(defects)} provider defect(s) in the served history through {cutoff} (the last: "
            f"{where}); the window starts on the first bar after {cutoff}")
