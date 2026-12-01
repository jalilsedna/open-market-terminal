"""Freshness from EVENT time, fail closed (brief 65 S2; re-anchored on TickStream canonical records).

Pure — no clock, no socket, no provider, no setting. Its callers are brief 65 S4's futures quote
facade (`dataservices/futures_quote.py`, always on since MAR-190), brief 65
S5's futures cache (`marketdata/futures_cache.py`, used by nothing yet) and the owner's latest quote
(`dataservices/tickstream_quote.py`). All three are
pinned by `tests/test_event_freshness.py`. No label outside the owner's `future_quote` reads this rule.

🔑 The rules:
  * ONE answer, in the vocabulary `services/freshness.py` renders: `live`, `closed`, `complete`, `stale`,
    `unknown`, `degraded`. It says how fresh a record is — never whether anything is ACTIONABLE
    (that is brief 61's one rule, `docs/defects.md` §7 item 42).
  * Age is the caller's clock minus the vendor's EVENT time, both as epoch nanoseconds (TickStream
    stamps whole seconds on the stream and microseconds on REST rows; a truncated stamp only ever
    makes the age larger, never fresher). Receipt time is not an input: a record received just now with an old event time is old, and a reconnect replaying a
    buffer cannot make it look fresh.
  * Every threshold is the CALLER'S, per use case (the owner windows `BOOK_LIVE_WINDOW_S` and
    `TRADE_STALE_AFTER_S` in `dataservices/tickstream_state.py` are such values). There is no
    default: a missing one is a programming error, never a cutoff chosen here.
  * `live` needs ALL of: a usable event time NOT ahead of the caller's clock (a vendor stamp is
    truncated, so it is never legitimately ahead; ahead means the clocks disagree, and that is
    `future_event_time`, with no tolerance chosen here), age <= the threshold, the session known
    OPEN, the delay class known `realtime`, the contract declared (brief 65 S1), and no fault the
    caller names. The vendor's entitlement is not on a
    TickStream frame (`FeedMeta.delay_class` is None), so without the caller's entitlement the
    answer is `unknown` — never a guessed `live`.
  * Faults are the caller's stable snake_case reasons (`disconnected`, `duplicate`,
    `out_of_order`, `contract_mismatch`, `stale_buffer`, a parser's `future_ts` …), so this module
    stays vendor-neutral. Any fault makes the record `degraded`: context only.
  * Precedence, worst first: `degraded` (a fault, an event time ahead of the clock, an undeclared
    contract) > `unknown` (no usable event time) > `stale` (a vendor-delayed feed) > `closed` (the
    session is closed, at any event age) > `stale` (age over the threshold) > `unknown` (session or
    entitlement not known) > `live`. Every failing condition is named in `reasons`, not only the one
    that decided the state.
  * A consumer reads `reasons`, never the state alone: `closed` can carry a small age (a print
    seconds old in a closed session) or a large one, so `closed` does not by itself say how old.

Layering: `marketdata/` — standard library only (`tests/test_marketdata_layering.py`).
"""
from __future__ import annotations

import math
import re
from collections.abc import Iterable
from dataclasses import dataclass

#: The states, exactly `services/freshness.py`'s presentation vocabulary.
STATES = ("live", "closed", "complete", "stale", "unknown", "degraded")

#: Nanoseconds per second.
SECONDS = 1_000_000_000

_FAULT = re.compile(r"[a-z][a-z0-9_]*")


@dataclass(frozen=True)
class Freshness:
    state: str
    reasons: tuple[str, ...]
    age_s: float | None          # event age at the caller's clock; None when it cannot be measured

    def as_dict(self) -> dict:
        return {"state": self.state, "reasons": list(self.reasons), "age_s": self.age_s}


def _is_int(v: object) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def classify(*, event_ns: object, now_ns: int, threshold_s: float, session_open: bool | None,
             delay_class: str | None, identity_declared: bool,
             faults: Iterable[str] = ()) -> Freshness:
    """Classify one record's freshness. Inputs are plain values; nothing is read from the world.

    `event_ns` is the vendor's event time as epoch nanoseconds (a whole-second stamp × 1e9, a
    microsecond REST row × 1e3); anything that is not a positive integer is "no usable event time".
    """
    if not _is_int(now_ns):
        raise ValueError(f"now_ns must be integer nanoseconds, got {now_ns!r}")
    if (isinstance(threshold_s, bool) or not isinstance(threshold_s, (int, float))
            or not math.isfinite(threshold_s) or threshold_s <= 0):
        raise ValueError(f"threshold_s must be a positive finite number of seconds, got {threshold_s!r}")
    if isinstance(faults, (str, bytes)):
        raise ValueError(f"faults is a collection of reasons, not one string: {faults!r}")
    faults = list(faults)
    for fault in faults:
        if not isinstance(fault, str) or not _FAULT.fullmatch(fault):
            raise ValueError(f"a fault is a stable snake_case reason, got {fault!r}")
    fault_list = sorted(set(faults))

    reasons: list[str] = list(fault_list)
    age_s: float | None = None
    no_event = not _is_int(event_ns) or event_ns <= 0
    future = False
    if no_event:
        reasons.append("no_event_time")
    elif event_ns > now_ns:
        future = True
        reasons.append("future_event_time")
    else:
        age_s = (now_ns - event_ns) / SECONDS
    if identity_declared is not True:
        reasons.append("identity_not_declared")
    too_old = age_s is not None and age_s > threshold_s
    if too_old:
        reasons.append("event_age_over_threshold")
    if session_open is False:
        reasons.append("session_closed")
    elif session_open is not True:
        reasons.append("session_unknown")
    if delay_class == "delayed":
        reasons.append("vendor_delayed")
    elif delay_class != "realtime":
        reasons.append("entitlement_unknown")

    if fault_list or future or identity_declared is not True:
        state = "degraded"
    elif no_event:
        state = "unknown"
    elif delay_class == "delayed":
        state = "stale"
    elif session_open is False:
        state = "closed"
    elif too_old:
        state = "stale"
    elif session_open is not True or delay_class != "realtime":
        state = "unknown"
    else:
        state = "live"
    return Freshness(state, tuple(reasons), age_s)
