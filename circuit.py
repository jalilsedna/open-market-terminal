"""Per-call circuit breaker for provider fetches.

Free data providers (cboe, CFTC, FRED) intermittently rate-limit or
return malformed responses under load. Without a breaker, every page refresh and
pre-cache cycle keeps hammering a failing endpoint — which both *perpetuates*
the rate-limit and lets confusing provider-side errors crash through on repeat
(e.g. cboe's CDN returning a JSON throttle page that OpenBB then tries to read
as CSV bytes).

`guarded` wraps a fetch so that after a few consecutive failures the call
"opens": further calls fail fast with a clean `CircuitOpen` (no provider hit)
until a cooldown elapses, then one trial is allowed (half-open); success closes
it. Breakers are keyed per (function, args), so one dead symbol (e.g. the
unavailable GC futures curve) never suppresses a healthy one (e.g. VIX).

Some providers (notably OpenBB's `equity.price.historical`) signal "no data"
by returning an **empty result, not an exception** — out-of-entitlement keys,
wrong symbol format, or a data type the plan doesn't serve. Left unguarded, such
an empty return is invisible: the breaker never trips and the caller can't tell a
degraded feed from a genuine flat read. Pass `detect_error` (e.g. `lambda r: not r`)
so a persistently-empty return counts toward opening the breaker — the call still
returns the empty value (so provider fallback chains keep working), but after
`fail_threshold` consecutive empties the breaker opens and subsequent calls raise
`CircuitOpen`, which finally surfaces the degraded feed to callers that log it.

A FIXED refusal is not a provider failure. Such an exception class sets
`counts_toward_breaker = False`, for example `marketdata.provider_state.ProviderRetired`.
The breaker re-raises it unchanged and records no failure and no success. A retired
source makes no request, so it says nothing about a provider's health. Before this
rule, three of them opened the breaker (audit 2026-11-05, S1). The read then said
"provider paused after repeated failures" instead of "provider retired".

Sits *under* `@cached`: a warm cache never reaches the breaker; only live
provider calls on a cache miss are guarded.

Because the registry is keyed per (function, args) it grows with the argument
space — callers pass a daily-varying `start_date`, so the same logical fetch
mints a new key each day. Idle breakers are therefore swept periodically, but
ONLY when fully closed with no failure streak, where dropping one is a semantic
no-op. An open, half-open, or mid-streak breaker is never evicted.
"""

from __future__ import annotations

import functools
import threading
import time
from collections.abc import Callable
from typing import TypeVar

R = TypeVar("R")

DEFAULT_FAIL_THRESHOLD = 3
DEFAULT_COOLDOWN_S = 300  # 5 minutes


class CircuitOpen(RuntimeError):
    """Raised instead of calling a provider while its circuit is open."""


class _Breaker:
    __slots__ = ("name", "fail_threshold", "cooldown_s", "_failures", "_opened_at", "_lock",
                 "_last_used")

    def __init__(self, name: str, fail_threshold: int, cooldown_s: float) -> None:
        self.name = name
        self.fail_threshold = fail_threshold
        self.cooldown_s = cooldown_s
        self._failures = 0
        self._opened_at: float | None = None
        self._lock = threading.Lock()
        self._last_used = time.monotonic()

    def evictable(self, now: float, idle_ttl_s: float) -> bool:
        """Is this breaker safe to forget? ONLY when it is fully closed (never opened, zero
        consecutive failures) AND untouched for `idle_ttl_s`. An open or half-open breaker is
        actively protecting a provider and is never evicted; neither is one mid-failure-streak,
        so eviction can never reset progress toward opening."""
        with self._lock:
            return (self._opened_at is None
                    and self._failures == 0
                    and (now - self._last_used) > idle_ttl_s)

    def check(self) -> None:
        """Raise CircuitOpen if the circuit is open and still cooling down."""
        with self._lock:
            if self._opened_at is None:
                return
            remaining = self.cooldown_s - (time.monotonic() - self._opened_at)
            if remaining > 0:
                raise CircuitOpen(
                    f"{self.name}: provider skipped after {self._failures} "
                    f"consecutive failures; retry in {int(remaining) + 1}s"
                )
            # Cooldown elapsed → fall through to allow one trial (half-open).

    def record_success(self) -> None:
        with self._lock:
            self._failures = 0
            self._opened_at = None

    def record_failure(self) -> None:
        with self._lock:
            self._failures += 1
            if self._failures >= self.fail_threshold:
                self._opened_at = time.monotonic()  # (re)open / extend cooldown


_breakers: dict[str, _Breaker] = {}
_breakers_lock = threading.Lock()

# The registry is keyed per (function, args) ON PURPOSE — see the module docstring — but that
# means the key set GROWS with the argument space, and callers pass a daily-varying
# `start_date=(today - lookback)`. So the same logical fetch minted a brand-new breaker every
# day and nothing ever removed it: `reset()` is only ever called from tests, so on the box the
# dict grew for the lifetime of the process (and inflated the System Map's "healthy paths"
# count, which is really a count of argument tuples ever seen).
#
# Eviction is deliberately the most conservative thing that bounds it: a breaker is forgotten
# only when it is CLOSED, has zero consecutive failures, and has been untouched for the idle
# TTL. Dropping such a breaker is semantically a no-op — recreating it yields byte-identical
# state — so degradation behaviour is completely unchanged. Open / half-open / mid-streak
# breakers are never touched.
_IDLE_TTL_S = 6 * 3600      # forget a quiet, healthy path after 6h
_SWEEP_EVERY_S = 600        # amortize: at most one sweep per 10 min, on the existing lock
_last_sweep = 0.0


def _evict_idle_locked(now: float) -> int:
    """Drop closed, failure-free, idle breakers. Caller MUST hold `_breakers_lock`.

    Lock order is `_breakers_lock` → `_Breaker._lock` (via `evictable`), the same direction
    `snapshot()` uses; nothing acquires `_breakers_lock` while holding a breaker lock, so there
    is no cycle."""
    dead = [k for k, br in _breakers.items() if br.evictable(now, _IDLE_TTL_S)]
    for k in dead:
        del _breakers[k]
    return len(dead)


def _breaker(name: str, fail_threshold: int, cooldown_s: float) -> _Breaker:
    global _last_sweep
    now = time.monotonic()
    with _breakers_lock:
        if now - _last_sweep > _SWEEP_EVERY_S:
            _last_sweep = now
            _evict_idle_locked(now)
        breaker = _breakers.get(name)
        if breaker is None:
            breaker = _Breaker(name, fail_threshold, cooldown_s)
            _breakers[name] = breaker
        breaker._last_used = now
        return breaker


def guarded(
    fail_threshold: int = DEFAULT_FAIL_THRESHOLD,
    cooldown_s: float = DEFAULT_COOLDOWN_S,
    detect_error: Callable[[R], bool] | None = None,
) -> Callable[[Callable[..., R]], Callable[..., R]]:
    """Wrap a provider fetch with a per-(function, args) circuit breaker.

    `detect_error`, when given, inspects a *successful* return: if it reports the
    result is degraded (e.g. an empty list from a provider that never raised), the
    breaker records a failure but the value is still returned unchanged — so
    provider fallback chains keep working, while a persistently-empty feed still
    trips the breaker into a visible `CircuitOpen`. Default (None) = only
    exceptions count, i.e. the original behaviour, byte-for-byte.
    """

    def decorator(fn: Callable[..., R]) -> Callable[..., R]:
        base = fn.__qualname__

        @functools.wraps(fn)
        def wrapper(*args: object, **kwargs: object) -> R:
            key = f"{base}:{args!r}:{tuple(sorted(kwargs.items()))!r}"
            breaker = _breaker(key, fail_threshold, cooldown_s)
            breaker.check()
            try:
                result = fn(*args, **kwargs)
            except Exception as exc:
                if getattr(exc, "counts_toward_breaker", True):
                    breaker.record_failure()
                raise
            if detect_error is not None and detect_error(result):
                breaker.record_failure()  # empty/degraded return → count toward opening
            else:
                breaker.record_success()
            return result

        return wrapper

    return decorator


def snapshot() -> dict:
    """Read-only breaker introspection for diagnostics and tests.

    Returns a rollup + per-breaker state without touching any provider. `open`
    counts breakers currently cooling down (failing fast); `half_open` counts
    ones whose cooldown has elapsed and will allow one trial on the next call.
    The `breakers` list carries the failure count + seconds until retry so the
    map can render *which* provider path is degraded and for how long. Cheap and
    lock-guarded — safe to poll on a status endpoint.
    """
    now = time.monotonic()
    with _breakers_lock:
        items = list(_breakers.values())

    breakers: list[dict] = []
    n_open = n_half = 0
    for br in items:
        with br._lock:
            opened_at = br._opened_at
            failures = br._failures
            cooldown = br.cooldown_s
        state = "closed"
        retry_in = 0.0
        if opened_at is not None:
            remaining = cooldown - (now - opened_at)
            if remaining > 0:
                state = "open"
                retry_in = remaining
                n_open += 1
            else:
                state = "half_open"
                n_half += 1
        breakers.append({
            "name": br.name,
            "state": state,
            "failures": failures,
            "retry_in_s": round(retry_in, 1),
        })

    # Degraded breakers first (open, then half-open), most failures first.
    _rank = {"open": 0, "half_open": 1, "closed": 2}
    breakers.sort(key=lambda b: (_rank[b["state"]], -b["failures"]))
    return {
        "total": len(items),
        "open": n_open,
        "half_open": n_half,
        "closed": len(items) - n_open - n_half,
        "breakers": breakers,
    }


def reset() -> None:
    """Clear all breakers (test/diagnostic helper)."""
    global _last_sweep
    with _breakers_lock:
        _breakers.clear()
        _last_sweep = 0.0   # so the next _breaker() sweeps — keeps tests deterministic
