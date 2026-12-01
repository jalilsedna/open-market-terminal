"""In-process TTL cache (SPEC.md §6).

A small, thread-safe, in-memory cache keyed by (namespace, params) with the
per-data-type TTLs declared in `cache/__init__.py`. Mandatory infra, not an
optimization: free providers throttle, so every `dataservices/` data function
routes its provider calls through here.

Scope deliberately minimal for a single-user local terminal: the cache lives in
the process and resets on restart. It can be swapped for a disk/SQLite backend
later (Phase 3 pre-cache jobs) without touching call sites — they only use
`cached()` / `get_or_set()`.
"""

from __future__ import annotations

import functools
import hashlib
import inspect
import json
import threading
import time
from collections.abc import Callable
from typing import Any, TypeVar

from cache import TTL_SECONDS

T = TypeVar("T")

# key -> (expires_at_epoch, value)
_store: dict[str, tuple[float, Any]] = {}
_lock = threading.Lock()


def _key(namespace: str, payload: Any) -> str:
    """Stable cache key from a namespace + JSON-able call signature."""
    blob = json.dumps(payload, sort_keys=True, default=str)
    digest = hashlib.sha1(blob.encode("utf-8")).hexdigest()[:16]
    return f"{namespace}:{digest}"


def _is_empty(value: Any) -> bool:
    """Did the producer come back with nothing? `[]` / `{}` / `None` — the shape a provider
    returns when it declines WITHOUT raising. Note `0` and `False` are NOT empty: they are
    real readings, and treating them as failures would re-fetch a legitimately zero value
    on every call."""
    if value is None:
        return True
    if isinstance(value, (list, tuple, dict, set, str)):
        return len(value) == 0
    return False


def failed_read(value: Any) -> bool:
    """Is this a service-level DEGRADED read — `{ok: False, reason: …}`?

    The valuation/fundamentals services memoize their own answer, and a refusal is not a
    result: pinning `{ok: False}` under the 24h `fundamentals` TTL keeps a page dark for a
    full day after the provider underneath it has recovered. Pass this as `empty_when` so a
    refusal gets the short negative TTL while a real answer keeps the full one."""
    return isinstance(value, dict) and value.get("ok") is False


def get_or_set(category: str, namespace: str, payload: Any, producer: Callable[[], T],
               *, cache_empty_for: float | None = None,
               empty_when: Callable[[Any], bool] | None = None) -> T:
    """Return a cached value or compute, store, and return it.

    `category` selects the TTL from `TTL_SECONDS` (e.g. "eod", "cot", "macro").
    The `producer` runs OUTSIDE the lock so a slow provider call never blocks
    other cache reads.

    `cache_empty_for` caps how long an EMPTY producer result is memoized (a "negative
    cache"). Without it, a provider that signals failure by returning `[]` rather than
    raising gets that emptiness pinned for the FULL category TTL — 7 days on `profile` —
    and no later repair can dislodge it, because the memo outlives the fix. The value is
    still returned either way; only its lifetime changes. See `cache.EMPTY_TTL_SECONDS`.

    `empty_when` overrides what counts as empty (default `_is_empty`). A service whose
    refusal has a shape of its own passes `failed_read` so `{ok: False}` is capped too —
    capping only the provider layer leaves the SERVICE memo pinning the failure for its
    own full TTL, which is the same bug one layer up.
    """
    ttl = TTL_SECONDS.get(category, 0)
    key = _key(namespace, payload)
    now = time.monotonic()

    with _lock:
        hit = _store.get(key)
        if hit and hit[0] > now:
            return hit[1]

    value = producer()

    if cache_empty_for is not None and (empty_when or _is_empty)(value):
        ttl = min(ttl, cache_empty_for)

    with _lock:
        _store[key] = (now + ttl, value)
    return value


#: Returned by `peek()` when there is nothing stored at all — distinct from a stored `None`.
MISS = object()


def peek(namespace: str, payload: Any, *, allow_stale: bool = False) -> Any:
    """Return what is already stored for (namespace, payload) — **never computes**.

    `MISS` when nothing is stored; with `allow_stale=False` an EXPIRED entry is also a `MISS`.

    For a metered read whose cost is the COMPUTATION, not the caller. A shared, system-wide
    answer (every account gets byte-identical bytes) should charge whoever causes the work and
    be free for everyone reading the memoized result — a per-account quota on a cache HIT bounds
    nothing and only refuses someone a page they are entitled to. `allow_stale=True` additionally
    serves a lapsed entry, so an exhausted account gets a marked-stale answer rather than a
    refusal. Entries are only dropped by `clear()`/`invalidate()`, so once a value has been
    computed a stale read stays available for the life of the process.
    """
    key = _key(namespace, payload)
    now = time.monotonic()
    with _lock:
        hit = _store.get(key)
    if hit is None:
        return MISS
    expires, value = hit
    if expires > now or allow_stale:
        return value
    return MISS


#: Stands in for a default that is not JSON — see `_payload_builder`.
_DEFAULT_MARKER = "<default>"


def _json_stable(value: Any) -> bool:
    try:
        json.dumps(value, sort_keys=True)
    except (TypeError, ValueError):
        return False
    return True


def _payload_builder(func: Callable[..., Any]) -> Callable[..., Any]:
    """The key payload for a call of `func`, in CANONICAL form: what the call asks for, not how
    the caller spelled it.

    🔴 THE DEFECT THIS EXISTS FOR (brief 57, box read 2026-10-10 on `d7796bc`): the key used to be
    the raw `(args, kwargs)` split, so `reverse_dcf.read("AAPL")` (gates) and the router's
    `read(symbol, wacc=None, terminal_growth=0.025, years=10)` — the defaults spelled out — were two
    entries, each priced off the live quote of its own moment: `/gates` and `/reverse-dcf` showed
    AAPL's forward upside as -0.6416 and -0.6432, and each spent its own provider calls.

    The call is bound to the signature with its defaults applied; positional-only and `*args`
    values stay positional, every named parameter (and `**kwargs`) is keyed by name. So `f(a)`,
    `f(a, 1)` and `f(a, b=1)` with default `b=1` share one key, and a different value never does.
    A call that cannot bind keeps the raw split (the real call raises anyway).

    KEY STABILITY: applying defaults puts default VALUES into the key, and `_key` falls back to
    `str()` — an `object()` sentinel's `str()` carries a memory address. A default that is not
    JSON is keyed by a fixed marker while the call passes that very object (every `@cached`
    default in the repo was JSON on 2026-10-10 — an AST + runtime scan of all 137 — so this is a
    guard, not a live path)."""
    try:
        sig = inspect.signature(func)
    except (TypeError, ValueError):
        sig = None
    if sig is None:
        return lambda *args, **kwargs: {"args": args, "kwargs": kwargs}
    params = sig.parameters
    unstable = {name: p.default for name, p in params.items()
                if p.default is not p.empty and not _json_stable(p.default)}

    def payload(*args: Any, **kwargs: Any) -> dict:
        try:
            bound = sig.bind(*args, **kwargs)
        except TypeError:
            return {"args": args, "kwargs": kwargs}
        bound.apply_defaults()
        positional: list = []
        named: dict = {}
        for name, value in bound.arguments.items():
            kind = params[name].kind
            if name in unstable and value is unstable[name]:
                value = _DEFAULT_MARKER
            if kind is inspect.Parameter.POSITIONAL_ONLY:
                positional.append(value)
            elif kind is inspect.Parameter.VAR_POSITIONAL:
                positional.extend(value)
            elif kind is inspect.Parameter.VAR_KEYWORD:
                named.update(value)
            else:
                named[name] = value
        return {"args": positional, "kwargs": named}

    return payload


def cached(category: str | Callable[[tuple, dict], str], *, cache_empty_for: float | None = None,
           empty_when: Callable[[Any], bool] | None = None,
           version: str | None = None) -> Callable[[Callable[..., T]], Callable[..., T]]:
    """Decorator caching a function's result by its (kw)args under `category`.

    Args must be JSON-serialisable (they are here — symbols, dates, providers). The key is the
    CANONICAL call (`_payload_builder`): spelling a default out, or passing a parameter by
    position instead of by name, reads the same entry.

    `category` may be a callable `(args, kwargs) -> category` when ONE function serves data whose
    freshness differs by argument — a bar fetcher that takes an `interval` serves daily bars AND
    intraday bars, and a single fixed category is wrong for one of them (see
    `cache.bars_category`). The category is resolved per call; the key does not include it, so a
    resolver must be a pure function of the arguments (the same arguments always resolve alike).
    A resolver receives the call's RAW `(args, kwargs)`, as it always has; since calls that differ
    only in spelling now share a key, a resolver's own default must equal the function's (pinned
    for every resolver in `tests/test_cache_key_canonical.py`).

    `cache_empty_for` caps the TTL applied to an EMPTY result — use it on any fetcher whose
    provider signals failure by returning `[]` instead of raising, so a transient blip cannot
    be pinned for the full category TTL. `cache.EMPTY_TTL_SECONDS` is the house default.
    `empty_when` overrides what "empty" means (see `failed_read` for `{ok: False}` services).
    `version` is part of the cache identity: a function whose ANSWER depends on a policy constant
    (`market.crypto_history`'s pinned venue) passes it, so changing the policy can never re-serve
    an entry computed under the old one. The namespace keeps its `module.qualname` prefix, so
    `invalidate` still finds it.
    """

    def decorator(func: Callable[..., T]) -> Callable[..., T]:
        namespace = f"{func.__module__}.{func.__qualname__}" + (f"#{version}" if version else "")
        payload_of = _payload_builder(func)

        @functools.wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> T:
            cat = category(args, kwargs) if callable(category) else category
            return get_or_set(cat, namespace, payload_of(*args, **kwargs), lambda: func(*args, **kwargs),
                              cache_empty_for=cache_empty_for, empty_when=empty_when)

        # Published so `will_compute()` can ask "is THIS call warm?" with the decorator's own key.
        wrapper._cache_namespace = namespace     # type: ignore[attr-defined]
        wrapper._cache_category = category       # type: ignore[attr-defined]
        wrapper._cache_payload = payload_of      # type: ignore[attr-defined]
        return wrapper

    return decorator


def will_compute(func: Callable[..., Any], *args: Any, **kwargs: Any) -> bool:
    """Would calling `func(*args, **kwargs)` actually DO the work, or just re-serve a memo?

    `peek()` answers this for a hand-rolled `get_or_set`; this answers it for anything wearing
    `@cached`, which is where the question keeps arising. **Meter the WORK, not the READ**
    (`docs/permissions.md` §5b): a route whose service is already memoized must not charge a
    quota for re-serving that memo — `/lbo` and `/montecarlo` each charged a `backtest.run`
    (3/day on the free tier) on every call while `lbo.read` and `montecarlo.read` had been
    `@cached` for 24 HOURS, so Research·Valuation spent two of three daily runs on page load
    re-reading a cache. That is the accounting `metering.consume` already avoids by refunding
    refusals, one layer out.

    The key is the decorator's own canonical form (`func._cache_payload`), so `read(sym,
    overrides=o)`, `read(sym, o)` and — when `o` is the default — `read(sym)` all ask about the
    same entry. That trap (the raw `(args, kwargs)` split) is CLOSED since brief 57. The VALUES
    must still match the real call's; a mismatch fails safe (it reads as a miss and charges),
    never the other way.

    Returns True for an undecorated function: something with no memo always does the work.
    """
    namespace = getattr(func, "_cache_namespace", None)
    if namespace is None:
        return True
    return peek(namespace, func._cache_payload(*args, **kwargs)) is MISS


def clear() -> None:
    """Drop all cached entries (test/diagnostic helper)."""
    with _lock:
        _store.clear()


def invalidate(*namespace_prefixes: str) -> int:
    """Drop every cached entry whose namespace starts with one of `namespace_prefixes`;
    returns how many were dropped.

    For SETTINGS WRITES. A toggle that changes what a cached function computes must drop
    that function's entries, or the operator flips it and the terminal keeps serving
    pre-toggle answers until the TTL expires — `@cached("eod")` is 24 HOURS. That is not a
    stale read, it is a confident answer on stale premises, with the settings panel showing
    the new value the whole time.

    A namespace is `f"{func.__module__}.{func.__qualname__}"`, so pass a module prefix WITH
    the trailing dot (`"services.entry."`) — it keeps a sibling module such as `services.entry_x`
    from being swept up by accident.

    Restarting the app is NOT an equivalent workaround, and neither is calling `clear()` from
    `docker compose exec python`: `_store` is a module global in the uvicorn process, so an
    exec'd interpreter clears its own fresh, empty dict and reports success.
    """
    with _lock:
        doomed = [k for k in _store
                  if any(k.startswith(p) for p in namespace_prefixes)]
        for key in doomed:
            del _store[key]
    return len(doomed)


def stats() -> dict:
    """Cache introspection for /doctor: total vs live (non-expired) entries and
    the distinct namespaces (cached functions) currently populated."""
    now = time.monotonic()
    with _lock:
        items = list(_store.items())
    live = sum(1 for _k, (expires, _v) in items if expires > now)
    namespaces = sorted({k.rsplit(":", 1)[0] for k, _ in items})
    return {"entries": len(items), "live": live, "namespaces": namespaces}
