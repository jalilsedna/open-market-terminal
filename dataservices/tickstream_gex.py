"""Dealer gamma (GEX) for one futures root from TickStream `/v1/gex`, through the official SDK (MAR-228).

`services/gex.py` is the one caller. Context only: no verdict, factor, scanner, entry or order path reads
this module (owner order 2026-11-20). A vote waits for a point-in-time backtest and the owner.

Vendor facts (`/docs/gex` and `/docs/limits`, read in full 2026-11-20):
  * "chains about every 30 s, quotes live". "OCC publishes open interest once per day".
  * "There is currently no hard per-key REST rate limit". This module still sends one request at a time
    and holds each answer `GEX_TTL_S`, so a page that opens often asks at most twice a minute per root.
  * 403 `gex_plan_required` and `plan_required`: "Your packages don't include this." 404 `no_data`.
    5xx `chain_loading` is "not a fault": the chain is being added to the live poll.

🔑 Freshness: `updated` is the vendor's time stamp in unix seconds. The box measured it 0.3 to 0.9 s old
on every live read (2026-11-19), so it may be the time of the computation and not of the chain. This
module therefore never calls an answer `live`. It reports the age of `updated` and the state `current`,
`stale` or `future_ts`, computed at each read, so a held answer ages.

Expiry filter (`dte`, MAR-228 task 3): `all` (every expiry), `0` (today's) or `1` (tomorrow's), each held
apart. 🔑 Box probe 2026-11-23 at 00:28 ET: `dte=0` for NQ, ES, GC and CL answered HTTP 200 with every
exposure 0.0, no flip and no level. That is no chain, not zero gamma. Such an answer is the typed failure
`no_chain`, for every `dte`. Why the 0DTE chain was empty then is not verified.

Every failure is a typed `{ok: False, kind, category, reason}`. The reason is fixed text, never the
vendor's message. Layering: the standard library and `providers/`.
"""
from __future__ import annotations

import threading
import time
from collections.abc import Callable
from typing import Any

from providers.tickstream import gex as gex_parse
from providers.tickstream import sdk_archive

PROVIDER = "tickstream"
#: A held answer serves this long: the vendor refreshes a chain about every 30 s.
GEX_TTL_S = 30
#: A failed read is held this long, so a refused source is not asked again on every page.
FAILURE_TTL_S = 30
REQUEST_TIMEOUT_S = 10.0
#: An `updated` older than this is `stale`: four of the vendor's 30 s chain refreshes.
STALE_AFTER_S = 120
#: An `updated` more than this far ahead of our clock is the fault `future_ts`.
FUTURE_TOLERANCE_S = 5
ROOTS = sdk_archive.GEX_FUTURES
#: The single names of `/docs/gex`. `snapshot` serves them too (the `options_gex` factor reads them).
STOCKS = sdk_archive.GEX_STOCKS
DTES = sdk_archive.GEX_DTES
#: The expiries each `dte` names, in the vendor's words ("expires today", "tomorrow").
DTE_LABELS = {"all": "every expiry", "0": "the expiry of today (0DTE)", "1": "the expiry of tomorrow (1DTE)"}
#: The exposures that are all exactly 0 in an empty chain (box probe 2026-11-23).
_EXPOSURES = ("net_gex_m", "dex_m", "vanna_k", "charm_m")
_NO_DATA_CODES = frozenset({"no_data", "unknown_symbol"})
_PLAN_CODES = frozenset({"gex_plan_required", "plan_required", "account_suspended"})
_OFF_CODES = frozenset({"sdk_absent", "sdk_version_mismatch", "not_configured", "key_prefix_unknown"})
_WARNING = {"stale": "this GEX answer is stale: do not read it as current",
            "future_ts": "this GEX answer has a vendor stamp in the future: its time is not trusted"}
FRESHNESS_BASIS = ("the age of the vendor's `updated` stamp. It may be the time of the computation, not of "
                   "the option chain, so it is not proof that the chain is fresh. Open interest is daily (OCC)")

#: One lock for each root, so a slow read of one root does not hold the others.
_locks = {root: threading.Lock() for root in ROOTS + STOCKS}
_client_lock = threading.Lock()
_client: Any = None
_held: dict[tuple[str, str], dict[str, Any]] = {}


def _failure(kind: str, category: str, reason: str, **extra: Any) -> dict[str, Any]:
    return {"ok": False, "kind": kind, "category": category, "reason": reason, **extra}


def _from_error(exc: sdk_archive.ArchiveError) -> dict[str, Any]:
    if exc.code in _NO_DATA_CODES:
        category = "no_data"
    elif exc.code in _PLAN_CODES:
        category = "plan_required"
    elif exc.code in _OFF_CODES:
        category = "not_available"
    else:
        category = "provider_error"
    return _failure(exc.code, category, exc.reason, status=exc.status, requires=exc.requires)


def _sdk_client(make_client: Callable[[], Any] | None) -> Any:
    global _client
    if make_client is not None:
        return make_client()
    with _client_lock:
        if _client is None:
            _client = sdk_archive.client(timeout_s=REQUEST_TIMEOUT_S)
        return _client


def _echo(value: object) -> str | None:
    """The expiry filter the answer names, or None. Only `"all"`, `"0"`, `"1"`, `0` and `1` count (the box
    measured `dte=all` echoed as `all`, 2026-11-23). A bool or a float is not an echo."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int) and value in (0, 1):
        return str(value)
    return value if isinstance(value, str) and value in DTES else None


def _empty(parsed: dict[str, Any]) -> bool:
    """No chain: no level, no flip and every exposure exactly 0 (box probe 2026-11-23)."""
    return (not parsed["levels"] and parsed["flip_level"] is None
            and all(parsed[k] == 0 for k in _EXPOSURES))


def _read(root: str, dte: str, make_client: Callable[[], Any] | None,
          clock: Callable[[], float]) -> dict[str, Any]:
    """One provider read. The caller holds the root's lock. The clock is read after the request."""
    try:
        body = sdk_archive.gex(_sdk_client(make_client), root, dte)
        parsed = gex_parse.parse(body, root)
    except sdk_archive.ArchiveError as exc:
        return {**_from_error(exc), "expires_at": clock() + FAILURE_TTL_S}
    except Exception as exc:  # noqa: BLE001 — any other failure: its type only, held like a refusal
        return {**_failure("read_failed", "provider_error", f"the gex read failed ({type(exc).__name__})"),
                "expires_at": clock() + FAILURE_TTL_S}
    now = clock()
    if parsed["kind"] != "gex":
        return {**_failure("gex_unusable", "provider_error", parsed["reason"]), "expires_at": now + FAILURE_TTL_S}
    echo = _echo(body.get("dte") if isinstance(body, dict) else None)
    if echo != dte:
        why = "names no readable expiry filter" if echo is None else "names a different expiry filter"
        return {**_failure("gex_unusable", "provider_error", f"the /gex answer {why}"),
                "expires_at": now + FAILURE_TTL_S}
    if _empty(parsed):
        return {**_failure("no_chain", "no_data", f"TickStream served no option chain for {DTE_LABELS[dte]} of "
                           f"{root}: every exposure is 0 and no strike has a level. That is absent, not zero GEX"),
                "expires_at": now + FAILURE_TTL_S}
    return {"ok": True, "parsed": parsed, "received_at_s": int(now), "expires_at": now + GEX_TTL_S}


def freshness(updated_s: int, now: float) -> dict[str, Any]:
    """The state of one answer at `now`. Never `live`."""
    age = now - updated_s
    if age < -FUTURE_TOLERANCE_S:
        state = "future_ts"
    elif age <= STALE_AFTER_S:
        state = "current"
    else:
        state = "stale"
    return {"state": state, "updated_s": updated_s, "age_s": round(max(age, 0.0), 1),
            "stale_after_s": STALE_AFTER_S, "live": False, "basis": FRESHNESS_BASIS}


def snapshot(root: str, *, dte: str = "all", make_client: Callable[[], Any] | None = None,
             clock_s: Callable[[], float] = time.time) -> dict[str, Any]:
    """The GEX read for one root and one expiry filter with its freshness, or a typed failure. Never raises."""
    if root not in ROOTS and root not in STOCKS:
        return _failure("not_covered", "no_data",
                        f"TickStream serves GEX for {', '.join(ROOTS + STOCKS)} only")
    if dte not in DTES:
        return _failure("bad_dte", "bad_request", f"dte is one of {', '.join(DTES)}")
    with _locks[root]:
        held = _held.get((root, dte))
        if held is None or clock_s() >= held["expires_at"]:
            held = _read(root, dte, make_client, clock_s)
            _held[(root, dte)] = held
    if not held.get("ok"):
        return {k: v for k, v in held.items() if k != "expires_at"}
    parsed = {k: v for k, v in held["parsed"].items() if k != "kind"}
    fresh = freshness(parsed["updated_s"], clock_s())
    return {"ok": True, **parsed, "provider": PROVIDER, "endpoint": sdk_archive.GEX_ENDPOINT,
            "received_at_s": held["received_at_s"],
            "freshness": fresh, **({} if fresh["state"] == "current" else {"warning": _WARNING[fresh["state"]]})}


def reset() -> None:
    """Forget everything (tests)."""
    global _client
    with _client_lock:
        _client = None
    _held.clear()
