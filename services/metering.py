"""Per-account usage metering — the accounting a triggering tier cannot ship without.

`docs/permissions.md` §5b: the operator's decision (2026-08-10) is that **tiers DO trigger work**
— what differs between tiers is how much information each receives, never which verbs they may
use. That makes an unmetered customer an unbounded bill payable by the operator, on the operator's
provider and LLM keys. This module is that missing accounting.

**What it is NOT.** It is not a permission check and it must never be used as one. A capability
says *what* you may do, the `owner` says *whose* data, and a quota says *how much* — three
different questions (`docs/permissions.md` §2). Metering an action a caller is not allowed to
perform hides an authorization bug behind a rate limit; gating an action with `require_admin`
because it is expensive is the mistake the handoff explicitly warns against.

**The shape, and why each part is the way it is:**

* **Fixed calendar windows, not rolling ones.** A rolling window needs a row per event; a fixed
  window needs one counter per (owner, capability, window). The whole table is then O(tenants ×
  capabilities), prunable, and a quota check is a single indexed read.
* **Quotas are PLAN DATA in `kv`, not constants.** §5b requires a tier's allowance to change
  without a code change. `_DEFAULT_PLANS` is a seed for a fresh install, not the source of truth.
* **A refusal degrades — `{ok: False, reason}` — and the reason NAMES the quota and when it
  resets.** The repo's cardinal rule is that a read degrades and never fakes; a silently truncated
  result would be a fake read, and a bare "denied" leaves the customer unable to act on it.
* **Unlimited is a real quota**, spelled `None`, and it is what admins and the operator get. The
  operator paying their own bill is not a customer.
"""
from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

log = logging.getLogger("market_terminal.metering")

#: kv slot holding the plan table. Edited by the operator; seeded from `_DEFAULT_PLANS`.
QUOTAS_KV = "metering:quotas"

#: kv slot holding `owner -> plan name`. An account with no entry gets `_DEFAULT_PLAN`.
PLANS_KV = "metering:account_plans"

_DEFAULT_PLAN = "free"

#: Window lengths a quota may use. Kept to a tiny set on purpose: every additional window is a
#: distinct counter row per tenant per capability, and "per month" is not something a fixed
#: window can express honestly across month lengths without a calendar library.
_WINDOWS = {"hour": timedelta(hours=1), "day": timedelta(days=1)}

#: The metered capabilities. A name here is a COST CENTRE, not a permission: each one names a
#: distinct way a request spends the operator's money.
#:   research.llm   — an LLM pass (narrative, research, TradingAgents)
#:   backtest.run   — a backtest / walk-forward replay
#:   scanner.run    — a customer-triggered sweep (see §5b's systems caveat before wiring this)
#:   provider.heavy — a read that fans out to per-symbol provider calls (morning run, coverage)
CAPABILITIES = ("research.llm", "backtest.run", "scanner.run", "provider.heavy")

#: Seed only — the live table lives in `kv`. `None` means unlimited.
#: The numbers are deliberately conservative: too low is a customer complaint, too high is a bill
#: the operator cannot refuse, and only one of those is recoverable.
_DEFAULT_PLANS: dict[str, dict[str, dict]] = {
    # A comprehension, not `dict.fromkeys(CAPABILITIES, {...})` — that shares ONE dict across
    # every capability, so editing one plan entry would silently edit them all.
    "operator": {cap: {"limit": None, "window": "day"} for cap in CAPABILITIES},
    "free": {
        "research.llm": {"limit": 5, "window": "day"},
        "backtest.run": {"limit": 3, "window": "day"},
        "scanner.run": {"limit": 2, "window": "day"},
        "provider.heavy": {"limit": 10, "window": "day"},
    },
}


def _now() -> datetime:
    return datetime.now(UTC)


def window_start(window: str, at: datetime | None = None) -> str:
    """The opening instant of the window `at` falls in, as a sortable ISO string.

    Truncation, never "now minus an hour": every caller in a window must agree on its key, or two
    requests a second apart land in different windows and the quota never binds.
    """
    at = at or _now()
    if window == "hour":
        at = at.replace(minute=0, second=0, microsecond=0)
    else:                                    # "day", and the fallback for an unknown window
        at = at.replace(hour=0, minute=0, second=0, microsecond=0)
    return at.isoformat(timespec="seconds")


def _window_end(window: str, start: str) -> str:
    return (datetime.fromisoformat(start) + _WINDOWS.get(window, _WINDOWS["day"])).isoformat(
        timespec="seconds")


def plans() -> dict[str, dict[str, dict]]:
    """The live plan table — kv if present, else the seed. Never raises: a metering failure must
    not take down the read it is metering (see `consume`'s fail-open note)."""
    try:
        from app import db
        stored = db.kv_get(QUOTAS_KV, None)
    except Exception:  # noqa: BLE001 — degrade to the seed, never break the caller
        stored = None
    return stored if isinstance(stored, dict) and stored else _DEFAULT_PLANS


def merge_plans(patch: dict) -> dict:
    """Merge `patch` into the live plan table and return the result — WITHOUT storing it.

    🔑 **MERGE, NOT REPLACE, BECAUSE A PARTIAL REPLACE SILENTLY PRICES THINGS TO ZERO.** A quota
    edit is almost always one number ("raise the free plan's provider.heavy to 15"), and under
    replace semantics that PUT would drop every other plan and capability — after which `quota()`
    defaults an unlisted CUSTOMER capability to `0`, i.e. the feature stops working for every
    customer, with nothing in the response saying so.

    Three levels merge, because each is a thing an operator edits on its own:
      * **plan** — touching `free` must not disturb `operator`;
      * **capability** — raising `provider.heavy` must not drop `research.llm`;
      * **spec field** — sending `{"limit": 15}` keeps the existing `window`, which is what
        "change the limit" plainly means.

    The base is the LIVE table (`plans()`), which itself falls back to the seed — so the first
    edit on a fresh install merges onto the seeded defaults rather than erasing them.

    ⚠️ Merge alone can never REMOVE a plan or capability. That is what
    `PUT /usage/plans?replace=true` is for: deletion has to be explicit, because it is the
    destructive direction.
    """
    merged = {plan: {cap: dict(spec) for cap, spec in (caps or {}).items()}
              for plan, caps in plans().items()}
    for plan, caps in (patch or {}).items():
        if not isinstance(caps, dict):
            continue
        target = merged.setdefault(str(plan), {})
        for cap, spec in caps.items():
            if isinstance(spec, dict):
                target.setdefault(str(cap), {}).update(spec)
            else:
                target[str(cap)] = spec
    return merged


def plan_for(owner: str, *, role: str | None = None) -> str:
    """Which plan an account is on.

    **An admin is on `operator`, always.** Metering exists to bound what CUSTOMERS spend on the
    operator's keys; the operator throttling themselves is friction with no beneficiary. This is
    the one place role and plan meet, and it is deliberately explicit rather than a quota of
    `None` scattered through the call sites.
    """
    from app.auth import is_staff  # a super-admin is staff too (docs/permissions.md §7 step 2)

    if is_staff(role):
        return "operator"
    try:
        from app import db
        mapping = db.kv_get(PLANS_KV, None) or {}
        if isinstance(mapping, dict) and owner in mapping:
            return str(mapping[owner])
        if owner == db.primary_owner() or owner == db.LOCAL_DATA_OWNER:
            return "operator"
    except Exception:  # noqa: BLE001
        pass
    return _DEFAULT_PLAN


def quota(owner: str, capability: str, *, role: str | None = None) -> dict:
    """`{plan, limit, window}` for one (account, capability). `limit=None` is unlimited."""
    plan = plan_for(owner, role=role)
    table = plans()
    spec = (table.get(plan) or {}).get(capability) or {}
    limit = spec.get("limit", 0 if plan != "operator" else None)
    window = str(spec.get("window") or "day")
    return {"plan": plan, "limit": limit, "window": window}


def status(owner: str, *, role: str | None = None) -> dict:
    """Every metered capability's `{limit, used, remaining, resets_at}` for this account.

    The surface a customer reads to know where they stand BEFORE they hit a wall — a quota the
    user cannot see is indistinguishable from a broken feature.
    """
    out: dict[str, dict] = {}
    for cap in CAPABILITIES:
        q = quota(owner, cap, role=role)
        start = window_start(q["window"])
        used = 0
        if q["limit"] is not None:
            try:
                from app import db
                used = db.usage_read(owner, start).get(cap, 0)
            except Exception:  # noqa: BLE001
                used = 0
        out[cap] = {
            "plan": q["plan"], "limit": q["limit"], "used": used,
            "remaining": None if q["limit"] is None else max(0, q["limit"] - used),
            "window": q["window"], "resets_at": _window_end(q["window"], start),
        }
    return out


def refund(owner: str, capability: str, *, cost: int = 1, role: str | None = None) -> str | None:
    """Hand back an allowance unit that bought nothing. Returns the WINDOW it credited, or None
    when nothing was counted (the operator plan) — so the attribution ledger can file the matching
    negative row under the same window instead of assuming one.

    🔑 **A READ THAT CANNOT DO THE WORK MUST NOT SPEND AN ALLOWANCE** (2026-08-13, learned on
    `/orderflow`: with no provider key the read returned "not configured" instantly and still
    took `used` 1 → 2). `consume` already refunds its own refusals; this is the same accounting
    for the case the charge site cannot see in advance — the call was made, and it came back
    degraded.

    Best-effort and silent: a failed refund must never turn a degraded read into an error. The
    counter is a cost bound, not an authorization gate (see the module docstring), so the worst
    case is one over-counted unit rather than a broken surface.
    """
    q = quota(owner, capability, role=role)
    if q["limit"] is None:
        return None                             # operator plan — nothing was counted
    try:
        from app import db
        db.usage_bump(owner, capability, window_start(q["window"]), -cost)
    except Exception:  # noqa: BLE001 — see above; never raise out of a refund
        log.warning("metering: refund failed for %s/%s — counter may over-count by %d",
                    owner, capability, cost)
    return q["window"]


def refusal_reason(capability: str, limit: int, window: str, resets_at: str) -> str:
    """The refusal text every charge door returns: the capability, the allowance and the reset."""
    return f"{capability} quota reached for this account ({limit} per {window}) — resets at {resets_at}"


def charge_terms(owner: str, capability: str, *, cost: int = 1, role: str | None = None,
                 feature: str = "unknown") -> dict:
    """What `consume` would charge, WITHOUT charging: who pays, the plan's limit and window.

    For a charge that must commit in the SAME transaction as its own record, so it happens exactly
    once per unit of work (`app.db.futures_sim_charge`: the quota unit of a simulation run and its
    `charged` marker). The counter is the same `usage_counters` row `consume` bumps — one
    authority, never a second counter. `limit=None` is the unlimited operator plan."""
    q = quota(owner, capability, role=role)
    start = window_start(q["window"])
    return {"owner": owner, "capability": capability, "cost": int(cost), "feature": feature,
            "plan": q["plan"], "limit": q["limit"], "window": q["window"], "window_start": start,
            "resets_at": _window_end(q["window"], start)}


def consume(owner: str, capability: str, *, cost: int = 1, role: str | None = None) -> dict:
    """Charge `cost` against this account's quota. `{ok: True, ...}` to proceed, `{ok: False,
    reason, ...}` to refuse — the caller returns that straight to its surface.

    🔴 **INCREMENT FIRST, THEN DECIDE — and REFUND when refusing.** Checking before incrementing
    is a TOCTOU race: two concurrent requests both read `used = limit - 1`, both pass, and the
    quota is exceeded by exactly the concurrency that made it worth having. The counter is bumped
    atomically, and a call that lands over the line hands its cost back so a refusal never
    consumes budget it did not spend.

    ⚠️ **IT FAILS OPEN, DELIBERATELY.** If the counter store is unreachable this ALLOWS the call
    and logs it. A metering outage must not become a service outage — the failure mode of failing
    closed is that every customer's terminal stops working because a housekeeping table is
    unavailable, which is far worse than a few uncounted calls. That trade is only sound because
    quotas here bound COST, not access; if this were ever load-bearing for authorization the
    choice would have to be the opposite (and it must not be — see the module docstring).
    """
    q = quota(owner, capability, role=role)
    limit = q["limit"]
    start = window_start(q["window"])
    resets_at = _window_end(q["window"], start)
    if limit is None:
        return {"ok": True, "plan": q["plan"], "limit": None, "used": 0,
                "remaining": None, "resets_at": resets_at, "window": q["window"]}

    try:
        from app import db
        used = db.usage_bump(owner, capability, start, cost)
    except Exception as exc:  # noqa: BLE001 — see the fail-open note above
        log.warning("metering: counter unavailable for %s/%s (%s) — allowing the call",
                    owner, capability, type(exc).__name__)
        return {"ok": True, "plan": q["plan"], "limit": limit, "used": 0,
                "remaining": None, "resets_at": resets_at, "unmetered": True,
                "window": q["window"]}

    if used > limit:
        try:
            from app import db
            db.usage_bump(owner, capability, start, -cost)      # refund the refused call
        except Exception:  # noqa: BLE001
            pass
        return {
            "ok": False,
            # Names the capability, the allowance, and when it resets: a refusal a customer
            # cannot act on is a dead end dressed as an error.
            "reason": refusal_reason(capability, limit, q["window"], resets_at),
            "window": q["window"],
            "plan": q["plan"], "limit": limit, "used": min(used - cost, limit),
            "remaining": 0, "resets_at": resets_at,
        }
    # `window` is REPORTED, not inferred by the caller: the attribution ledger files each charge
    # under the window it was actually counted in, and an "hour" capability recorded as "day"
    # would put the row in a bucket the counter never used.
    return {"ok": True, "plan": q["plan"], "limit": limit, "used": used,
            "remaining": max(0, limit - used), "resets_at": resets_at, "window": q["window"]}
