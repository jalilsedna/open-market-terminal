"""The capability table — `docs/permissions.md` §3, built as §7 step 1.

A router asks for a CAPABILITY (a verb on a noun: `scanner.arm`, `users.manage`), never for a
role. This module is the one place that says which credential holds which capability, the way
`marketdata/instrument_templates.py` is the one place a futures symbol is mapped.

🔴 STEP 1 CHANGES ONE THING OBSERVABLE, NAMED BELOW, AND NOTHING ELSE. Every capability below maps onto one of the two gates that
existed before it, so every route answers byte-for-byte as it did — with ONE deliberate
narrowing: the removed operator-calls router's private check passed a request with no resolved
user, i.e. the first `?token=` visit before its cookie is set; through the shared gate that request
reads its own rows, as every other admin route treats it. The gates:

* `ADMIN` — `app.auth.require_admin`: the operator Bearer token, explicit keyless-local mode, or
  an account with the admin role. Refuses with 403 `admin access required`.
* `ADMIN_SESSION` — a real admin SESSION only, resolved by `app.auth.session_user`: a signed-in
  person's cookie. Not a per-user API key, not the operator token, not the `?token=` cookie, not
  keyless. Refuses with 403 `admin only`. Account writes (owner decision 3, 2026-09-26).
* `SUPER_ADMIN_SESSION` — a real SUPER-ADMIN session only (§7 step 2, built 2026-09-27), resolved
  the same way. Refuses with 403 `super-admin only`. Holds `users.grant_admin`.

When a request carries BOTH a Bearer header and a session cookie, the two session gates are decided
by the COOKIE and the Bearer is ignored (owner decision 2026-10-15, brief 58) — the rule
`app/routers/api_tokens.py` already follows for minting keys. Before brief 58 these gates resolved
the caller with `current_user`, which reads a per-user key first, so a staff key with the `write`
scope passed them.

"Admin" in every gate means a STAFF role (`app.auth.is_staff`: admin or super_admin), so a
super-admin holds everything an admin does. Which ACCOUNT an admin may change is a second,
independent rule — `app.auth.can_manage`, strictly below your own role — enforced by the account
routes themselves, because it depends on the target row and not only on the caller.

What step 1 bought is the NAME at every call site. Step 2 (`super_admin`) changed this table and
the account routes; step 3 (selectable admin grants) changes this table, and no router.

Rules this module holds (§3):

1. **Default-deny.** A capability missing from the table is refused with 403. A new route that
   names a capability nobody granted is unreachable, not open. `tests/test_permissions.py` also
   fails on any literal passed to `require`/`allows` that the table lacks, so the refusal is found
   in CI rather than by a customer.
2. **A capability says WHAT; `data_owner(request)` says WHOSE.** Nothing here scopes a read or a
   write to a tenant, and nothing here replaces that scoping.
3. **Panels degrade, actions refuse.** `require` raises; `allows` answers a bool for a surface
   that must render an empty shell with a reason instead of a 403.

The MCP tool levels are folded in (§7: "at step 1 or 2, not later"). `TOOL_LEVELS` below is the
per-tool classification that `mcp_server` used to hold as `_TOOL_ACCESS`, moved here verbatim;
each level is a capability (`tools.read` / `tools.write` / `tools.admin`) held by a gate in the same
table. BYTE-FOR-BYTE UNCHANGED: `tools.admin` is `ADMIN` evaluated on the MCP `Principal`
(a staff role, `app.auth.is_staff` — the operator token and keyless-local both resolve to admin
there, the same set `require_admin` accepts; since §7 step 2 that set includes `super_admin`, owner
decision 2026-09-27: admin-level tools stay open to every staff role until step 3's grants), and `tools.read`/`tools.write` are `ACCOUNT`, which any authenticated
principal holds, exactly as before. The API-key SCOPE a level consumes stays in `mcp_server`
(`_LEVEL_SCOPE`): a scope narrows a key, it is not a grant.
"""

from __future__ import annotations

from fastapi import HTTPException, Request

from app.auth import ROLE_SUPER_ADMIN, Principal, is_staff, require_admin, session_user, users

#: The shared operator gate (`app.auth.require_admin`).
ADMIN = "admin"
#: A real admin (or super-admin) session only — account writes. Never an API key.
ADMIN_SESSION = "admin_session"
#: A real super-admin session only — granting the admin role (§7 step 2), clearing a vendor (D7).
SUPER_ADMIN_SESSION = "super_admin_session"
#: Any authenticated account. Evaluated ONLY against an MCP `Principal` (`principal_holds`):
#: `require` refuses it, so this table can never open a ROUTE to every account by accident.
ACCOUNT = "account"

#: capability → the gate that holds it today. One table, not scattered literals (§3 rule 2).
#:
#: The names follow §3. Step 1 added six because §3 had no noun for a surface that already
#: existed. Each is operator-only today, exactly as the route was. MAR-249 removed the sixth,
#: `signals.publish`, with the old executor feed. The five: `records.all` (cross-tenant rows),
#: `data.manage` (the shared bar store), `system.jobs` (jobs that rewrite shared state),
#: `ops.deploy` (the deployment barrier), `users.list` (the account list, read-only).
CAPABILITIES: dict[str, str] = {
    # --- the box's own configuration ---------------------------------------------------------
    "settings.system": ADMIN,    # settings, factor/entry toggles, streams, plans, notify test
    "ops.deploy": ADMIN,         # POST /admin/deployment/{begin,status,end}
    "system.jobs": ADMIN,        # validate-factors, cortex, toggle-audit, train, reset-produced
    "data.manage": ADMIN,        # the shared historical bar store: upload, resample, deletes
    # --- shared workers ----------------------------------------------------------------------
    "scanner.arm": ADMIN,        # the SHARED sweep: arm, priority, and a manual run of it
    # --- other tenants' rows -----------------------------------------------------------------
    "records.all": ADMIN,        # every owner's rows: tracker tracks, outcomes, usage, calls
    # --- owner research (Gate A, `/strategy-studio`): WHAT; `require_primary_owner` is WHOSE --
    "research.owner": ADMIN,     # owner strategy research: data snapshots and research runs
    # --- accounts ----------------------------------------------------------------------------
    "users.list": ADMIN,         # GET /admin/users — the operator token may list (decision 3)
    "users.manage": ADMIN_SESSION,  # create and disable accounts BELOW your role (`can_manage`)
    "users.grant_admin": SUPER_ADMIN_SESSION,  # create an admin account (owner decision 2026-09-27)
    # --- the MCP agent feed: one capability per tool level (`TOOL_LEVELS` below) -------------
    "tools.read": ACCOUNT,       # market data, or a read of the caller's own tenant
    "tools.write": ACCOUNT,      # a write confined to the caller's own tenant (+ `write` scope)
    "tools.admin": ADMIN,        # system state, a shared budget, or minutes of a shared box
}


# --------------------------------------------------------------------------- #
# TOOL ACCESS CLASSIFICATION (the MCP tool audit, 2026-08-10)                   #
# --------------------------------------------------------------------------- #
# Every tool is classified, and an UNCLASSIFIED tool is treated as `admin` — see
# `tool_level`. Default-DENY is the whole point: a tool added later is invisible to ordinary
# accounts until someone decides what it is, rather than being exposed because nobody looked.
#
#   "read"   pure read. Either market data (the same answer for everyone) or a read already
#            scoped to the caller's tenant. Safe for any account holding the `mcp` scope.
#   "write"  mutates the CALLER'S OWN tenant and nothing else. Also needs the `write` scope.
#   "admin"  touches SYSTEM state, spends a shared budget, or is expensive enough that one
#            caller degrades the box for everyone. Admin accounts only.
#
# 🔴 THREE THINGS LAND IN "admin" THAT LOOK LIKE HARMLESS READS, and they are the reason this
# map is not just "does it write?":
#   * LLM-BACKED tools spend the OPERATOR'S provider budget. A read that costs someone else
#     money is not a read.
#   * SWEEPS AND BACKTESTS (`ibvp_sweep`, `walk_forward`, `*_backtest`, `monte_carlo`,
#     `candlestick_calibration`) run for minutes over the whole universe. On a 5-core box one
#     caller can starve every other tenant — a denial of service with a friendly name.
#   * WORKER TRIGGERS (`morning_run`) drive shared background
#     machinery and write system-wide rows.
TOOL_LEVELS: dict[str, str] = {
    # --- market data: the same answer whoever asks -------------------------------------
    "macro_dashboard": "read", "spot_metals": "read", "cot_positioning": "read",
    "cot_search": "read", "term_structure": "read", "sector_rotation": "read",
    "market_news": "read", "market_movers": "read",
    "session_clock": "read", "data_catalog": "read", "instruments_search": "read",
    "sec_filings": "read", "smart_money": "read", "fundamentals": "read",
    "equity_screener": "read", "daily_hitlist": "read",
    # --- analysis over market data (no persistence, bounded cost) ----------------------
    "analysis_cot": "read", "analysis_regime": "read", "analysis_brief": "read",
    "analysis_term_structure": "read", "volatility": "read", "risk_stats": "read",
    "pairs": "read", "signal_edge": "read", "volume_profile_edge": "read",
    "ibvp": "read",
    "entry_plan": "read",
    "order_flow": "read", "news_pulse": "read", "gates_check": "read",
    "position_size_read": "read", "portfolio_risk": "read", "market_setup": "read",
    "trade_setup": "read", "killzone_setup": "read", "orb_setup": "read",
    "supertrend_read": "read", "smc_read": "read", "vwap_trend_read": "read",
    "intraday_momentum_read": "read", "voc_read": "read", "regime_read": "read",
    "candlestick_read": "read", "strategy_signals": "read",
    "strategy_catalog": "read", "strategies": "read", "options_signals": "read", "futures_gex": "read",
    "tradingview_signals": "read", "reverse_dcf": "read",
    # --- verdict surfaces (the product's core reads) ----------------------------------
    "opportunity": "read", "opportunity_pair": "read", "opportunity_portfolio": "read",
    "decision_brief": "read", "briefing": "read", "daily_bias": "read",
    "brain_verdict": "read", "brain_screen": "read",
    "crypto_brain_verdict": "read", "crypto_brain_screen": "read",
    "forex_brain_verdict": "read", "forex_brain_screen": "read",
    "market_screen": "read", "signal_eval": "read",
    # --- the caller's OWN tenant, read-only -------------------------------------------
    "watchlist_summary": "read", "instruments_list": "read", "entry_watches": "read",
    "price_alerts": "read", "alerts_status": "read", "signal_tracker_read": "read",
    "track_record": "read", "cortex_read": "read", "learning_coverage": "read",
    "meta_label_status": "read", "crypto_bot_status": "read",
    "selector_recommend": "read",
    # --- writes confined to the caller's own tenant -----------------------------------
    "instruments_add": "write", "instruments_remove": "write",
}

#: Unmapped ⇒ admin. Listed explicitly anyway so the audit is READABLE as a decision rather
#: than as an omission — "we thought about it and it is expensive/shared" is a different
#: statement from "nobody classified it".
TOOL_LEVELS.update({
    # worker triggers / system writes
    "morning_run": "admin",
    # minutes-long sweeps and backtests: one caller degrades the box for everyone
    "backtest": "admin", "strategy_backtest": "admin", "killzone_backtest": "admin",
    "orb_backtest": "admin", "orb_scan": "admin",
    "ibvp_sweep": "admin", "walk_forward": "admin", "monte_carlo": "admin",
    "candlestick_calibration": "admin", "opportunity_calibration": "admin",
    "verdict_replay": "admin", "voc_curve": "admin", "factor_history": "admin",
})


def tool_level(name: str) -> str:
    """The access level for an MCP tool. UNKNOWN ⇒ 'admin' — default-deny, deliberately.

    A tool added without a classification should be unreachable by ordinary accounts, not
    reachable by them. Failing closed costs a follow-up PR; failing open costs a customer
    triggering a minutes-long sweep on a shared box, or spending the operator's LLM budget.
    """
    return TOOL_LEVELS.get(name, "admin")


def tool_capability(name: str) -> str:
    """The capability an MCP tool call needs: `tools.<level>`."""
    return f"tools.{tool_level(name)}"


def principal_holds(principal: Principal, capability: str) -> bool:
    """Whether an MCP caller holds `capability` — the tool layer's `allows`, for code that has a
    `Principal` (`app.auth.current_principal`) and no `Request`. Default-deny, like `require`: a
    capability missing from the table, or a gate this cannot evaluate on a principal
    (`ADMIN_SESSION` needs a real session), answers False."""
    gate = CAPABILITIES.get(capability)
    if gate == ACCOUNT:
        return True
    if gate == ADMIN:
        return is_staff(principal.role)
    return False


def _gate(capability: str) -> str:
    gate = CAPABILITIES.get(capability)
    if gate is None:
        # Default-deny. The detail names the capability because it is the developer who reads
        # this: a customer only ever meets it if a route shipped with an unregistered name, which
        # the test suite refuses first.
        raise HTTPException(status_code=403, detail=f"capability not granted: {capability}")
    return gate


def _require_admin_session(request: Request) -> str:
    user = session_user(request)          # the cookie decides; a Bearer header is ignored here
    if not is_staff(users.role(user)):
        raise HTTPException(status_code=403, detail="admin only")
    return str(user)


def _require_super_admin_session(request: Request) -> str:
    user = session_user(request)          # the cookie decides; a Bearer header is ignored here
    if users.role(user) != ROLE_SUPER_ADMIN:
        raise HTTPException(status_code=403, detail="super-admin only")
    return str(user)


def require(request: Request, capability: str) -> str:
    """Raise 403 unless this request holds `capability`; return the privileged principal (the
    same value `app.auth.require_admin` returns). For ACTIONS, and for reads that must refuse
    outright rather than degrade."""
    gate = _gate(capability)
    if gate == ADMIN:
        return require_admin(request)
    if gate == ADMIN_SESSION:
        return _require_admin_session(request)
    if gate == SUPER_ADMIN_SESSION:
        return _require_super_admin_session(request)
    # An unknown gate in the table is a bug here; refuse rather than guess.
    raise HTTPException(status_code=403, detail=f"capability not granted: {capability}")


def allows(request: Request, capability: str) -> bool:
    """Whether this request holds `capability` — the non-raising sibling, for PANELS that must
    degrade to an empty shell with a reason instead of a 403 (§3 "panels degrade")."""
    try:
        require(request, capability)
    except HTTPException:
        return False
    return True
