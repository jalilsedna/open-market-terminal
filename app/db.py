"""SQLite persistence (ROADMAP C2).

A tiny, dependency-free storage layer (stdlib `sqlite3`) that survives process
restarts — and survives Railway redeploys when `db_path` points at a mounted
volume. Backs the custom watchlist (C6) and a generic time-series **history**
table (groundwork for C5 charts/alerts), plus a key/value store.

Deliberately connect-per-call: our write volume is tiny (a few watchlist edits, a
periodic snapshot), so a fresh connection each time avoids cross-thread/stale
state with no measurable cost. WAL mode keeps reads concurrent with the
pre-cache warmer's writes. No OpenBB / heavy deps — unit-tested in CI.
"""

from __future__ import annotations

import contextlib
import json
import logging
import re
import sqlite3
import threading
from collections.abc import Collection
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from config import RETIRED_SETTING_FIELDS, get_settings

LOCAL_DATA_OWNER = "__local__"


class _Unscoped:
    """Sentinel: this read DELIBERATELY spans every tenant's rows. See `UNSCOPED`."""

    __slots__ = ()

    def __repr__(self) -> str:                        # pragma: no cover - debugging aid
        return "db.UNSCOPED"


class _ScopeRequired:
    """Sentinel: the caller said nothing about scope. See `_resolve_scope`."""

    __slots__ = ()

    def __repr__(self) -> str:                        # pragma: no cover - debugging aid
        return "<scope not declared>"


#: Pass `symbols=db.UNSCOPED` to declare a deliberate cross-tenant read of a shared log.
#: It is greppable ON PURPOSE — every use is an auditable claim that this caller is a system
#: process (the auto-tracker following every issued GO, the system map counting rows) and not a
#: surface a customer sees.
UNSCOPED = _Unscoped()

_SCOPE_REQUIRED = _ScopeRequired()

#: Scope argument type for the shared-log readers.
ScopeArg = Collection[str] | _Unscoped | _ScopeRequired | None


def _resolve_scope(symbols: ScopeArg, *, spans_system: bool, fn: str) -> list[str] | None:
    """🔴 THE CHOKEPOINT (`docs/permissions.md` §6d). Every read of a SWEEP-WRITTEN log goes
    through here, and a caller that spans the system tenant must DECLARE its scope.

    **Why this exists, and why an `owner` column is not the answer.** The sweep runs ONCE over
    the deduped union of every tenant's registry and writes ONE row set — `signal_events` has no
    `owner` column at all, and the `verdicts` rows it writes are stamped `LOCAL_DATA_OWNER`. So
    those rows span EVERYBODY's universe while belonging to nobody personally, and a read that
    merges the system tenant (correct, and necessary, or the board undercounts) re-opens the leak
    by another door. Adding `owner` cannot fix it: it would either stamp `LOCAL_DATA_OWNER` on
    every swept row — changing nothing — or duplicate rows per tenant, which is N× storage and
    breaks the one-sweep property `test_the_sweep_still_reads_the_union` protects.

    **The defect was that scoping was REMEMBERED, not ENFORCED.** `symbols=None` meant "the
    union", so the dangerous read was what you got by saying nothing. Two separate consumers
    forgot — `/history/*` (#995) and `operator_calls.pending_passes` (#997), one page apart —
    which points at the SHAPE, not the readers. Omitting the scope now RAISES rather than
    quietly returning everyone's rows, so the third omission fails a test instead of reaching a
    customer.

    Three legal answers, all explicit:
      * `symbols=<collection>` — the caller's tracked set (`services.instruments.tracked_symbols`).
      * `symbols=db.UNSCOPED`  — a deliberate cross-tenant read, by a system process.
      * nothing at all         — only when the read cannot span the system tenant anyway.

    ⚠️ An EMPTY collection means NO SWEPT ROWS and must never degrade to "everything" — a brand
    new customer with an empty registry is exactly the caller least entitled to the union. The
    readers handle empty explicitly; `symbol_scope` normalizes it.
    """
    if symbols is UNSCOPED:
        return None
    if isinstance(symbols, _ScopeRequired):
        if spans_system:
            raise ValueError(
                f"{fn}: this read spans the SYSTEM tenant's rows, which cover every tenant's "
                "registry, so it must declare a scope. Pass `symbols=` the caller's tracked set "
                "(services.instruments.tracked_symbols) for a user-facing read, or "
                "`symbols=db.UNSCOPED` for a deliberate cross-tenant one. See "
                "docs/permissions.md §6d."
            )
        return None
    return symbol_scope(symbols)

_BUSY_TIMEOUT_MS = 5000  # how long a writer waits for the WAL lock before erroring

_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    # switch_changes: one row per change on Settings > Switches (MAR-293). Values are JSON text.
    # `error` holds the class name when the setter raised. The row then holds the value read back.
    """CREATE TABLE IF NOT EXISTS switch_changes (
        id INTEGER PRIMARY KEY, ts TEXT NOT NULL, owner TEXT NOT NULL, key TEXT NOT NULL,
        old_value TEXT, new_value TEXT, error TEXT)""",
    "CREATE INDEX IF NOT EXISTS idx_switch_changes_key ON switch_changes (key, id)",
    # `owner` is part of the PRIMARY KEY, not merely a column: the registry is the list of
    # symbols a tenant tracks, and with `id` alone ('asset:symbol') two accounts adding EURUSD
    # would share ONE row — so one account's remove would delete the other's instrument, and
    # every board would show every customer's universe. See `watchlist_list` for why reading
    # ACROSS tenants is still correct for the sweep.
    """CREATE TABLE IF NOT EXISTS watchlist (
           owner TEXT NOT NULL DEFAULT '__local__',
           id TEXT NOT NULL, asset TEXT NOT NULL, symbol TEXT NOT NULL,
           label TEXT, meta TEXT, added_at TEXT NOT NULL,
           PRIMARY KEY (owner, id))""",
    """CREATE TABLE IF NOT EXISTS snapshots (
           series TEXT NOT NULL, ts TEXT NOT NULL, value TEXT NOT NULL)""",
    "CREATE INDEX IF NOT EXISTS ix_snap_series_ts ON snapshots (series, ts)",
    """CREATE TABLE IF NOT EXISTS users (
           username TEXT PRIMARY KEY, pw_hash TEXT NOT NULL,
           role TEXT NOT NULL DEFAULT 'user', disabled INTEGER NOT NULL DEFAULT 0,
           created_at TEXT NOT NULL)""",
    # Every account-state change — create, disable, enable, role change — by whom and through
    # which door (`http` = the Admin tab, `cli` = `python -m app.accounts` on the box). Written in
    # the SAME transaction as the change it records, so a change without its row cannot commit.
    # 🔒 Append-only, enforced by the database like `signal_track_events`: an audit trail the
    # application can edit is a log, not an audit trail (owner decision 2026-09-27).
    """CREATE TABLE IF NOT EXISTS account_audit (
           seq INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL,
           actor TEXT NOT NULL, action TEXT NOT NULL, target TEXT NOT NULL,
           old_role TEXT, new_role TEXT, via TEXT NOT NULL)""",
    """CREATE TRIGGER IF NOT EXISTS trg_account_audit_no_update
           BEFORE UPDATE ON account_audit
           BEGIN SELECT RAISE(ABORT, 'account_audit is append-only'); END""",
    """CREATE TRIGGER IF NOT EXISTS trg_account_audit_no_delete
           BEFORE DELETE ON account_audit
           BEGIN SELECT RAISE(ABORT, 'account_audit is append-only'); END""",
    # clearance_audit: retired table (MAR-152, owner decision 2026-11-10). No code reads or writes it.
    # It stays in the database with its append-only triggers: no destructive migration.
    """CREATE TABLE IF NOT EXISTS clearance_audit (
           seq INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL,
           actor TEXT NOT NULL, via TEXT NOT NULL,
           kind TEXT NOT NULL, target TEXT NOT NULL,
           cleared INTEGER NOT NULL, note TEXT NOT NULL)""",
    """CREATE TRIGGER IF NOT EXISTS trg_clearance_audit_no_update
           BEFORE UPDATE ON clearance_audit
           BEGIN SELECT RAISE(ABORT, 'clearance_audit is append-only'); END""",
    """CREATE TRIGGER IF NOT EXISTS trg_clearance_audit_no_delete
           BEFORE DELETE ON clearance_audit
           BEGIN SELECT RAISE(ABORT, 'clearance_audit is append-only'); END""",
    # Fundamental Signals research records. Append-only, and separate from verdict and track-record tables.
    """CREATE TABLE IF NOT EXISTS fundamental_signal_records (
           seq INTEGER PRIMARY KEY AUTOINCREMENT, sweep_id TEXT NOT NULL, first_seen_at TEXT NOT NULL,
           ticker TEXT NOT NULL, rule TEXT NOT NULL, state TEXT NOT NULL, record TEXT NOT NULL)""",
    """CREATE INDEX IF NOT EXISTS ix_fundamental_signal_ticker
           ON fundamental_signal_records (ticker, rule, seq)""",
    """CREATE TRIGGER IF NOT EXISTS trg_fundamental_signal_no_update
           BEFORE UPDATE ON fundamental_signal_records
           BEGIN SELECT RAISE(ABORT, 'fundamental_signal_records is append-only'); END""",
    """CREATE TRIGGER IF NOT EXISTS trg_fundamental_signal_no_delete
           BEFORE DELETE ON fundamental_signal_records
           BEGIN SELECT RAISE(ABORT, 'fundamental_signal_records is append-only'); END""",
    # MAR-177 stage 0: the point-in-time store. Every vendor answer that can feed a vote is written
    # here as received, with our receipt time. A backtest reads this table first. Vendor history is a
    # second input. Append-only like `fundamental_signal_records` (docs/news-fundamentals-redesign.md §4.1).
    """CREATE TABLE IF NOT EXISTS source_answers (
           seq INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT NOT NULL, kind TEXT NOT NULL,
           instrument TEXT NOT NULL, published_at TEXT, received_at TEXT NOT NULL,
           request TEXT, payload TEXT NOT NULL)""",
    """CREATE INDEX IF NOT EXISTS ix_source_answers_lookup
           ON source_answers (source, kind, instrument, received_at)""",
    """CREATE TRIGGER IF NOT EXISTS trg_source_answers_no_update
           BEFORE UPDATE ON source_answers
           BEGIN SELECT RAISE(ABORT, 'source_answers is append-only'); END""",
    """CREATE TRIGGER IF NOT EXISTS trg_source_answers_no_delete
           BEFORE DELETE ON source_answers
           BEGIN SELECT RAISE(ABORT, 'source_answers is append-only'); END""",
    """CREATE TABLE IF NOT EXISTS alerts (
           id TEXT PRIMARY KEY, owner TEXT NOT NULL,
           series TEXT NOT NULL, metric TEXT NOT NULL,
           op TEXT NOT NULL, threshold TEXT NOT NULL, label TEXT,
           enabled INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL)""",
    # `owner` = the tenant whose credential posted it (database phase 2, P0.4 / D6): the
    # global `tv_webhook_secret` writes as the operator's tenant, a per-user token scoped
    # `webhook:tradingview` as that token's account.
    """CREATE TABLE IF NOT EXISTS tv_signals (
           id INTEGER PRIMARY KEY AUTOINCREMENT, owner TEXT NOT NULL, ts TEXT NOT NULL,
           ticker TEXT, action TEXT, price TEXT, text TEXT, raw TEXT NOT NULL)""",
    # 🔴 `owner` IS IN THE PRIMARY KEY, and that is the whole of the 2026-08-20 §6c fix.
    # The old PK `(day, symbol, factor)` was GLOBAL: one row per symbol/day/factor for the
    # entire installation, so a verdict belonged to nobody and the track record could only be
    # narrowed by SYMBOL. Filtering a shared record by the caller's registry is not tenancy —
    # it retroactively handed a minutes-old account the engine's whole history the instant it
    # added a symbol (measured on the box 2026-08-20). Owner-in-PK is what makes "their own
    # record and nothing else" expressible at all.
    #
    # The sweep keeps writing ONE row set as `LOCAL_DATA_OWNER`, so the one-sweep property
    # (`test_the_sweep_still_reads_the_union`) is untouched; a tenant's own Opportunity run
    # adds a row beside it rather than overwriting it. Duplication is bounded by what people
    # actually click, never O(tenants × universe).
    """CREATE TABLE IF NOT EXISTS factor_votes (
           owner TEXT NOT NULL, day TEXT NOT NULL, symbol TEXT NOT NULL, asset TEXT,
           factor TEXT NOT NULL, vote REAL NOT NULL,
           PRIMARY KEY (owner, day, symbol, factor))""",
    # History only (MAR-249, 2026-11-21): the old executor bridge is removed. No route or
    # service writes these two tables now. The admin reset (`reset_produced_data`) still clears them.
    """CREATE TABLE IF NOT EXISTS ea_events (
           id INTEGER PRIMARY KEY AUTOINCREMENT, owner TEXT NOT NULL, ts TEXT NOT NULL,
           symbol TEXT NOT NULL, kind TEXT NOT NULL, direction TEXT,
           conviction INTEGER, note TEXT, source TEXT, ticket TEXT, detail TEXT)""",
    "CREATE INDEX IF NOT EXISTS ix_ea_events_sym ON ea_events (symbol, id)",
    """CREATE TABLE IF NOT EXISTS ea_polls (
           owner TEXT NOT NULL, symbol TEXT NOT NULL, last_ts TEXT NOT NULL,
           count INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (owner, symbol))""",
    # Entry-zone watches (Track 3): an entry plan the operator asked to be alerted on.
    # The monitor (services/entry_monitor) evaluates each against the latest price each
    # scheduler cycle and edge-triggers a status change. Research/monitoring only.
    """CREATE TABLE IF NOT EXISTS entry_watches (
           id TEXT PRIMARY KEY, owner TEXT NOT NULL,
           created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
           symbol TEXT NOT NULL, asset TEXT, direction TEXT NOT NULL,
           zone_low REAL NOT NULL, zone_high REAL NOT NULL, stop REAL, target REAL,
           target2 REAL,
           status TEXT NOT NULL DEFAULT 'waiting', last_price REAL,
           triggered_at TEXT, closed_at TEXT, note TEXT,
           seen_low REAL, seen_high REAL, seed_ts TEXT, trigger_ts TEXT,
           bars_through TEXT)""",
    # Signal log: one row per (day, symbol) verdict from the Opportunity engine.
    # Upserted on re-evaluation so only the latest read for the day is kept.
    # Powers the History → Signal Log view; separate from factor_votes (which stores
    # per-factor granularity for the track record / calibration pipeline).
    """CREATE TABLE IF NOT EXISTS verdicts (
           id INTEGER PRIMARY KEY AUTOINCREMENT,
           owner TEXT NOT NULL, ts TEXT NOT NULL, day TEXT NOT NULL,
           symbol TEXT NOT NULL, asset TEXT,
           decision TEXT NOT NULL, direction TEXT,
           score REAL, conviction INTEGER, confidence TEXT,
           UNIQUE (owner, day, symbol))""",
    # 🔴 THE OPERATOR'S OWN CALL — the other half of the workflow, invisible until 2026-08-03.
    # `verdicts` above stores what the SYSTEM concluded. The operator's actual use is "the
    # system hands me a view on my selected symbols, then I add mine" — and that second half
    # was never recorded anywhere, so the one question that matters for this product ("does
    # the system's read HELP me?") was unanswerable in principle, not just unmeasured.
    #
    # One row per (owner, day, symbol), upserted like the verdict it sits beside, carrying the
    # system's read AT THE TIME so agreement can be scored later without re-deriving a verdict
    # that has since changed. ⚠️ READ-ONLY TO THE ENGINE: nothing in the signal path may ever
    # consume this table. A verdict that learns from the operator's overlay is a feedback loop
    # scoring itself on its own influence.
    """CREATE TABLE IF NOT EXISTS operator_calls (
           id INTEGER PRIMARY KEY AUTOINCREMENT,
           owner TEXT NOT NULL, ts TEXT NOT NULL, day TEXT NOT NULL,
           symbol TEXT NOT NULL, asset TEXT,
           direction TEXT NOT NULL, conviction INTEGER, note TEXT,
           system_decision TEXT, system_direction TEXT, system_score REAL,
           UNIQUE (owner, day, symbol))""",
    "CREATE INDEX IF NOT EXISTS ix_operator_calls_sym ON operator_calls (symbol, ts)",
    # Per-account usage counters — the accounting behind `services/metering.py`.
    # One row per (owner, capability, window), so a window's count is a single indexed read and
    # the increment is one UPSERT. `window_start` is the window's OPENING instant, which makes
    # both "the current window" and "prune everything before X" plain string comparisons.
    # ⚠️ The PRIMARY KEY carries `owner`: a shared row would let one tenant's spend refuse
    # another's request, which is the metering equivalent of the slice-1 registry defect.
    """CREATE TABLE IF NOT EXISTS usage_counters (
           owner TEXT NOT NULL, capability TEXT NOT NULL, window_start TEXT NOT NULL,
           used INTEGER NOT NULL DEFAULT 0, updated_at TEXT NOT NULL,
           PRIMARY KEY (owner, capability, window_start)) WITHOUT ROWID""",
    # Per-charge quota ATTRIBUTION ledger (2026-08-18). `usage_counters` above is an aggregate
    # keyed (owner, capability, window) — it answers "how much is left" and CANNOT answer "what
    # spent it", which is the question that came up the moment a tenant showed up at 10/10 with
    # a 4-symbol registry. One append-only row per charge, so the two are consistent by
    # construction rather than by a second counter to keep in step.
    #
    # `cost` is SIGNED: a refund appends a NEGATIVE row rather than deleting or flagging the
    # original. A charge that bought nothing must stay visible — "we charged and gave it back"
    # is a different fact from "we never charged", and only the signed ledger can tell them
    # apart after the event.
    #
    # `feature` is the ROUTE TEMPLATE (`/ibvp/{symbol}`), derived from the request rather than
    # typed at the call site: nothing to mislabel, nothing to keep in sync, and the cardinality
    # stays bounded (a per-symbol label would grow a row group per instrument).
    """CREATE TABLE IF NOT EXISTS usage_events (
           id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, day TEXT NOT NULL,
           owner TEXT NOT NULL, capability TEXT NOT NULL, feature TEXT NOT NULL,
           cost INTEGER NOT NULL, window_start TEXT NOT NULL)""",
    # Safe in `_SCHEMA`: every column here is in the CREATE TABLE above, NOT added by a later
    # ALTER — which is the distinction that took the box down on 2026-08-18 (#1054).
    "CREATE INDEX IF NOT EXISTS ix_usage_events_owner ON usage_events (owner, window_start)",
    "CREATE INDEX IF NOT EXISTS ix_usage_events_window ON usage_events (window_start, id)",
    # Approval ledger: the single append-only record every approval path writes to
    # (entry-watch creation, …). One row per approval, stamped with the
    # moment it was approved. Signal-only — records a decision, never places an order.
    """CREATE TABLE IF NOT EXISTS approval_ledger (
           id INTEGER PRIMARY KEY AUTOINCREMENT, owner TEXT NOT NULL,
           approved_at TEXT NOT NULL,
           kind TEXT NOT NULL, symbol TEXT NOT NULL, direction TEXT,
           conviction INTEGER, source TEXT, note TEXT)""",
    # Signal events: the append-only "issued at" log. One row EVERY time a symbol newly
    # fires a signal (edge-triggered GO / swing), stamped with the exact moment. Unlike the
    # `verdicts` table (one collapsed row per day×symbol), this keeps every issue so no
    # signal is ever missed — the record you verify against the chart and time notifications
    # / trades from. `detail` is a JSON snapshot of the entry plan at issue time. Signal-only.
    """CREATE TABLE IF NOT EXISTS signal_events (
           id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, day TEXT NOT NULL,
           symbol TEXT NOT NULL, asset TEXT, kind TEXT NOT NULL DEFAULT 'go',
           decision TEXT, direction TEXT, score REAL, conviction INTEGER,
           confidence TEXT, notified INTEGER NOT NULL DEFAULT 0, detail TEXT)""",
    "CREATE INDEX IF NOT EXISTS ix_signal_events_sym ON signal_events (symbol, id)",
    # User-defined alerts (feature-gap #1): the operator asks to be pinged on a symbol event.
    # `kind` = 'price' (crosses a level) | 'factor' (a decision factor's contribution crosses a
    # level) | 'verdict' (the Opportunity decision changes). Edge-triggered by services/price_alerts
    # each scheduler cycle. `armed` is the edge state for numeric kinds (1 = ready to fire, 0 = the
    # condition currently holds); `repeat`=0 auto-disables after the first fire, =1 re-arms when the
    # condition clears. `param` holds the factor name (factor) or target decision (verdict);
    # `last_state` holds the last observed categorical value (verdict). Monitoring only — never an order.
    """CREATE TABLE IF NOT EXISTS price_alerts (
           id TEXT PRIMARY KEY, owner TEXT NOT NULL,
           created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
           symbol TEXT NOT NULL, asset TEXT,
           op TEXT NOT NULL, threshold REAL NOT NULL, label TEXT,
           repeat INTEGER NOT NULL DEFAULT 0, enabled INTEGER NOT NULL DEFAULT 1,
           armed INTEGER NOT NULL DEFAULT 1, last_price REAL,
           last_fired_at TEXT, fire_count INTEGER NOT NULL DEFAULT 0,
           kind TEXT NOT NULL DEFAULT 'price', param TEXT, last_state TEXT)""",
    "CREATE INDEX IF NOT EXISTS ix_price_alerts_enabled ON price_alerts (enabled, id)",
    # Trade-outcome ledger (Phase 0 of the learning layer): one append-only, labeled row per
    # CLOSED trade, unified across every execution surface — entry_watches (FX/futures/equity),
    # freqtrade dry-run (crypto), and old executor rows. This is the training-data foundation the
    # meta-labeler learns from; it is DECOUPLED from live decisioning (nothing reads it to
    # produce a verdict). `barrier` is the triple-barrier outcome (target/target2/stop/timeout/
    # invalidated); `pnl_pct` is the signed return in the trade's direction (fraction, NULL if
    # the setup never filled). `(source, ref)` is unique so re-syncs are idempotent.
    """CREATE TABLE IF NOT EXISTS trade_outcomes (
           id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL,
           source TEXT NOT NULL, ref TEXT NOT NULL,
           symbol TEXT NOT NULL, asset TEXT, direction TEXT,
           entry_price REAL, exit_price REAL, stop REAL, target REAL,
           barrier TEXT, pnl_pct REAL, entry_ts TEXT, exit_ts TEXT, detail TEXT,
           UNIQUE (source, ref))""",
    "CREATE INDEX IF NOT EXISTS ix_trade_outcomes_asset ON trade_outcomes (asset, id)",
    "CREATE INDEX IF NOT EXISTS ix_trade_outcomes_sym ON trade_outcomes (symbol, id)",
    # Meta-labeler models (learning-layer Phase 1). One trained model per (asset, label-kind),
    # upserted on retrain. `model` is the full JSON train result (coef/intercept/feature order/
    # CV metrics) — the model is plain coefficients, so no pickle. Advisory-only + default-OFF at
    # inference; a row here never changes a live verdict unless the operator opts in.
    """CREATE TABLE IF NOT EXISTS meta_models (
           asset TEXT NOT NULL, kind TEXT NOT NULL, created_at TEXT NOT NULL,
           n INTEGER, auc REAL, model TEXT NOT NULL,
           PRIMARY KEY (asset, kind))""",
    # Signal-fleet run log: the Overseer's append-only audit trail. One row per orchestrator
    # run — the verdict summary at the top level for cheap filtering, plus `detail` = the full
    # JSON run (trace, held proposals, overseer). Advisory: recording a run places no order and
    # changes no verdict. Separate table so it never pollutes `signal_events` (issued GOs).
    """CREATE TABLE IF NOT EXISTS fleet_runs (
           id INTEGER PRIMARY KEY AUTOINCREMENT, owner TEXT NOT NULL,
           ts TEXT NOT NULL, day TEXT NOT NULL,
           symbol TEXT NOT NULL, asset TEXT, decision TEXT, direction TEXT, score REAL,
           actions INTEGER NOT NULL DEFAULT 0, proposals INTEGER NOT NULL DEFAULT 0,
           breaches INTEGER NOT NULL DEFAULT 0, detail TEXT)""",
    "CREATE INDEX IF NOT EXISTS ix_fleet_runs_sym ON fleet_runs (symbol, id)",
    # 🔴 PER-USER API TOKENS — multi-tenancy correctness, not convenience.
    #
    # Before this, ONE global `AUTH_TOKEN` served every programmatic client, so `current_user`
    # returned the literal sentinel `"token"` for all of them. That is a tenant, and it produced
    # two distinct failures:
    #   1. The operator's OWN writes split in half — an MCP/API write landed on tenant `token`
    #      while the same person's browser wrote as `admin`, so their record was invisible from
    #      the UI that was supposed to show it.
    #   2. With more than one account holding API access, every one of them would share the
    #      single `token` tenant — a genuine cross-customer data leak, which `docs/vision.md` §8
    #      names as the class of bug that multi-tenancy becoming a correctness property is about.
    #
    # A token here belongs to exactly one account, so a Bearer request resolves to a REAL
    # username and lands in that person's tenant. The secret is never stored: `token_hash` is
    # SHA-256 of the whole token (safe here, unlike a password, because the secret is 32 bytes
    # of `secrets.token_urlsafe` entropy — there is nothing to brute-force). `prefix` is the
    # public, indexed lookup key so verification is one row read plus one constant-time compare.
    #
    # `revoked_at` rather than DELETE: a revoked token must stay auditable — "this key existed,
    # was used until here, and was turned off" is part of the record.
    # `scopes` is a comma-separated allow-list ("read,write,mcp"). NULL means a token minted
    # BEFORE scopes existed and is treated as FULL — narrowing an already-issued key would break
    # a working integration on upgrade, which is a worse failure than a legacy key keeping the
    # power it was granted. New keys always carry an explicit set.
    """CREATE TABLE IF NOT EXISTS api_tokens (
           prefix TEXT PRIMARY KEY,
           username TEXT NOT NULL,
           name TEXT,
           token_hash TEXT NOT NULL,
           created_at TEXT NOT NULL,
           last_used_at TEXT,
           revoked_at TEXT,
           scopes TEXT)""",
    "CREATE INDEX IF NOT EXISTS ix_api_tokens_user ON api_tokens (username, prefix)",
    # Outcome tracker (docs/vision.md §5) — the spine of the track record. TWO rows per issued
    # GO (one per fill model: `zone` = price must reach the published entry zone, `signal` =
    # filled at the issue price), opened automatically by `services/signal_tracker` and walked
    # to a barrier by the SAME state machine the operator's entry watches use. Deliberately NOT
    # `entry_watches`: an auto-track is not a decision the operator made, must never appear in
    # their watch list, and must stay separable from real trades in every downstream read
    # (terminal rows land in `trade_outcomes` with source='auto_signal').
    #
    # This table is DERIVED, mutable state — it is rebuildable from `signal_track_events`, which
    # is the authority. `bars_seen` counts distinct dates on which a price was actually observed
    # (a trading-bar counter, so weekends/provider gaps can't age a position that had no chance
    # to move). Nothing here ever feeds a verdict — enforced by test.
    """CREATE TABLE IF NOT EXISTS signal_tracks (
           id TEXT PRIMARY KEY,
           signal_event_id INTEGER, fill_model TEXT NOT NULL,
           symbol TEXT NOT NULL, asset TEXT, direction TEXT NOT NULL,
           zone_low REAL, zone_high REAL,
           stop REAL, original_stop REAL, target REAL, target2 REAL,
           status TEXT NOT NULL DEFAULT 'waiting',
           entry_price REAL, exit_price REAL, last_price REAL,
           breakeven INTEGER NOT NULL DEFAULT 0,
           bars_seen INTEGER NOT NULL DEFAULT 0, last_seen_day TEXT,
           score REAL, conviction INTEGER, confidence TEXT,
           issued_at TEXT, signal_price REAL, opened_at TEXT NOT NULL,
           triggered_at TEXT, trigger_ts TEXT, closed_at TEXT, bars_through TEXT,
           UNIQUE (signal_event_id, fill_model))""",
    "CREATE INDEX IF NOT EXISTS ix_signal_tracks_status ON signal_tracks (status, id)",
    "CREATE INDEX IF NOT EXISTS ix_signal_tracks_sym ON signal_tracks (symbol, id)",
    # 🔒 THE TAMPER-EVIDENT LEDGER. Append-only, hash-chained (`tracker/chain.py`): every row's
    # hash covers its own content AND the previous row's hash, so editing history or removing a
    # row from the middle breaks every hash after it and `verify()` names the first break.
    # There is deliberately NO update path — writes are INSERT only.
    #
    # This is a PRODUCT requirement, not internal hygiene: what is sold is the record
    # (docs/vision.md §3), and a ledger anyone could have edited after the fact is worth nothing
    # the moment a customer asks. It must exist from the first tracked signal — retrofitting it
    # means the earliest months are exactly the ones that cannot be proven.
    """CREATE TABLE IF NOT EXISTS signal_track_events (
           seq INTEGER PRIMARY KEY AUTOINCREMENT,
           ts TEXT NOT NULL, track_id TEXT NOT NULL, kind TEXT NOT NULL,
           body TEXT NOT NULL, prev_hash TEXT NOT NULL, hash TEXT NOT NULL)""",
    "CREATE INDEX IF NOT EXISTS ix_track_events_track ON signal_track_events (track_id, seq)",
    # 🔒 APPEND-ONLY IS ENFORCED BY THE DATABASE, not by the absence of an UPDATE in our code.
    # The chain DETECTS an edit after the fact; these triggers REFUSE one at the moment it is
    # attempted — by a future code path, a reset, or a hand-typed statement in a shell. Someone
    # with raw write access can still drop a trigger; that is what the chain is for. Together:
    # an accidental edit cannot happen, and a deliberate one cannot hide.
    """CREATE TRIGGER IF NOT EXISTS trg_track_events_no_update
           BEFORE UPDATE ON signal_track_events
           BEGIN SELECT RAISE(ABORT, 'signal_track_events is append-only'); END""",
    """CREATE TRIGGER IF NOT EXISTS trg_track_events_no_delete
           BEFORE DELETE ON signal_track_events
           BEGIN SELECT RAISE(ABORT, 'signal_track_events is append-only'); END""",
    # Every issued GO the tracker did NOT open a position for, with the reason. Without this, a
    # GO with no usable plan, a standing GO re-stamped at the day rollover, or a GO the tracker
    # missed (down past the issue window) left no trace in the record at all — so "every GO is
    # followed" (docs/vision.md §5) could not be checked, only asserted. Each row is also a
    # `not_tracked` event in the chain; this table is the idempotency key for writing it once.
    """CREATE TABLE IF NOT EXISTS signal_track_skips (
           signal_event_id INTEGER PRIMARY KEY, symbol TEXT NOT NULL,
           direction TEXT, reason TEXT NOT NULL, issued_at TEXT,
           recorded_at TEXT NOT NULL)""",
    """CREATE TRIGGER IF NOT EXISTS trg_track_skips_no_update
           BEFORE UPDATE ON signal_track_skips
           BEGIN SELECT RAISE(ABORT, 'signal_track_skips is append-only'); END""",
    """CREATE TRIGGER IF NOT EXISTS trg_track_skips_no_delete
           BEFORE DELETE ON signal_track_skips
           BEGIN SELECT RAISE(ABORT, 'signal_track_skips is append-only'); END""",
    # Jaly — the per-account assistant PIN lock (4-digit, hashed) + brute-force state.
    # One row per account; `pin_hash` NULL means no PIN set yet. `unlocked_until`/`locked_until`
    # are epoch seconds. Independent per account: admin and test each own their row.
    """CREATE TABLE IF NOT EXISTS assistant_pins (
           username TEXT PRIMARY KEY, pin_hash TEXT,
           fail_count INTEGER NOT NULL DEFAULT 0,
           locked_until INTEGER NOT NULL DEFAULT 0,
           unlocked_until INTEGER NOT NULL DEFAULT 0,
           created_at TEXT NOT NULL, updated_at TEXT NOT NULL)""",
    # Jaly — server-side per-account conversation history (follows the operator across devices).
    """CREATE TABLE IF NOT EXISTS jaly_messages (
           id INTEGER PRIMARY KEY AUTOINCREMENT, username TEXT NOT NULL,
           role TEXT NOT NULL, content TEXT NOT NULL, meta TEXT, created_at TEXT NOT NULL)""",
    "CREATE INDEX IF NOT EXISTS ix_jaly_messages_user ON jaly_messages (username, id)",
    # LLM usage/cost ledger — one append-only row per LLM call (best-effort; recording never
    # blocks or sinks the call). `feature` is the consumer (news_pulse/narrative/vision/
    # assistant/debate/master_analyst/…); tokens are prompt/completion; `cost_usd` is the
    # per-model estimate (NULL when the model isn't in the price map — tokens still tracked).
    # Powers the Agents tab cost meters.
    # `owner` is NULLABLE ON PURPOSE and NULL is a real answer, not missing data: an LLM call
    # made by a background job (the sweep, the pre-cache warmer) or over MCP stdio has no
    # request behind it, so nobody's tenant caused it. `current_owner()`'s docstring makes the
    # same point — "nobody asked" and "the operator asked" are different facts, and one must
    # never be quietly turned into the other. Rows written before this column existed are also
    # NULL, so a per-tenant total legitimately starts at the migration rather than at zero.
    """CREATE TABLE IF NOT EXISTS llm_usage (
           id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, day TEXT NOT NULL,
           feature TEXT NOT NULL, provider TEXT, model TEXT,
           prompt_tokens INTEGER NOT NULL DEFAULT 0,
           completion_tokens INTEGER NOT NULL DEFAULT 0,
           cost_usd REAL, owner TEXT)""",
    "CREATE INDEX IF NOT EXISTS ix_llm_usage_feature ON llm_usage (feature, id)",
    "CREATE INDEX IF NOT EXISTS ix_llm_usage_day ON llm_usage (day, id)",
    # 🔴 NO INDEX ON `owner` HERE. `_SCHEMA` runs BEFORE the ALTER-TABLE migrations below, so an
    # index over a MIGRATED column references a column that does not exist yet on an existing
    # database — `no such column: owner` — and because the whole batch is one transaction, that
    # rolls back every migration and `init_db` then raises on every connection. It took the box
    # down on 2026-08-18. Every other migrated-column index in this file is created AFTER its
    # ALTER (see the `owner` block in `init_db`); this one is too.
    # NQ/MNQ research simulation runs (`services/futures_sim.py`). Simulation only: no row here is
    # an order, a fill or an approval. A run row is the IMMUTABLE canonical input (hashed by the
    # server); its lifecycle is the append-only event table below. `(owner, idempotency_key)` is
    # unique, so a retry finds its run instead of creating a second one.
    """CREATE TABLE IF NOT EXISTS futures_sim_runs (
           owner TEXT NOT NULL, run_id TEXT NOT NULL, idempotency_key TEXT NOT NULL,
           kind TEXT NOT NULL, input_sha256 TEXT NOT NULL, dataset_sha256 TEXT NOT NULL, input TEXT NOT NULL,
           created_at TEXT NOT NULL,
           PRIMARY KEY (owner, run_id), UNIQUE (owner, idempotency_key))""",
    "CREATE INDEX IF NOT EXISTS ix_futures_sim_runs_owner ON futures_sim_runs (owner, created_at)",
    """CREATE TRIGGER IF NOT EXISTS trg_futures_sim_runs_no_update
           BEFORE UPDATE ON futures_sim_runs
           BEGIN SELECT RAISE(ABORT, 'futures_sim_runs is immutable'); END""",
    """CREATE TRIGGER IF NOT EXISTS trg_futures_sim_runs_no_delete
           BEFORE DELETE ON futures_sim_runs
           BEGIN SELECT RAISE(ABORT, 'futures_sim_runs is immutable'); END""",
    # One row per lifecycle step: `running` (with its lease) → `charged` (the one quota unit, at most
    # once per run) → `completed` | `failed`; `quota_refused` ends an attempt without ending the run;
    # `interrupted` is written when a retry finds an expired lease and starts the next attempt. A run
    # has at most ONE terminal event (the partial unique index); the `completed` body holds the result.
    """CREATE TABLE IF NOT EXISTS futures_sim_events (
           seq INTEGER PRIMARY KEY AUTOINCREMENT, owner TEXT NOT NULL, run_id TEXT NOT NULL,
           attempt INTEGER NOT NULL, status TEXT NOT NULL, body TEXT NOT NULL,
           created_at TEXT NOT NULL,
           UNIQUE (owner, run_id, attempt, status))""",
    "CREATE INDEX IF NOT EXISTS ix_futures_sim_events_run ON futures_sim_events (owner, run_id, seq)",
    """CREATE UNIQUE INDEX IF NOT EXISTS ux_futures_sim_events_terminal
           ON futures_sim_events (owner, run_id) WHERE status IN ('completed', 'failed')""",
    """CREATE UNIQUE INDEX IF NOT EXISTS ux_futures_sim_events_charged
           ON futures_sim_events (owner, run_id) WHERE status = 'charged'""",
    """CREATE TRIGGER IF NOT EXISTS trg_futures_sim_events_no_update
           BEFORE UPDATE ON futures_sim_events
           BEGIN SELECT RAISE(ABORT, 'futures_sim_events is append-only'); END""",
    """CREATE TRIGGER IF NOT EXISTS trg_futures_sim_events_no_delete
           BEFORE DELETE ON futures_sim_events
           BEGIN SELECT RAISE(ABORT, 'futures_sim_events is append-only'); END""",
    # Owner research Gate A (`services/strategy_studio.py`). A snapshot is the IMMUTABLE, content-
    # hashed record of what one explicit owner action admitted or refused from local system data.
    # `(owner, idempotency_key)` is unique, so a retry finds its snapshot instead of making another.
    """CREATE TABLE IF NOT EXISTS research_snapshots (
           owner TEXT NOT NULL, snapshot_id TEXT NOT NULL, idempotency_key TEXT NOT NULL,
           request_sha256 TEXT NOT NULL, content_sha256 TEXT NOT NULL, status TEXT NOT NULL,
           root TEXT NOT NULL, source_id TEXT NOT NULL, summary TEXT NOT NULL, content TEXT NOT NULL,
           created_at TEXT NOT NULL,
           PRIMARY KEY (owner, snapshot_id), UNIQUE (owner, idempotency_key))""",
    "CREATE INDEX IF NOT EXISTS ix_research_snapshots_owner ON research_snapshots (owner, created_at)",
    """CREATE TRIGGER IF NOT EXISTS trg_research_snapshots_no_update
           BEFORE UPDATE ON research_snapshots
           BEGIN SELECT RAISE(ABORT, 'research_snapshots is immutable'); END""",
    """CREATE TRIGGER IF NOT EXISTS trg_research_snapshots_no_delete
           BEFORE DELETE ON research_snapshots
           BEGIN SELECT RAISE(ABORT, 'research_snapshots is immutable'); END""",
    # Which snapshot, strategy and costs a Time Machine run in `futures_sim_runs` was built from. A
    # binding, not a second run ledger: the run, its lifecycle and its result stay in futures_sim_*.
    """CREATE TABLE IF NOT EXISTS research_run_links (
           owner TEXT NOT NULL, run_id TEXT NOT NULL, snapshot_id TEXT NOT NULL,
           binding TEXT NOT NULL, created_at TEXT NOT NULL,
           PRIMARY KEY (owner, run_id))""",
    "CREATE INDEX IF NOT EXISTS ix_research_run_links_owner ON research_run_links (owner, created_at)",
    """CREATE TRIGGER IF NOT EXISTS trg_research_run_links_no_update
           BEFORE UPDATE ON research_run_links
           BEGIN SELECT RAISE(ABORT, 'research_run_links is immutable'); END""",
    """CREATE TRIGGER IF NOT EXISTS trg_research_run_links_no_delete
           BEFORE DELETE ON research_run_links
           BEGIN SELECT RAISE(ABORT, 'research_run_links is immutable'); END""",
    # MAR-279 slice 2: the owner's one decision on a Studio run (Method Lab `add` or `reject`). An
    # `add` names the tape version it froze. One row per run, never changed.
    """CREATE TABLE IF NOT EXISTS strategy_run_decisions (
           owner TEXT NOT NULL, run_id TEXT NOT NULL, decision TEXT NOT NULL, note TEXT NOT NULL,
           version_id TEXT, created_at TEXT NOT NULL,
           PRIMARY KEY (owner, run_id))""",
    """CREATE TRIGGER IF NOT EXISTS trg_strategy_run_decisions_no_update
           BEFORE UPDATE ON strategy_run_decisions
           BEGIN SELECT RAISE(ABORT, 'strategy_run_decisions is immutable'); END""",
    """CREATE TRIGGER IF NOT EXISTS trg_strategy_run_decisions_no_delete
           BEFORE DELETE ON strategy_run_decisions
           BEGIN SELECT RAISE(ABORT, 'strategy_run_decisions is immutable'); END""",
    # MAR-279 slice 2: a checked AI draft of a method (`services/method_extract.py`). Never changed.
    """CREATE TABLE IF NOT EXISTS strategy_drafts (
           owner TEXT NOT NULL, draft_id TEXT NOT NULL, content TEXT NOT NULL, created_at TEXT NOT NULL,
           PRIMARY KEY (owner, draft_id))""",
    "CREATE INDEX IF NOT EXISTS ix_strategy_drafts_owner ON strategy_drafts (owner, created_at)",
    """CREATE TRIGGER IF NOT EXISTS trg_strategy_drafts_no_update
           BEFORE UPDATE ON strategy_drafts
           BEGIN SELECT RAISE(ABORT, 'strategy_drafts is immutable'); END""",
    """CREATE TRIGGER IF NOT EXISTS trg_strategy_drafts_no_delete
           BEFORE DELETE ON strategy_drafts
           BEGIN SELECT RAISE(ABORT, 'strategy_drafts is immutable'); END""",
    # Gate B, slice B1 (`services/strategy_versions.py`): a FROZEN parameter set of a registered
    # strategy code version. Immutable. One row per distinct content of an owner; the same content
    # again finds its row. `set_number` counts the sets of one strategy code version, from 1.
    """CREATE TABLE IF NOT EXISTS strategy_versions (
           owner TEXT NOT NULL, version_id TEXT NOT NULL, strategy_id TEXT NOT NULL,
           code_version TEXT NOT NULL, set_number INTEGER NOT NULL, content_sha256 TEXT NOT NULL,
           content TEXT NOT NULL, provenance TEXT NOT NULL, created_at TEXT NOT NULL,
           PRIMARY KEY (owner, version_id), UNIQUE (owner, content_sha256),
           UNIQUE (owner, strategy_id, code_version, set_number))""",
    "CREATE INDEX IF NOT EXISTS ix_strategy_versions_owner ON strategy_versions (owner, created_at)",
    """CREATE TRIGGER IF NOT EXISTS trg_strategy_versions_no_update
           BEFORE UPDATE ON strategy_versions
           BEGIN SELECT RAISE(ABORT, 'strategy_versions is immutable'); END""",
    """CREATE TRIGGER IF NOT EXISTS trg_strategy_versions_no_delete
           BEFORE DELETE ON strategy_versions
           BEGIN SELECT RAISE(ABORT, 'strategy_versions is immutable'); END""",
    # Gate B, slice B2 (`services/symbol_sets.py`): a named, immutable list of instrument roots with
    # exclusions. The same content again finds its row. `set_number` counts the sets of one name.
    """CREATE TABLE IF NOT EXISTS symbol_sets (
           owner TEXT NOT NULL, set_id TEXT NOT NULL, name TEXT NOT NULL, set_number INTEGER NOT NULL,
           content_sha256 TEXT NOT NULL, content TEXT NOT NULL, created_at TEXT NOT NULL,
           PRIMARY KEY (owner, set_id), UNIQUE (owner, content_sha256), UNIQUE (owner, name, set_number))""",
    "CREATE INDEX IF NOT EXISTS ix_symbol_sets_owner ON symbol_sets (owner, created_at)",
    """CREATE TRIGGER IF NOT EXISTS trg_symbol_sets_no_update
           BEFORE UPDATE ON symbol_sets
           BEGIN SELECT RAISE(ABORT, 'symbol_sets is immutable'); END""",
    """CREATE TRIGGER IF NOT EXISTS trg_symbol_sets_no_delete
           BEFORE DELETE ON symbol_sets
           BEGIN SELECT RAISE(ABORT, 'symbol_sets is immutable'); END""",
    # Which symbol set a frozen version uses. Append-only: a new assignment is a new `seq`, and the
    # newest one is current. An earlier assignment never changes.
    """CREATE TABLE IF NOT EXISTS version_symbol_sets (
           owner TEXT NOT NULL, version_id TEXT NOT NULL, seq INTEGER NOT NULL, set_id TEXT NOT NULL,
           set_content_sha256 TEXT NOT NULL, created_at TEXT NOT NULL,
           PRIMARY KEY (owner, version_id, seq))""",
    """CREATE TRIGGER IF NOT EXISTS trg_version_symbol_sets_no_update
           BEFORE UPDATE ON version_symbol_sets
           BEGIN SELECT RAISE(ABORT, 'version_symbol_sets is immutable'); END""",
    """CREATE TRIGGER IF NOT EXISTS trg_version_symbol_sets_no_delete
           BEFORE DELETE ON version_symbol_sets
           BEGIN SELECT RAISE(ABORT, 'version_symbol_sets is immutable'); END""",
    # MAR-18 task 1 (`services/strategy_sources.py`): a private source package for strategy intake.
    # A package, each ordered original in it and its seal are immutable rows. The original's bytes
    # are a file named by its SHA-256 beside this database. A seal is a row of its own, so no row
    # ever changes.
    """CREATE TABLE IF NOT EXISTS strategy_source_packages (
           owner TEXT NOT NULL, source_id TEXT NOT NULL, idempotency_key TEXT NOT NULL, name TEXT NOT NULL,
           created_at TEXT NOT NULL,
           PRIMARY KEY (owner, source_id), UNIQUE (owner, idempotency_key))""",
    "CREATE INDEX IF NOT EXISTS ix_strategy_source_packages_owner ON strategy_source_packages (owner, created_at)",
    """CREATE TABLE IF NOT EXISTS strategy_source_items (
           owner TEXT NOT NULL, source_id TEXT NOT NULL, position INTEGER NOT NULL, kind TEXT NOT NULL,
           media_type TEXT NOT NULL, filename TEXT NOT NULL, size_bytes INTEGER NOT NULL, sha256 TEXT NOT NULL,
           created_at TEXT NOT NULL,
           PRIMARY KEY (owner, source_id, position))""",
    "CREATE INDEX IF NOT EXISTS ix_strategy_source_items_sha ON strategy_source_items (owner, sha256)",
    """CREATE TABLE IF NOT EXISTS strategy_source_seals (
           owner TEXT NOT NULL, source_id TEXT NOT NULL, content_sha256 TEXT NOT NULL,
           item_count INTEGER NOT NULL, total_bytes INTEGER NOT NULL, created_at TEXT NOT NULL,
           PRIMARY KEY (owner, source_id))""",
    *(f"""CREATE TRIGGER IF NOT EXISTS trg_{t}_no_{op.lower()}
           BEFORE {op} ON {t}
           BEGIN SELECT RAISE(ABORT, '{t} is immutable'); END"""
      for t in ("strategy_source_packages", "strategy_source_items", "strategy_source_seals")
      for op in ("UPDATE", "DELETE")),
    # MAR-298: one nightly scorecard snapshot row for each run and symbol. Insert only.
    """CREATE TABLE IF NOT EXISTS market_scorecards (
           run_at TEXT NOT NULL, symbol TEXT NOT NULL, horizon_days INTEGER NOT NULL,
           ok INTEGER NOT NULL, payload TEXT NOT NULL,
           PRIMARY KEY (run_at, symbol))""",
)


# Schema creation + migrations run ONCE per DB file, not on every connection. `_db()` is a
# hot path (the entry-monitor scheduler opens a connection each cycle), and replaying the full
# CREATE-IF-NOT-EXISTS batch + PRAGMA table_info migrations per query was pure overhead. A
# path-keyed guard under a lock makes the first connection to a given DB pay the setup cost and
# every later one just connect+query. Keyed on path (not a bare bool) so per-test tmp DBs and a
# db_path change each initialize correctly.
#: The schema version of `terminal.db` (MAR-192). Bump it with every table, column or index change.
DB_SCHEMA_VERSION = 3

_INIT_LOCK = threading.Lock()
_INITIALIZED: set[str] = set()


def init_db(path: Path) -> None:
    """Create the schema and apply column migrations for the SQLite file at `path`.
    Idempotent (all statements are CREATE/ALTER-IF-NOT-PRESENT), so it's safe to call
    repeatedly — the `_ensure_init` guard just avoids doing so on every connection."""
    conn = sqlite3.connect(str(path), check_same_thread=False)
    try:
        conn.execute("PRAGMA journal_mode=WAL")  # persisted in the file header — set once
        conn.execute(f"PRAGMA busy_timeout={_BUSY_TIMEOUT_MS}")  # wait for the writer lock
        # Wrap ALL schema + migration work in one explicit transaction so it is genuinely
        # atomic. SQLite DDL is transactional, but Python's legacy isolation mode only opens
        # a transaction before the first DML — so a bare RENAME/CREATE (e.g. the verdicts
        # rebuild) autocommits immediately. A crash mid-rebuild would then strand the real
        # rows in `verdicts_legacy_owner` with an empty `verdicts`, and the idempotent re-run
        # would skip the rebuild → silent data loss. BEGIN closes that window: on any error we
        # roll the whole migration back and the DB is left exactly as it was.
        # IMMEDIATE takes the write lock now, and the busy timeout above waits for it. A deferred
        # BEGIN reads first and writes later. In WAL mode that later write fails at once with
        # "database is locked" when another writer commits in between. The box hit this on 2026-11-05.
        conn.execute("BEGIN IMMEDIATE")
        for stmt in _SCHEMA:
            conn.execute(stmt)
        cols = {r[1] for r in conn.execute("PRAGMA table_info(watchlist)").fetchall()}
        if "meta" not in cols:
            conn.execute("ALTER TABLE watchlist ADD COLUMN meta TEXT")
        lu_cols = {r[1] for r in conn.execute("PRAGMA table_info(llm_usage)").fetchall()}
        if lu_cols and "owner" not in lu_cols:  # per-tenant LLM spend (2026-08-18)
            conn.execute("ALTER TABLE llm_usage ADD COLUMN owner TEXT")
        ew_cols = {r[1] for r in conn.execute("PRAGMA table_info(entry_watches)").fetchall()}
        if ew_cols and "closed_at" not in ew_cols:  # migrate existing DBs
            conn.execute("ALTER TABLE entry_watches ADD COLUMN closed_at TEXT")
        if ew_cols and "seen_low" not in ew_cols:    # forward-only detection baseline
            conn.execute("ALTER TABLE entry_watches ADD COLUMN seen_low REAL")
            conn.execute("ALTER TABLE entry_watches ADD COLUMN seen_high REAL")
        if ew_cols and "seed_ts" not in ew_cols:      # feed-frame forward-only reference
            conn.execute("ALTER TABLE entry_watches ADD COLUMN seed_ts TEXT")
        if ew_cols and "trigger_ts" not in ew_cols:   # feed-frame POST-trigger reference (target/stop)
            conn.execute("ALTER TABLE entry_watches ADD COLUMN trigger_ts TEXT")
        if ew_cols and "target2" not in ew_cols:      # second (full) target for the T1-partial lifecycle
            conn.execute("ALTER TABLE entry_watches ADD COLUMN target2 REAL")
        if ew_cols and "bars_through" not in ew_cols:  # bar cursor: replay each bar once, in order
            conn.execute("ALTER TABLE entry_watches ADD COLUMN bars_through TEXT")
        st_cols = {r[1] for r in conn.execute("PRAGMA table_info(signal_tracks)").fetchall()}
        if st_cols and "bars_through" not in st_cols:  # the tracker's bar cursor (2026-09-26)
            conn.execute("ALTER TABLE signal_tracks ADD COLUMN bars_through TEXT")
        pa_cols = {r[1] for r in conn.execute("PRAGMA table_info(price_alerts)").fetchall()}
        if pa_cols and "kind" not in pa_cols:          # generalize price alerts → verdict/factor kinds
            conn.execute("ALTER TABLE price_alerts ADD COLUMN kind TEXT NOT NULL DEFAULT 'price'")
            conn.execute("ALTER TABLE price_alerts ADD COLUMN param TEXT")
            conn.execute("ALTER TABLE price_alerts ADD COLUMN last_state TEXT")
        legacy_owner = _legacy_data_owner()
        verdict_cols = {r[1] for r in conn.execute("PRAGMA table_info(verdicts)").fetchall()}
        if verdict_cols and "owner" not in verdict_cols:
            # The old UNIQUE(day, symbol) constraint would still make tenants overwrite
            # one another after a simple ADD COLUMN, so rebuild the table atomically.
            conn.execute("ALTER TABLE verdicts RENAME TO verdicts_legacy_owner")
            conn.execute(
                """CREATE TABLE verdicts (
                       id INTEGER PRIMARY KEY AUTOINCREMENT,
                       owner TEXT NOT NULL, ts TEXT NOT NULL, day TEXT NOT NULL,
                       symbol TEXT NOT NULL, asset TEXT,
                       decision TEXT NOT NULL, direction TEXT,
                       score REAL, conviction INTEGER, confidence TEXT,
                       UNIQUE (owner, day, symbol))"""
            )
            conn.execute(
                """INSERT INTO verdicts
                   (id, owner, ts, day, symbol, asset, decision, direction,
                    score, conviction, confidence)
                   SELECT id, ?, ts, day, symbol, asset, decision, direction,
                          score, conviction, confidence
                   FROM verdicts_legacy_owner""",
                (legacy_owner,),
            )
            conn.execute("DROP TABLE verdicts_legacy_owner")
        # After the rebuild above: the rebuilt table has no label column, so read the columns again.
        verdict_cols = {r[1] for r in conn.execute("PRAGMA table_info(verdicts)").fetchall()}
        if verdict_cols and "untested_switches" not in verdict_cols:
            # JSON of the not-tested label. A row written before this column reads back as NULL, never as tested.
            conn.execute("ALTER TABLE verdicts ADD COLUMN untested_switches TEXT")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS ix_verdicts_owner_sym_day "
            "ON verdicts (owner, symbol, day)"
        )
        # `factor_votes` becomes per-tenant (§6c, honoured literally 2026-08-20). Same shape as
        # the `verdicts` rebuild above and inside the same BEGIN: the old PK
        # `(day, symbol, factor)` would let two accounts share one row after a bare ADD COLUMN,
        # which is the defect this closes rather than one it could survive.
        vote_cols = {r[1] for r in conn.execute("PRAGMA table_info(factor_votes)").fetchall()}
        if vote_cols and "owner" not in vote_cols:
            conn.execute("ALTER TABLE factor_votes RENAME TO factor_votes_legacy_owner")
            for stmt in _SCHEMA:                  # recreate `factor_votes` with the new PK
                if "CREATE TABLE IF NOT EXISTS factor_votes " in stmt:
                    conn.execute(stmt)
                    break
            # ⚠️ EVERY PRE-EXISTING ROW GOES TO THE SYSTEM TENANT, **NOT** to the operator —
            # the opposite of the `watchlist` migration below, and deliberately so. A registry
            # row is a symbol a PERSON chose; a factor vote is overwhelmingly written by the
            # unattended sweep, which runs once over the union of every registry and belongs to
            # nobody personally (see `_resolve_scope`). Stamping them with the admin would
            # invent a personal record the admin never produced by hand — the exact fiction
            # this change exists to remove. The operator still sees all of it, because an admin
            # reads UNSCOPED.
            conn.execute(
                """INSERT INTO factor_votes (owner, day, symbol, asset, factor, vote)
                   SELECT ?, day, symbol, asset, factor, vote
                   FROM factor_votes_legacy_owner""",
                (LOCAL_DATA_OWNER,),
            )
            conn.execute("DROP TABLE factor_votes_legacy_owner")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS ix_factor_votes_owner_day "
            "ON factor_votes (owner, day)"
        )
        # The registry becomes per-tenant. `id` alone was the PRIMARY KEY, so an ADD COLUMN
        # would leave two accounts sharing one row per symbol — the exact leak this closes.
        # Rebuild, same shape as the `verdicts` migration above and inside the same BEGIN.
        if cols and "owner" not in cols:
            conn.execute("ALTER TABLE watchlist RENAME TO watchlist_legacy_owner")
            for stmt in _SCHEMA:                      # recreate `watchlist` with the new PK
                if "CREATE TABLE IF NOT EXISTS watchlist " in stmt:
                    conn.execute(stmt)
                    break
            # Every pre-existing row belongs to the operator, NOT to the system tenant: these
            # are symbols a person chose to track. `_legacy_data_owner()` resolves to the admin
            # account when one is configured, so the operator's terminal is unchanged after the
            # migration and a NEW account starts with its own (seeded) registry instead.
            conn.execute(
                """INSERT INTO watchlist (owner, id, asset, symbol, label, meta, added_at)
                   SELECT ?, id, asset, symbol, label, meta, added_at
                   FROM watchlist_legacy_owner""",
                (legacy_owner,),
            )
            conn.execute("DROP TABLE watchlist_legacy_owner")
        conn.execute("CREATE INDEX IF NOT EXISTS ix_watchlist_owner ON watchlist (owner)")
        # TradingView signals and the old executor tables become per-tenant (database phase 2, P0.4 / D6).
        # Same rebuild shape as `verdicts` above, inside the same BEGIN: `ea_polls` was keyed
        # on `symbol` alone, and a bare ADD COLUMN cannot add NOT NULL. Every existing row goes
        # to the operator's tenant: only the operator's webhook secret or an admin could have
        # written one (P0.2 measured 12 + 1 + 1 rows, 2026-09-26/27).
        for table in ("tv_signals", "ea_events", "ea_polls"):
            old_cols = [r[1] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()]
            if old_cols and "owner" not in old_cols:
                conn.execute(f"ALTER TABLE {table} RENAME TO {table}_legacy_owner")
                for stmt in _SCHEMA:
                    if f"CREATE TABLE IF NOT EXISTS {table} (" in stmt:
                        conn.execute(stmt)
                        break
                listed = ", ".join(old_cols)
                conn.execute(
                    f"INSERT INTO {table} (owner, {listed}) "
                    f"SELECT ?, {listed} FROM {table}_legacy_owner",
                    (legacy_owner,),
                )
                conn.execute(f"DROP TABLE {table}_legacy_owner")
        conn.execute("CREATE INDEX IF NOT EXISTS ix_tv_signals_owner ON tv_signals (owner, id)")
        conn.execute("CREATE INDEX IF NOT EXISTS ix_ea_events_sym ON ea_events (symbol, id)")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS ix_ea_events_owner_sym ON ea_events (owner, symbol, id)"
        )
        # Tokens minted before scopes existed keep NULL, which reads as FULL — see the schema
        # note. Narrowing a key someone is already using would break their integration on an
        # upgrade they did not ask for.
        tok_cols = {r[1] for r in conn.execute("PRAGMA table_info(api_tokens)").fetchall()}
        if tok_cols and "scopes" not in tok_cols:
            conn.execute("ALTER TABLE api_tokens ADD COLUMN scopes TEXT")
        for table in (
            "alerts", "entry_watches", "price_alerts", "approval_ledger", "fleet_runs"
        ):
            owner_cols = {r[1] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
            if owner_cols and "owner" not in owner_cols:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN owner TEXT")
                conn.execute(f"UPDATE {table} SET owner=? WHERE owner IS NULL", (legacy_owner,))
            conn.execute(
                f"CREATE INDEX IF NOT EXISTS ix_{table}_owner ON {table} (owner)"
            )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS ix_approval_ledger_owner_kind "
            "ON approval_ledger (owner, kind, id)"
        )
        # After the `llm_usage.owner` ALTER above — never in `_SCHEMA`, which runs first.
        conn.execute("CREATE INDEX IF NOT EXISTS ix_llm_usage_owner ON llm_usage (owner, day)")
        # The Kronos forecast tracker's ledger is retired with Kronos (owner decision 2026-11-14,
        # MAR-181). The owner chose to drop it. A later boot finds no table, so this is a no-op.
        conn.execute("DROP TABLE IF EXISTS forecast_log")
        # The stored Settings values of retired providers, API keys included, are DELETED, never kept
        # (owner decision 2026-10-28, `config.RETIRED_SETTING_FIELDS`). Idempotent: a later boot finds none.
        purged = conn.executemany(
            "DELETE FROM kv WHERE key=?", [(_SETTING_PREFIX + f,) for f in RETIRED_SETTING_FIELDS]
        ).rowcount
        if purged:
            logging.getLogger(__name__).info(
                "init_db: deleted %d stored Settings value(s) of retired providers", purged)
        from app.schema_version import stamp
        stamp(conn, "terminal.db", DB_SCHEMA_VERSION)
        conn.commit()
    except Exception:
        conn.rollback()  # partial migration must never persist (leave the DB as-was)
        raise
    finally:
        conn.close()


def _ensure_init(path: Path) -> None:
    """Run `init_db` once per DB file. Double-checked under a lock so concurrent first
    connections (scheduler + a request) initialize exactly once."""
    key = str(path)
    if key in _INITIALIZED:
        return
    with _INIT_LOCK:
        if key in _INITIALIZED:
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        init_db(path)
        _INITIALIZED.add(key)


#: The TABLE FAMILIES of the phase-2 design (`docs/database-phase2.md` §2–§3). Every function here
#: that opens `_db` names the families its SQL touches, and `tests/test_db_families.py` checks that
#: each table it names belongs to one of them. Today every family is the same SQLite file, so this
#: changes nothing at runtime. It is the seam the migration switches per family (P4), one family at
#: a time, instead of hunting every query. A new table must be added to exactly one family here.
_FAMILIES: dict[str, frozenset[str]] = {
    "tenant": frozenset({
        "watchlist", "alerts", "price_alerts", "entry_watches", "operator_calls",
        "approval_ledger", "fleet_runs", "usage_counters", "usage_events", "factor_votes",
        "verdicts", "jaly_messages", "tv_signals", "ea_events", "ea_polls",
        "futures_sim_runs", "futures_sim_events", "research_snapshots", "research_run_links",
        "strategy_versions", "symbol_sets", "version_symbol_sets",
        "strategy_run_decisions", "strategy_drafts",
        "strategy_source_packages", "strategy_source_items", "strategy_source_seals",
    }),
    "auth": frozenset({"users", "api_tokens", "assistant_pins", "account_audit"}),
    "shared": frozenset({
        "signal_events", "trade_outcomes", "meta_models", "snapshots",
        "signal_tracks", "market_scorecards",
    }),
    "ledger": frozenset({"signal_track_events", "signal_track_skips"}),
    "ops": frozenset({"kv", "switch_changes", "llm_usage", "clearance_audit", "fundamental_signal_records", "source_answers"}),
}


@contextlib.contextmanager
def _db(*families: str):
    """A connection to the store that holds `families` (all one SQLite file today).

    A bare `_db()` is a whole-database connection, kept for tests and maintenance; every function
    in this module names its families (enforced by `tests/test_db_families.py`)."""
    unknown = [f for f in families if f not in _FAMILIES]
    if unknown:
        raise ValueError(f"_db: unknown table family {unknown}; known: {sorted(_FAMILIES)}")
    path = Path(get_settings().db_path)
    _ensure_init(path)
    conn = sqlite3.connect(str(path), check_same_thread=False)
    conn.row_factory = sqlite3.Row
    # WAL serializes writers; without a busy timeout a colliding writer raises
    # "database is locked" immediately. The parallel scanner (6 workers) and the
    # scheduler↔request write overlap make that a real race, so wait for the lock
    # instead of failing (verdict/factor-vote persistence is otherwise silently lost).
    conn.execute(f"PRAGMA busy_timeout={_BUSY_TIMEOUT_MS}")
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def primary_owner() -> str:
    """The tenant that owns rows created by a SYSTEM action with no request behind it.

    Boot-time registry seeding is the motivating case: the seed book exists so the operator's
    terminal is not blank, so it belongs to the operator's account — not to `__local__`, which
    no browser session would ever read as its own.
    """
    return _legacy_data_owner()


def _legacy_data_owner() -> str:
    """Principal that inherits pre-multi-user rows during the owner-column migration."""
    settings = get_settings()
    if settings.admin_password:
        return settings.admin_username
    if settings.auth_token:
        return "token"
    return LOCAL_DATA_OWNER


# --- key/value ------------------------------------------------------------- #
def kv_get(key: str, default: Any = None) -> Any:
    with _db("ops") as conn:
        row = conn.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()
    return json.loads(row["value"]) if row else default


def kv_set(key: str, value: Any) -> None:
    with _db("ops") as conn:
        conn.execute(
            "INSERT OR REPLACE INTO kv (key, value) VALUES (?, ?)", (key, json.dumps(value))
        )


def switch_change_record(key: str, old_value: Any, new_value: Any, *, owner: str,
                         error: str | None = None) -> None:
    """Append one row to the switch change log. Values are stored as JSON text."""
    with _db("ops") as conn:
        conn.execute(
            "INSERT INTO switch_changes (ts, owner, key, old_value, new_value, error)"
            " VALUES (?, ?, ?, ?, ?, ?)",
            (_now(), owner, key, json.dumps(old_value), json.dumps(new_value), error),
        )


def switch_changes_read(limit_per_key: int = 20) -> dict[str, list[dict]]:
    """The newest `limit_per_key` change rows of each switch, newest first."""
    with _db("ops") as conn:
        rows = conn.execute(
            "SELECT ts, owner, key, old_value, new_value, error FROM ("
            " SELECT id, ts, owner, key, old_value, new_value, error,"
            " ROW_NUMBER() OVER (PARTITION BY key ORDER BY id DESC) AS n FROM switch_changes"
            ") WHERE n <= ? ORDER BY id DESC",
            (int(limit_per_key),),
        ).fetchall()
    out: dict[str, list[dict]] = {}
    for r in rows:
        out.setdefault(r["key"], []).append({
            "ts": r["ts"], "owner": r["owner"], "key": r["key"],
            "old_value": json.loads(r["old_value"]) if r["old_value"] is not None else None,
            "new_value": json.loads(r["new_value"]) if r["new_value"] is not None else None,
            "error": r["error"],
        })
    return out


# --- settings overrides (Settings UI; persisted in kv under a `setting:` prefix) --- #
# These let the operator manage provider/LLM keys from the app instead of Railway env
# vars (they live on the same volume-backed DB, so they survive redeploys). Read with a
# DIRECT sqlite open (explicit path, no get_settings()) so config.get_settings() can
# overlay them without a config<->db bootstrap cycle.
_SETTING_PREFIX = "setting:"


def settings_overrides(db_path: str) -> dict[str, Any]:
    """All persisted setting overrides as {field: value}. Tolerant: returns {} if the
    DB file/table doesn't exist yet (fresh boot) — env/.env still applies."""
    try:
        path = Path(db_path)
        if not path.exists():
            return {}
        conn = sqlite3.connect(str(path), check_same_thread=False)
        try:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT key, value FROM kv WHERE key LIKE ?", (_SETTING_PREFIX + "%",)
            ).fetchall()
        finally:
            conn.close()
        return {r["key"][len(_SETTING_PREFIX):]: json.loads(r["value"]) for r in rows}
    except (sqlite3.Error, OSError, ValueError):
        return {}


def setting_set(field: str, value: Any) -> None:
    kv_set(_SETTING_PREFIX + field, value)


def setting_delete(field: str) -> bool:
    with _db("ops") as conn:
        cur = conn.execute("DELETE FROM kv WHERE key=?", (_SETTING_PREFIX + field,))
    return cur.rowcount > 0


def setting_fields() -> set[str]:
    """Field names that currently have a persisted override."""
    with _db("ops") as conn:
        rows = conn.execute(
            "SELECT key FROM kv WHERE key LIKE ?", (_SETTING_PREFIX + "%",)
        ).fetchall()
    return {r["key"][len(_SETTING_PREFIX):] for r in rows}


# --- watchlist (backs services/custom_store) ------------------------------- #
#: The shared global `AUTH_TOKEN`'s pseudo-owner (`app.auth.GLOBAL_TOKEN_OWNER`; spelled here too
#: because `app.auth` imports this module).
_GLOBAL_TOKEN_OWNER = "token"


def registry_tenant(owner: str | None) -> str | None:
    """The tenant whose REGISTRY `owner` reads and writes: the global token → the operator's.

    Owner decision D10 (2026-09-27): only the operator and the operator's own tools hold
    `AUTH_TOKEN`, so its pseudo-account IS the operator's tenant. Applied to the registry on
    2026-09-30 (brief 19, owner decision "apply D10"), at the store so every path — REST, MCP,
    the instrument list, add, remove and every resolve — agrees. Before it, the token owned an
    empty registry of its own, so every owner-scoped resolve refused the operator's own symbols
    through `verify.sh` and any MCP client on the token. `None` (the system union) and
    every real account pass through unchanged. The box's owner probe of 2026-09-27 (handoff §6.1,
    "The owner probe classifies every stored owner value") found the token's 35 rows only in
    `verdicts`, `factor_votes`, `llm_usage` and `usage_events` — none in `watchlist`, so nothing
    was stranded behind the mapping then; an add through the token after that date would be (the
    §6 row for brief 19 part B re-runs the probe to check).
    """
    return primary_owner() if owner == _GLOBAL_TOKEN_OWNER else owner


def watchlist_list(*, owner: str | None = None) -> list[dict]:
    """One tenant's tracked instruments, or the UNION across every tenant when `owner is None`.

    🔴 THE UNION IS DELIBERATE AND IT IS NOT A LEAK — it has exactly one legitimate caller shape:
    the SYSTEM jobs (scanner sweep, pre-cache warmer). A verdict for EURUSD is the same answer
    whoever asked for it, so the sweep computes each distinct symbol ONCE and writes it to the
    system tenant; each account's board then filters that shared result to its own registry. The
    private thing is WHICH SYMBOLS A CUSTOMER TRACKS, not the verdict.

    That is also why this must not become a per-tenant sweep: fanning the whole registry across N
    tenants is the N× cost trap, and it would recompute an identical answer per customer.

    ⚠️ Any USER-FACING read must pass an explicit `owner`. Defaulting a surface to the union is
    how one customer's universe ends up on another's screen.
    """
    owner = registry_tenant(owner)
    sql = "SELECT owner, id, asset, symbol, label, meta FROM watchlist"
    params: list[Any] = []
    if owner is not None:
        sql += " WHERE owner=?"
        params.append(owner)
    sql += " ORDER BY added_at"
    with _db("tenant") as conn:
        rows = conn.execute(sql, params).fetchall()
    out = []
    seen: set[str] = set()
    for r in rows:
        d = dict(r)
        # A union read DEDUPES by instrument id: two tenants both tracking EURUSD is one symbol
        # to sweep, not two. Without this the sweep's cost would grow with customers rather than
        # with the distinct universe — the N× trap this design exists to avoid.
        if owner is None:
            if d["id"] in seen:
                continue
            seen.add(d["id"])
        if d.get("meta"):
            try:
                d["meta"] = json.loads(d["meta"])
            except json.JSONDecodeError:
                d["meta"] = {}
        else:
            d["meta"] = {}
        out.append(d)
    return out


def watchlist_add(
    item_id: str, asset: str, symbol: str, label: str, meta: dict | None = None,
    *, owner: str,
) -> None:
    """Track an instrument for ONE tenant. `owner` is required and has no default on purpose —
    a write that silently picks a tenant is how rows land in the wrong account."""
    owner = registry_tenant(owner)
    meta_json = json.dumps(meta or {})
    with _db("tenant") as conn:
        conn.execute(
            "INSERT OR IGNORE INTO watchlist (owner, id, asset, symbol, label, meta, added_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (owner, item_id, asset, symbol, label, meta_json, _now()),
        )


def watchlist_remove(item_id: str, *, owner: str) -> bool:
    """Untrack an instrument for ONE tenant.

    The owner is part of the DELETE rather than checked beforehand, so another account's id
    simply matches no row — the same shape as `api_token_revoke`. A check-then-delete would be
    both racy and easy to forget at a new call site.
    """
    owner = registry_tenant(owner)
    with _db("tenant") as conn:
        cur = conn.execute(
            "DELETE FROM watchlist WHERE id=? AND owner=?", (item_id, owner)
        )
    return cur.rowcount > 0


# --- history snapshots (groundwork for C5) --------------------------------- #
def record_snapshot(series: str, value: Any, ts: str | None = None) -> None:
    """Append a timestamped value to a named series (e.g. 'vol:GC')."""
    with _db("shared") as conn:
        conn.execute(
            "INSERT INTO snapshots (series, ts, value) VALUES (?, ?, ?)",
            (series, ts or _now(), json.dumps(value)),
        )


def history(series: str, limit: int = 365) -> list[dict]:
    """Most-recent-first snapshots for a series: [{ts, value}, …]."""
    with _db("shared") as conn:
        rows = conn.execute(
            "SELECT ts, value FROM snapshots WHERE series=? ORDER BY ts DESC LIMIT ?",
            (series, limit),
        ).fetchall()
    return [{"ts": r["ts"], "value": json.loads(r["value"])} for r in rows]


def record_snapshot_daily(series: str, value: Any, today: str | None = None) -> bool:
    """Record a snapshot only if `series` has none for today (UTC date) — so the
    pre-cache warmer (every 30 min) yields one point per day. True if recorded."""
    day = today or datetime.now(UTC).date().isoformat()
    ts = f"{day}T00:00:00+00:00" if today else _now()
    with _db("shared") as conn:
        existing = conn.execute(
            "SELECT 1 FROM snapshots WHERE series=? AND substr(ts, 1, 10)=? LIMIT 1",
            (series, day),
        ).fetchone()
        if existing:
            return False
        conn.execute(
            "INSERT INTO snapshots (series, ts, value) VALUES (?, ?, ?)",
            (series, ts, json.dumps(value)),
        )
    return True


def series_list() -> list[str]:
    """Distinct snapshot series names recorded so far."""
    with _db("shared") as conn:
        rows = conn.execute("SELECT DISTINCT series FROM snapshots ORDER BY series").fetchall()
    return [r["series"] for r in rows]


# --- users (ROADMAP F2) ---------------------------------------------------- #
def _audit_row(conn, audit: dict | None, action: str, target: str,
               old_role: str | None, new_role: str | None) -> None:
    """Append one `account_audit` row on the caller's connection (its transaction)."""
    if audit is None:
        return
    conn.execute(
        "INSERT INTO account_audit (ts, actor, action, target, old_role, new_role, via) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        (_now(), str(audit["actor"]), action, target, old_role, new_role, str(audit["via"])))


def user_create(username: str, pw_hash: str, role: str = "user",
                audit: dict | None = None) -> bool:
    """Insert a user. False if the username already exists. `audit` ({actor, via}) records the
    creation in the same transaction."""
    with _db("auth") as conn:
        try:
            conn.execute(
                "INSERT INTO users (username, pw_hash, role, disabled, created_at) "
                "VALUES (?, ?, ?, 0, ?)",
                (username, pw_hash, role, _now()),
            )
        except sqlite3.IntegrityError:
            return False
        _audit_row(conn, audit, "create", username, None, role)
    return True


def api_token_add(prefix: str, username: str, token_hash: str, name: str | None,
                  scopes: str | None = None) -> None:
    """Store a new per-user API token. The secret itself is never persisted — only its hash."""
    with _db("auth") as conn:
        conn.execute(
            "INSERT INTO api_tokens (prefix, username, name, token_hash, created_at, scopes) "
            "VALUES (?, ?, ?, ?, ?, ?)", (prefix, username, name, token_hash, _now(), scopes))


def api_token_get(prefix: str) -> dict | None:
    """The LIVE token row for `prefix`, or None. A revoked token is not returned — revocation
    has to take effect at the lookup, not at some later filter a caller might forget."""
    with _db("auth") as conn:
        row = conn.execute(
            "SELECT prefix, username, name, token_hash, created_at, last_used_at, scopes "
            "FROM api_tokens WHERE prefix = ? AND revoked_at IS NULL", (prefix,)).fetchone()
    return dict(row) if row else None


def api_token_touch(prefix: str) -> None:
    """Record that this token was just used. Best-effort telemetry for the owner's key list —
    a failure here must never make a valid request fail."""
    try:
        with _db("auth") as conn:
            conn.execute("UPDATE api_tokens SET last_used_at = ? WHERE prefix = ?",
                         (_now(), prefix))
    except Exception:  # noqa: BLE001 — auth must not depend on a bookkeeping write
        pass


def api_tokens_list(username: str) -> list[dict]:
    """One account's tokens, newest first. Never returns `token_hash` — the surface that lists
    keys has no business handling the material, even hashed."""
    with _db("auth") as conn:
        rows = conn.execute(
            "SELECT prefix, username, name, created_at, last_used_at, revoked_at, scopes "
            "FROM api_tokens WHERE username = ? ORDER BY created_at DESC", (username,)).fetchall()
    return [dict(r) for r in rows]


def api_token_revoke(prefix: str, username: str) -> bool:
    """Revoke one token. Scoped to `username` in the WHERE clause, so one account can never
    revoke another's key even if it guesses a prefix. Idempotent."""
    with _db("auth") as conn:
        cur = conn.execute(
            "UPDATE api_tokens SET revoked_at = ? "
            "WHERE prefix = ? AND username = ? AND revoked_at IS NULL",
            (_now(), prefix, username))
    return cur.rowcount > 0


def user_get(username: str) -> dict | None:
    with _db("auth") as conn:
        row = conn.execute(
            "SELECT username, pw_hash, role, disabled FROM users WHERE username=?", (username,)
        ).fetchone()
    return dict(row) if row else None


def user_list() -> list[dict]:
    """All users (no password hashes)."""
    with _db("auth") as conn:
        rows = conn.execute(
            "SELECT username, role, disabled, created_at FROM users ORDER BY created_at"
        ).fetchall()
    return [dict(r) for r in rows]


def user_set_disabled(username: str, disabled: bool, audit: dict | None = None) -> bool:
    """Set an account's disabled flag. False for an unknown user. An account already in the
    requested state is left alone and records NO audit row — the trail holds transitions only."""
    with _db("auth") as conn:
        row = conn.execute("SELECT role, disabled FROM users WHERE username=?",
                           (username,)).fetchone()
        if row is None:
            return False
        if bool(row["disabled"]) == bool(disabled):
            return True
        conn.execute("UPDATE users SET disabled=? WHERE username=?",
                     (1 if disabled else 0, username))
        _audit_row(conn, audit, "disable" if disabled else "enable", username,
                   row["role"], row["role"])
    return True


def user_set_role(username: str, role: str, audit: dict) -> bool:
    """Change a DB account's role and record it, in one transaction. False for an unknown user."""
    with _db("auth") as conn:
        row = conn.execute("SELECT role FROM users WHERE username=?", (username,)).fetchone()
        if row is None:
            return False
        conn.execute("UPDATE users SET role=? WHERE username=?", (role, username))
        _audit_row(conn, audit, "set_role", username, row["role"], role)
    return True


def account_audit_list(limit: int = 50) -> list[dict]:
    """The newest `limit` account-audit rows, newest first."""
    with _db("auth") as conn:
        rows = conn.execute(
            "SELECT seq, ts, actor, action, target, old_role, new_role, via FROM account_audit "
            "ORDER BY seq DESC LIMIT ?", (max(1, int(limit)),)).fetchall()
    return [dict(r) for r in rows]


def fundamental_signal_append(sweep_id: str, first_seen_at: str, records: list[dict]) -> None:
    """Append one sweep's records in one transaction. Rows are never updated."""
    with _db("ops") as conn:
        conn.executemany(
            "INSERT INTO fundamental_signal_records (sweep_id, first_seen_at, ticker, rule, state, record) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            [(sweep_id, first_seen_at, r["ticker"], r["rule"], r["state"], json.dumps(r)) for r in records])


def source_answer_append(source: str, kind: str, instrument: str, payload: Any, *, received_at: str,
                         published_at: str | None = None, request: dict | None = None) -> int | None:
    """Append one vendor answer to the point-in-time store (MAR-177 stage 0). Rows are never
    updated. `payload` and `request` are stored as JSON. Returns the row's `seq`.

    One receipt is one row (review of #1968, B2). A cached read hands back the same answer with
    the same `received_at`. A row with this source, kind, instrument and receipt time already
    stored is not written again, and the function returns None."""
    with _db("ops") as conn:
        cur = conn.execute(
            "INSERT INTO source_answers (source, kind, instrument, published_at, received_at, request, payload) "
            "SELECT ?, ?, ?, ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM source_answers "
            "WHERE source = ? AND kind = ? AND instrument = ? AND received_at = ?)",
            (source, kind, instrument, published_at, received_at,
             json.dumps(request, sort_keys=True) if request is not None else None,
             json.dumps(payload, sort_keys=True, default=str),
             source, kind, instrument, received_at))
        return int(cur.lastrowid) if cur.rowcount else None


def source_answers_for(source: str, kind: str, instrument: str, limit: int = 100) -> list[dict]:
    """One instrument's stored answers for a source and kind, newest first."""
    with _db("ops") as conn:
        rows = conn.execute(
            "SELECT seq, published_at, received_at, request, payload FROM source_answers "
            "WHERE source = ? AND kind = ? AND instrument = ? ORDER BY seq DESC LIMIT ?",
            (source, kind, instrument, max(1, int(limit)))).fetchall()
    return [{"seq": r["seq"], "published_at": r["published_at"], "received_at": r["received_at"],
             "request": json.loads(r["request"]) if r["request"] else None,
             "payload": json.loads(r["payload"])} for r in rows]


def fundamental_signal_latest_two() -> tuple[dict | None, dict | None]:
    """The newest sweep and the one before it, each as `{first_seen_at, records}`."""
    with _db("ops") as conn:
        ids = conn.execute("SELECT sweep_id, MAX(seq) AS m FROM fundamental_signal_records "
                           "GROUP BY sweep_id ORDER BY m DESC LIMIT 2").fetchall()
        out: list[dict | None] = []
        for row in ids:
            rows = conn.execute("SELECT first_seen_at, record FROM fundamental_signal_records "
                                "WHERE sweep_id = ? ORDER BY seq", (row["sweep_id"],)).fetchall()
            out.append({"first_seen_at": rows[0]["first_seen_at"], "records": [json.loads(r["record"]) for r in rows]})
    out += [None, None]
    return out[0], out[1]


def fundamental_signal_for_ticker(ticker: str, limit: int = 300) -> list[dict]:
    """One ticker's records, newest first."""
    with _db("ops") as conn:
        rows = conn.execute("SELECT first_seen_at, rule, record FROM fundamental_signal_records "
                            "WHERE ticker = ? ORDER BY seq DESC LIMIT ?", (ticker, limit)).fetchall()
    return [{"first_seen_at": r["first_seen_at"], "rule": r["rule"], "record": json.loads(r["record"])} for r in rows]


# --- alerts (ROADMAP C5) --------------------------------------------------- #
def alert_create(
    alert_id: str,
    series: str,
    metric: str,
    op: str,
    threshold: Any,
    label: str,
    enabled: bool = True,
    *,
    owner: str = LOCAL_DATA_OWNER,
) -> None:
    """Insert (or replace) an alert rule. `threshold` is JSON-encoded so it can be
    a number (vol/percentile/score) or a string (regime level)."""
    with _db("tenant") as conn:
        conn.execute(
            "INSERT OR REPLACE INTO alerts "
            "(id, owner, series, metric, op, threshold, label, enabled, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                alert_id,
                owner,
                series,
                metric,
                op,
                json.dumps(threshold),
                label,
                int(enabled),
                _now(),
            ),
        )


def alert_list(*, owner: str | None = None) -> list[dict]:
    """All alert rules, oldest first, with threshold decoded and enabled as bool."""
    where = "" if owner is None else " WHERE owner=?"
    params = () if owner is None else (owner,)
    with _db("tenant") as conn:
        rows = conn.execute(
            "SELECT id, owner, series, metric, op, threshold, label, enabled "
            f"FROM alerts{where} ORDER BY created_at",
            params,
        ).fetchall()
    out = []
    for r in rows:
        d = dict(r)
        d["threshold"] = json.loads(d["threshold"])
        d["enabled"] = bool(d["enabled"])
        out.append(d)
    return out


def alert_remove(alert_id: str, *, owner: str = LOCAL_DATA_OWNER) -> bool:
    with _db("tenant") as conn:
        cur = conn.execute("DELETE FROM alerts WHERE id=? AND owner=?", (alert_id, owner))
    return cur.rowcount > 0


def alert_set_enabled(
    alert_id: str, enabled: bool, *, owner: str = LOCAL_DATA_OWNER
) -> bool:
    with _db("tenant") as conn:
        cur = conn.execute(
            "UPDATE alerts SET enabled=? WHERE id=? AND owner=?",
            (int(enabled), alert_id, owner),
        )
    return cur.rowcount > 0


# --- TradingView webhook signals (ROADMAP G3) ----------------------------- #
def tv_signal_add(
    ticker: str | None, action: str | None, price: str | None, text: str | None, raw: str,
    *, owner: str,
) -> int:
    """Store one TradingView webhook signal for `owner`'s tenant; returns its row id."""
    with _db("tenant") as conn:
        cur = conn.execute(
            "INSERT INTO tv_signals (owner, ts, ticker, action, price, text, raw) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (owner, _now(), ticker, action, price, text, raw),
        )
    return int(cur.lastrowid)


def tv_signal_list(limit: int = 50, *, owner: str) -> list[dict]:
    """Most-recent-first TradingView signals of `owner`'s tenant, including the `raw` payload
    so the service can parse structured strategy fields (bias/retest/entry/stop/…)."""
    with _db("tenant") as conn:
        rows = conn.execute(
            "SELECT id, ts, ticker, action, price, text, raw FROM tv_signals "
            "WHERE owner=? ORDER BY id DESC LIMIT ?",
            (owner, limit),
        ).fetchall()
    return [dict(r) for r in rows]


# --- approval ledger --------------------------------------------------------- #
def approval_ledger_add(
    kind: str, symbol: str, *, direction: str | None = None,
    conviction: int | None = None, source: str | None = None, note: str | None = None,
    owner: str = LOCAL_DATA_OWNER,
) -> dict:
    """Append one approval row; returns the stored row (with its `approved_at` stamp)."""
    approved_at = _now()
    with _db("tenant") as conn:
        cur = conn.execute(
            "INSERT INTO approval_ledger (owner, approved_at, kind, symbol, direction, "
            "conviction, source, note) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (owner, approved_at, kind, symbol, direction, conviction, source, note),
        )
    return {"id": int(cur.lastrowid), "owner": owner,
            "approved_at": approved_at, "kind": kind,
            "symbol": symbol, "direction": direction, "conviction": conviction,
            "source": source, "note": note}


def approval_ledger_list(
    limit: int = 100, kind: str | None = None, symbol: str | None = None,
    since: str | None = None, until: str | None = None,
    *, owner: str | None = LOCAL_DATA_OWNER,
) -> list[dict]:
    """Most-recent-first approval rows, optionally filtered to a `kind`, a `symbol`, and/or
    a `YYYY-MM-DD` date window (`since`/`until` inclusive, compared on `approved_at`'s date)."""
    clauses: list[str] = []
    params: list = []
    if owner is not None:
        clauses.append("owner=?")
        params.append(owner)
    if kind:
        clauses.append("kind=?")
        params.append(kind)
    if symbol:
        clauses.append("symbol=?")
        params.append(symbol)
    if since:
        clauses.append("date(approved_at) >= ?")
        params.append(since)
    if until:
        clauses.append("date(approved_at) <= ?")
        params.append(until)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    params.append(limit)
    with _db("tenant") as conn:
        rows = conn.execute(
            "SELECT id, owner, approved_at, kind, symbol, direction, conviction, source, note "
            "FROM approval_ledger" + where + " ORDER BY id DESC LIMIT ?",
            params,
        ).fetchall()
    return [dict(r) for r in rows]


# --- factor-vote track record (ROADMAP I6 — Opportunity calibration) ------- #
def factor_votes_record(symbol: str, asset: str | None, factors: dict[str, float],
                        day: str | None = None, *, owner: str = LOCAL_DATA_OWNER) -> None:
    """Record one day's factor votes for a symbol (upsert per (owner, day, symbol, factor)).

    `owner` is WHO PRODUCED THIS VERDICT — the unattended sweep writes `LOCAL_DATA_OWNER`,
    a tenant running Opportunity writes their own principal. It defaults to the system tenant
    because that is what an unattributed caller IS (a background job), never a person: a
    default of "the current user" would silently credit sweep output to whoever happened to
    be logged in. See §6c and `track_record`.

    The forward track-record: each Opportunity verdict logs its factor votes; later
    they're scored against realized forward returns (`services/calibration.py`). Same
    day re-evaluation overwrites — one row per factor per day.

    The upsert is deliberately **per-factor**, so same-day runs with different optional
    sections UNION rather than replace: a single-symbol analyze (`order_flow=True`) records
    an `order_flow` vote that a later scanner/precache sweep (`order_flow=False`) leaves
    intact instead of wiping. This is intentional and safe — calibration scores each factor
    independently against the same (symbol, day) forward return, so a factor keeping its
    latest same-day reading never contaminates another factor's hit-rate; a blunt
    delete-the-day-then-insert would instead starve `order_flow` of samples."""
    d = day or datetime.now(UTC).date().isoformat()
    with _db("tenant") as conn:
        for factor, vote in factors.items():
            conn.execute(
                "INSERT OR REPLACE INTO factor_votes "
                "(owner, day, symbol, asset, factor, vote) VALUES (?, ?, ?, ?, ?, ?)",
                (owner, d, symbol, asset, factor, float(vote)),
            )


def factor_votes_read(symbol: str) -> list[dict]:
    """All recorded votes for a symbol, oldest first: [{day, factor, vote}, …]."""
    with _db("tenant") as conn:
        rows = conn.execute(
            "SELECT day, factor, vote FROM factor_votes WHERE symbol=? ORDER BY day",
            (symbol,),
        ).fetchall()
    return [dict(r) for r in rows]


def factor_votes_all(since: str | None = None, *,
                     owner: str | _Unscoped | _ScopeRequired = _SCOPE_REQUIRED) -> list[dict]:
    """Recorded votes, oldest first: [{day, symbol, asset, factor, vote}, …].
    `since` (YYYY-MM-DD, inclusive) bounds the window.

    🔴 **`owner` IS MANDATORY AND IT REPLACED A SYMBOL SCOPE (2026-08-20).** Until then this
    table had no owner column, so the only way to narrow it was by SYMBOL — and
    `services/track_record.py` used the caller's registry as a stand-in for the caller. That is
    not tenancy: a symbol is not a tenant, and adding one retroactively handed a minutes-old
    account the engine's entire history for it (measured on the box, 2026-08-20). §6c asks for
    "their own record and nothing else", which is an OWNER question, so this is now the axis.

    Two legal answers, both explicit — same "declare it or it raises" contract as
    `signal_events_read`, for the same reason (§6d: saying nothing must never be the dangerous
    answer):
      * `owner=<principal>` — that tenant's own verdicts, and nothing else.
      * `owner=db.UNSCOPED` — a deliberate cross-tenant read, by a system process or an admin.

    ⚠️ **AN UNSCOPED READ IS DEDUPED, and that is what keeps the engine's numbers unchanged.**
    Owner is in the primary key now, so one symbol/day/factor can carry a sweep row AND a row
    per tenant who ran it by hand. Counting those as separate observations would inflate every
    hit-rate the moment a second account clicked a symbol — a silent change to calibration,
    which is validated behaviour. One row per `(day, symbol, factor)` is returned, preferring
    the sweep's (`LOCAL_DATA_OWNER`) so the canonical unattended reading wins, exactly as the
    old global upsert behaved.
    """
    if isinstance(owner, _ScopeRequired):
        raise ValueError(
            "factor_votes_all: this read spans every tenant's verdicts, so it must declare an "
            "owner. Pass `owner=` the caller's principal for a user-facing read, or "
            "`owner=db.UNSCOPED` for a deliberate cross-tenant one. See docs/permissions.md §6c."
        )
    params: list = []
    if owner is UNSCOPED:
        # Deduped: prefer the sweep's row, then a stable owner order so two calls agree.
        sql = ("SELECT day, symbol, asset, factor, vote FROM ("
               "SELECT day, symbol, asset, factor, vote, ROW_NUMBER() OVER ("
               "PARTITION BY day, symbol, factor ORDER BY (owner = ?) DESC, owner) AS rn "
               "FROM factor_votes")
        params.append(LOCAL_DATA_OWNER)
        if since:
            sql += " WHERE day >= ?"
            params.append(since)
        sql += ") WHERE rn = 1 ORDER BY day"
    else:
        sql = "SELECT day, symbol, asset, factor, vote FROM factor_votes WHERE owner = ?"
        params.append(str(owner))
        if since:
            sql += " AND day >= ?"
            params.append(since)
        sql += " ORDER BY day"
    with _db("tenant") as conn:
        rows = conn.execute(sql, params).fetchall()
    return [dict(r) for r in rows]


def factor_votes_counts(*, owner: str | _Unscoped | _ScopeRequired = _SCOPE_REQUIRED
                        ) -> list[dict]:
    """Lifetime observation counts per `(factor, symbol)`: [{factor, symbol, n}, …].

    The aggregate `services/factor_status.py` (System · Factor Map) needs, computed in SQL so a
    page load reads one row per factor × symbol instead of the whole table (handoff §7 item 3).
    No `since` window, on purpose: the ENABLE gate it reports progress toward counts LIFETIME
    observations, so a window would understate it.

    Same scope contract as `factor_votes_all`, and the same numbers: an unscoped read there keeps
    one row per `(day, symbol, factor)`, so its count per `(factor, symbol)` is the number of
    distinct days — which is what this counts, without the window function. A scoped read is one
    owner's rows, unique per day by the primary key."""
    if isinstance(owner, _ScopeRequired):
        raise ValueError(
            "factor_votes_counts: this read spans every tenant's verdicts, so it must declare an "
            "owner. Pass `owner=` the caller's principal for a user-facing read, or "
            "`owner=db.UNSCOPED` for a deliberate cross-tenant one. See docs/permissions.md §6c."
        )
    if owner is UNSCOPED:
        sql = ("SELECT factor, symbol, COUNT(DISTINCT day) AS n FROM factor_votes "
               "GROUP BY factor, symbol ORDER BY factor, symbol")
        params: tuple = ()
    else:
        sql = ("SELECT factor, symbol, COUNT(*) AS n FROM factor_votes WHERE owner = ? "
               "GROUP BY factor, symbol ORDER BY factor, symbol")
        params = (str(owner),)
    with _db("tenant") as conn:
        rows = conn.execute(sql, params).fetchall()
    return [dict(r) for r in rows]


def vote_log_fingerprint(*, owner: _Unscoped | _ScopeRequired = _SCOPE_REQUIRED) -> dict:
    """Raw-row fingerprint of the two tables a recorded verdict writes:
    `{"factor_votes": [COUNT(*), MAX(rowid)], "verdicts": [COUNT(*), MAX(ts)]}`.

    For a read-only diagnostic to show it wrote nothing (`scripts/measure_setup_overlap.py`).
    `factor_votes_record` is `INSERT OR REPLACE` (a same-day rewrite keeps the count but takes a
    new rowid) and `verdict_log_record` is `ON CONFLICT DO UPDATE` (same row, new `ts`), so a row
    count alone would see neither. Whole-table and aggregate only — no symbol or owner leaves it —
    but it spans every tenant, so the same declare-it-or-it-raises contract applies, and the only
    legal scope is `owner=db.UNSCOPED`."""
    if owner is not UNSCOPED:
        raise ValueError(
            "vote_log_fingerprint: a whole-table fingerprint spans every tenant; pass "
            "`owner=db.UNSCOPED` to declare it. See docs/permissions.md §6c."
        )
    with _db("tenant") as conn:
        fv = conn.execute("SELECT COUNT(*), MAX(rowid) FROM factor_votes").fetchone()
        vd = conn.execute("SELECT COUNT(*), MAX(ts) FROM verdicts").fetchone()
    return {"factor_votes": [fv[0], fv[1]], "verdicts": [vd[0], vd[1]]}


# --- LLM usage/cost ledger -------------------------------------------------- #
def llm_usage_record(feature: str, provider: str | None, model: str | None,
                     prompt_tokens: int, completion_tokens: int,
                     cost_usd: float | None, owner: str | None = None) -> None:
    """Append one LLM call's token usage + estimated cost. Best-effort — the caller wraps
    this so a recording failure never sinks the (already-completed) LLM call.

    `owner` is the tenant whose request caused the call, or **None when no request did** — a
    background sweep, the pre-cache warmer, MCP over stdio. None is a real answer here (see the
    schema note and `auth.current_owner`), not a missing value to be back-filled with a guess."""
    now = datetime.now(UTC)
    with _db("ops") as conn:
        conn.execute(
            "INSERT INTO llm_usage (ts, day, feature, provider, model, prompt_tokens, "
            "completion_tokens, cost_usd, owner) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (now.replace(microsecond=0).isoformat().replace("+00:00", "Z"),
             now.date().isoformat(), feature, provider, model,
             int(prompt_tokens or 0), int(completion_tokens or 0),
             None if cost_usd is None else float(cost_usd), owner),
        )


def llm_usage_summary(since: str | None = None, *,
                      owner: str | _Unscoped | _ScopeRequired = _SCOPE_REQUIRED) -> list[dict]:
    """Per-feature usage aggregate, most-active first: [{feature, provider, model, calls,
    prompt_tokens, completion_tokens, tokens, cost_usd, last_ts}, …]. `since` (YYYY-MM-DD,
    inclusive) bounds the window. `provider`/`model` are the most recent seen for the feature.

    🔴 **SCOPE IS MANDATORY**, same contract as `signal_events_read` / `factor_votes_all`. This
    ledger is what System·Agents renders, and until 2026-08-18 it had no scope at all: every
    signed-in account was shown the SYSTEM's cost per feature. Pass a username for one tenant's
    own spend, or `db.UNSCOPED` for a deliberate operator-wide read. Omitting it raises rather
    than defaulting, because the safe default is the one a human typed.

    A tenant-scoped read excludes `owner IS NULL` rows — background work nobody's request caused,
    plus everything written before the column existed. That is why a customer's total can start
    below the system's and is the honest reading, not a gap to paper over."""
    clauses, params_list = [], []
    if since:
        clauses.append("day >= ?")
        params_list.append(since)
    if isinstance(owner, _ScopeRequired):
        raise TypeError(
            "llm_usage_summary: pass owner='<username>' for one tenant, or owner=db.UNSCOPED "
            "for a deliberate system-wide read")
    if not isinstance(owner, _Unscoped):
        clauses.append("owner = ?")
        params_list.append(owner)
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    params = tuple(params_list)
    with _db("ops") as conn:
        rows = conn.execute(
            f"""SELECT feature,
                       COUNT(*) AS calls,
                       COALESCE(SUM(prompt_tokens), 0) AS prompt_tokens,
                       COALESCE(SUM(completion_tokens), 0) AS completion_tokens,
                       SUM(cost_usd) AS cost_usd,
                       MAX(ts) AS last_ts
                  FROM llm_usage {where}
                 GROUP BY feature ORDER BY calls DESC""",
            params,
        ).fetchall()
        out: list[dict] = []
        for r in rows:
            d = dict(r)
            # Latest provider/model seen for this feature (display context).
            # Same scope as the aggregate above — otherwise a tenant's row would be labelled
            # with the provider/model from somebody else's most recent call.
            if isinstance(owner, _Unscoped):
                last = conn.execute(
                    "SELECT provider, model FROM llm_usage WHERE feature=? ORDER BY id DESC LIMIT 1",
                    (d["feature"],),
                ).fetchone()
            else:
                last = conn.execute(
                    "SELECT provider, model FROM llm_usage WHERE feature=? AND owner=? "
                    "ORDER BY id DESC LIMIT 1",
                    (d["feature"], owner),
                ).fetchone()
            d["provider"] = last["provider"] if last else None
            d["model"] = last["model"] if last else None
            d["tokens"] = int(d["prompt_tokens"]) + int(d["completion_tokens"])
            out.append(d)
    return out


# --- signal log (verdict history) ------------------------------------------ #
def verdict_log_record(
    symbol: str,
    asset: str | None,
    decision: str,
    direction: str | None,
    score: float,
    conviction: int,
    confidence: str | None,
    *,
    owner: str = LOCAL_DATA_OWNER,
    untested_switches: dict | None = None,
) -> None:
    """Upsert one verdict into the signal log (one row per day×symbol).

    `untested_switches` is the not-tested label of that verdict. `None` stores NULL."""
    now = _now()
    day = now[:10]
    label = json.dumps(untested_switches) if untested_switches is not None else None
    with _db("tenant") as conn:
        conn.execute(
            """INSERT INTO verdicts (owner, ts, day, symbol, asset, decision, direction,
               score, conviction, confidence, untested_switches)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(owner, day, symbol) DO UPDATE SET
               ts=excluded.ts, decision=excluded.decision,
               direction=excluded.direction, score=excluded.score,
               conviction=excluded.conviction, confidence=excluded.confidence,
               untested_switches=excluded.untested_switches""",
            (owner, now, day, symbol, asset, decision, direction, score, conviction, confidence,
             label),
        )


def board_owners(owner: str | None) -> list[str] | None:
    """The tenants a BOARD read should span: the caller's own plus the SYSTEM tenant.

    🔴 THE ONE PLACE THIS DECISION IS MADE. `services/scanner.py` sweeps the registry through
    `opportunity()` with no `owner`, so every board-wide verdict is written as
    `LOCAL_DATA_OWNER` — correct, the sweep is a system process, not a person's action. But the
    operator browses as their account, so any read filtered to `owner` alone sees an empty or
    badly undercounted board. That single mismatch produced four separate production bugs on
    2026-08-04 (#909 · #914 · #917 and the Signal Log undercount), each fixed with its own ad-hoc
    merge. This is the shared implementation so there is no fifth.

    ⚠️ `__local__` is the SYSTEM tenant, not another person — merging it leaks nothing between
    users. A username is a person and is NEVER merged into someone else's read.
    """
    if owner is None:
        return None                                   # already unscoped — every tenant
    return [owner] if owner == LOCAL_DATA_OWNER else [owner, LOCAL_DATA_OWNER]


def symbol_scope(symbols: Collection[str] | None) -> list[str] | None:
    """Normalize a tenant SYMBOL filter for the shared logs. `None` = unscoped (system callers).

    🔴 THE COMPANION TO `board_owners`, FOR THE OTHER HALF OF THE PROBLEM. `board_owners` answers
    "whose rows" for a table that HAS an `owner` column. The sweep-written logs (`signal_events`,
    and `verdicts` rows stamped `LOCAL_DATA_OWNER`) span the UNION of every tenant's registry by
    design, so owner-scoping alone still shows a customer which symbols everyone else tracks.
    Filtering to the caller's tracked set is what makes the read theirs — the same shape
    `services/scanner.status` uses to turn the one shared snapshot into a per-tenant board.

    ⚠️ AN EMPTY COLLECTION MEANS NO SWEPT ROWS AND MUST NEVER DEGRADE TO "EVERYTHING". A new
    customer with an empty registry is exactly the caller most likely to hit this, and an `IN ()`
    built from an empty list is also invalid SQL — so every caller handles empty explicitly.
    """
    if symbols is None:
        return None
    return sorted({(s or "").upper() for s in symbols if s})


def board_scope_sql(
    owners: list[str] | None, scope: list[str] | None, params: list[Any]
) -> str | None:
    """WHERE fragment for a shared verdict read: MY rows, plus the SWEEP's rows on MY symbols.

    🔴 THE SCOPE APPLIES TO THE SYSTEM TENANT'S ROWS ONLY, AND THAT ASYMMETRY IS THE WHOLE POINT.
    A flat `symbol IN (…)` over the whole table also hides the caller's OWN on-demand runs — the
    operator types `AAPL` into the Opportunity engine without adding it to their registry, and
    their own verdict vanishes from their own log. Ownership already answers "is this mine"; the
    symbol filter is only needed for the rows nobody owns personally (the union sweep, stamped
    `LOCAL_DATA_OWNER`), which are the only ones that can name another tenant's universe.

    Appends bind values to `params` in fragment order — call it where the clause is emitted.
    """
    if not owners:
        return None                                   # unscoped read (system/internal callers)
    if scope is None:
        params.extend(owners)
        return "owner IN (" + ",".join("?" * len(owners)) + ")"
    parts = []
    mine = [o for o in owners if o != LOCAL_DATA_OWNER]
    if mine:                                          # my own runs — never symbol-filtered
        params.extend(mine)
        parts.append("owner IN (" + ",".join("?" * len(mine)) + ")")
    if LOCAL_DATA_OWNER in owners and scope:          # the sweep's rows — only my symbols
        params.append(LOCAL_DATA_OWNER)
        params.extend(scope)
        parts.append("(owner = ? AND symbol IN (" + ",".join("?" * len(scope)) + "))")
    if not parts:
        # Only reachable for a caller who IS the system tenant with an empty registry: there is
        # no "my own" half to fall back on, so the honest answer is no rows.
        return "0"
    return "(" + " OR ".join(parts) + ")"


def verdict_decisions(since: str | None = None, *,
                      owner: str | _Unscoped | _ScopeRequired = _SCOPE_REQUIRED
                      ) -> dict[tuple[str, str], str]:
    """The logged decision per `(SYMBOL, day)`: {("NQ", "2026-11-03"): "GO", …}.

    For the track-record replay (MAR-121): a recorded score of 0.40 or more is not a GO when a
    gate held it at WAIT, and only `verdicts` stores the decision. Same scope contract as
    `factor_votes_all`, so the two reads join row for row: `owner=<principal>` is that tenant's
    rows only, and `owner=db.UNSCOPED` is deduped to one row per `(day, symbol)`, the sweep's
    (`LOCAL_DATA_OWNER`) first."""
    if isinstance(owner, _ScopeRequired):
        raise ValueError(
            "verdict_decisions: pass `owner=` the caller's principal, or `owner=db.UNSCOPED` "
            "for a deliberate cross-tenant read. See docs/permissions.md §6c."
        )
    params: list = []
    if owner is UNSCOPED:
        sql = ("SELECT day, symbol, decision FROM ("
               "SELECT day, symbol, decision, ROW_NUMBER() OVER ("
               "PARTITION BY day, symbol ORDER BY (owner = ?) DESC, owner) AS rn FROM verdicts")
        params.append(LOCAL_DATA_OWNER)
        if since:
            sql += " WHERE day >= ?"
            params.append(since)
        sql += ") WHERE rn = 1"
    else:
        sql = "SELECT day, symbol, decision FROM verdicts WHERE owner = ?"
        params.append(str(owner))
        if since:
            sql += " AND day >= ?"
            params.append(since)
    with _db("tenant") as conn:
        rows = conn.execute(sql, params).fetchall()
    # A row with no decision is treated as absent, not as a held WAIT. `verdict_log_record` always
    # writes one, so this is defensive only.
    return {(str(r["symbol"]).upper(), str(r["day"])[:10]): str(r["decision"])
            for r in rows if r["decision"]}


def verdict_log_read(
    symbol: str | None = None, limit: int = 300, since: str | None = None,
    *, owner: str | None = LOCAL_DATA_OWNER, include_system: bool = False,
    symbols: ScopeArg = _SCOPE_REQUIRED,
) -> list[dict]:
    """Newest-first verdict rows, optionally filtered by symbol / date floor.

    `include_system=True` spans the caller's tenant AND the scanner's board (`board_owners`) —
    use it for anything presented as "the board" rather than "my own runs".

    🔴 **A read that reaches the sweep's rows must DECLARE a scope** (`include_system=True`, or
    `owner=None` which spans every tenant outright). Omitting `symbols` in either case raises —
    see `_resolve_scope`. A purely owner-scoped read needs nothing, because its rows are already
    somebody's.
    """
    sql = ("SELECT owner, ts, day, symbol, asset, decision, direction, score, "
           "conviction, confidence, untested_switches FROM verdicts")
    clauses, params = [], []
    owners = board_owners(owner) if include_system else ([owner] if owner is not None else None)
    scope = _resolve_scope(symbols, spans_system=owners is None or LOCAL_DATA_OWNER in owners,
                           fn="verdict_log_read")
    scoped = board_scope_sql(owners, scope, params)
    if scoped:
        clauses.append(scoped)
    if symbol:
        clauses.append("symbol = ?")
        params.append(symbol.upper())
    if since:
        clauses.append("day >= ?")
        params.append(since)
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    sql += " ORDER BY ts DESC LIMIT ?"
    params.append(limit)
    with _db("tenant") as conn:
        rows = conn.execute(sql, params).fetchall()
    out = [dict(r) for r in rows]
    for row in out:
        row["untested_switches"] = _parse_label(row.get("untested_switches"))
    return out


def _parse_label(raw: Any) -> dict | None:
    """The stored label as a dict. NULL or a bad value is `None`, never "tested"."""
    if not raw:
        return None
    try:
        value = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def operator_call_record(
    symbol: str, asset: str | None, direction: str, conviction: int | None, note: str | None,
    *, system_decision: str | None = None, system_direction: str | None = None,
    system_score: float | None = None, owner: str = LOCAL_DATA_OWNER,
) -> dict:
    """Record the OPERATOR's own call on a symbol, beside the system's read of the same day.

    The system's read is stored WITH it rather than joined later, because a verdict is upserted
    per day and re-evaluating would silently rewrite what the operator was actually looking at
    when they made the call. Agreement has to be scored against the read they SAW.

    ⚠️ Nothing in the signal path may read this table. A verdict that learns from the
    operator's overlay is a loop scoring itself on its own influence.
    """
    now = _now()
    day = now[:10]
    with _db("tenant") as conn:
        conn.execute(
            """INSERT INTO operator_calls (owner, ts, day, symbol, asset, direction,
               conviction, note, system_decision, system_direction, system_score)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(owner, day, symbol) DO UPDATE SET
               ts=excluded.ts, direction=excluded.direction, conviction=excluded.conviction,
               note=excluded.note, system_decision=excluded.system_decision,
               system_direction=excluded.system_direction, system_score=excluded.system_score""",
            (owner, now, day, symbol.upper(), asset, direction, conviction, note,
             system_decision, system_direction, system_score),
        )
    return {"ok": True, "day": day, "symbol": symbol.upper(), "direction": direction}


def operator_calls_read(
    symbol: str | None = None, limit: int = 300, since: str | None = None,
    *, owner: str | None = LOCAL_DATA_OWNER,
) -> list[dict]:
    """Newest-first operator calls, optionally filtered by symbol / date floor."""
    sql = ("SELECT ts, day, symbol, asset, direction, conviction, note, system_decision, "
           "system_direction, system_score FROM operator_calls")
    clauses, params = [], []
    if owner is not None:
        clauses.append("owner = ?")
        params.append(owner)
    if symbol:
        clauses.append("symbol = ?")
        params.append(symbol.upper())
    if since:
        clauses.append("day >= ?")
        params.append(since)
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    sql += " ORDER BY ts DESC LIMIT ?"
    params.append(limit)
    with _db("tenant") as conn:
        rows = conn.execute(sql, params).fetchall()
    return [dict(r) for r in rows]


def operator_calls_owner_counts() -> list[dict]:
    """Row counts per owner across the WHOLE journal — counts only, never call content.

    Reads are owner-scoped, and the owner is decided by how the caller authenticated: a browser
    session resolves to the username, a Bearer client to `token`, keyless to `__local__`. So a
    tenant holding no rows returns `[]`, which is byte-identical to a journal nobody has ever
    written to. This is what lets a caller tell those two apart instead of reporting a confident
    zero (box, 2026-08-04: a Bearer read said `n: 0` while `admin` held a real call).
    """
    with _db("tenant") as conn:
        rows = conn.execute(
            "SELECT owner, COUNT(*) AS n FROM operator_calls GROUP BY owner ORDER BY n DESC"
        ).fetchall()
    return [dict(r) for r in rows]


# --- signal events (append-only "issued at" log) --------------------------- #
def signal_event_record(
    symbol: str,
    asset: str | None,
    decision: str | None,
    direction: str | None,
    score: float | None,
    conviction: int | None,
    confidence: str | None,
    *,
    kind: str = "go",
    notified: bool = False,
    detail: str | None = None,
) -> int:
    """Append one issued-signal event (never upserts) and return its row id. `detail` is an
    optional JSON string (e.g. the entry-plan snapshot at issue time)."""
    now = _now()
    with _db("shared") as conn:
        cur = conn.execute(
            """INSERT INTO signal_events (ts, day, symbol, asset, kind, decision,
               direction, score, conviction, confidence, notified, detail)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (now, now[:10], symbol.upper(), asset, kind, decision, direction, score,
             conviction, confidence, 1 if notified else 0, detail),
        )
        return int(cur.lastrowid)


def signal_event_mark_notified(event_id: int) -> None:
    """Flag that a Telegram push went out for this issued signal."""
    with _db("shared") as conn:
        conn.execute("UPDATE signal_events SET notified = 1 WHERE id = ?", (event_id,))


def signal_events_read(
    symbol: str | None = None, limit: int = 200, since: str | None = None,
    *, symbols: ScopeArg = _SCOPE_REQUIRED,
) -> list[dict]:
    """Newest-first issued-signal events, optionally filtered by symbol / date floor.

    🔴 **SCOPE IS MANDATORY HERE — every row in this table is a swept row.** It has no `owner`
    column at all, because the sweep runs once over the union of every tenant's registry, so
    EVERY read of it spans everybody. Pass the caller's tracked set for a user-facing read, or
    `symbols=db.UNSCOPED` for a deliberate system read. Omitting it raises — see `_resolve_scope`
    and `docs/permissions.md` §6d.
    """
    sql = ("SELECT id, ts, day, symbol, asset, kind, decision, direction, score, "
           "conviction, confidence, notified, detail FROM signal_events")
    clauses, params = [], []
    # Always `spans_system`: there is no owner column, so no read of this table can be personal.
    scope = _resolve_scope(symbols, spans_system=True, fn="signal_events_read")
    if scope is not None:
        if not scope:
            return []                                 # tracks nothing → no rows, never unfiltered
        clauses.append("symbol IN (" + ",".join("?" * len(scope)) + ")")
        params.extend(scope)
    if symbol:
        clauses.append("symbol = ?")
        params.append(symbol.upper())
    if since:
        clauses.append("day >= ?")
        params.append(since)
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    sql += " ORDER BY id DESC LIMIT ?"
    params.append(limit)
    with _db("shared") as conn:
        rows = conn.execute(sql, params).fetchall()
    return [dict(r) for r in rows]


def signal_events_unclassified(
    *, kinds: tuple[str, ...], since_ts: str, after_id: int = 0, limit: int = 200,
    symbols: ScopeArg = _SCOPE_REQUIRED,
) -> list[dict]:
    """Issued-signal events the outcome tracker has NOT yet classified — no track and no
    `not_tracked` entry — issued at or after `since_ts`, OLDEST FIRST, one page after `after_id`.

    🔴 **A CURSOR, NOT A NEWEST-N WINDOW.** The tracker used to read `signal_events_read(limit=200)`
    — the newest 200 rows of every kind — so an outage or a burst that produced more than 200 rows
    between two cycles pushed the oldest out of the window before they were classified, and they
    were then neither tracked nor recorded: silently gone from a record that claims to hold every
    GO. Selecting by "not yet classified" instead means nothing can be evicted; paging by id keeps
    each read bounded. Same mandatory scope as `signal_events_read` (§6d) — the tracker passes
    `UNSCOPED`, deliberately.
    """
    scope = _resolve_scope(symbols, spans_system=True, fn="signal_events_unclassified")
    sql = ("SELECT e.id, e.ts, e.day, e.symbol, e.asset, e.kind, e.decision, e.direction, "
           "e.score, e.conviction, e.confidence, e.notified, e.detail FROM signal_events e "
           "WHERE e.id > ? AND e.ts >= ? AND e.kind IN (" + ",".join("?" * len(kinds)) + ") "
           "AND NOT EXISTS (SELECT 1 FROM signal_tracks t WHERE t.signal_event_id = e.id) "
           "AND NOT EXISTS (SELECT 1 FROM signal_track_skips s WHERE s.signal_event_id = e.id)")
    params: list = [int(after_id), since_ts, *kinds]
    if scope is not None:
        if not scope:
            return []
        sql += " AND e.symbol IN (" + ",".join("?" * len(scope)) + ")"
        params.extend(scope)
    sql += " ORDER BY e.id ASC LIMIT ?"
    params.append(int(limit))
    with _db("ledger", "shared") as conn:
        return [dict(r) for r in conn.execute(sql, params).fetchall()]


# --- signal-fleet run log (Overseer audit) --------------------------------- #
def fleet_run_record(
    symbol: str, asset: str | None, *, decision: str | None = None,
    direction: str | None = None, score: float | None = None, actions: int = 0,
    proposals: int = 0, breaches: int = 0, detail: str | None = None,
    owner: str = LOCAL_DATA_OWNER,
) -> int:
    """Append one orchestrator run to the Overseer audit trail; returns the row id. `detail`
    is the full run JSON (trace, proposals, overseer). Append-only — never upserts."""
    now = _now()
    with _db("tenant") as conn:
        cur = conn.execute(
            """INSERT INTO fleet_runs (owner, ts, day, symbol, asset, decision, direction,
               score, actions, proposals, breaches, detail)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (owner, now, now[:10], symbol.upper(), asset, decision, direction, score,
             int(actions), int(proposals), int(breaches), detail),
        )
        return int(cur.lastrowid)


def fleet_runs_read(symbol: str | None = None, limit: int = 100,
                    since: str | None = None, *,
                    owner: str | None = LOCAL_DATA_OWNER) -> list[dict]:
    """Newest-first fleet runs, optionally filtered by symbol / `YYYY-MM-DD` date floor."""
    sql = ("SELECT id, owner, ts, day, symbol, asset, decision, direction, score, actions, "
           "proposals, breaches, detail FROM fleet_runs")
    clauses, params = [], []
    if owner is not None:
        clauses.append("owner = ?")
        params.append(owner)
    if symbol:
        clauses.append("symbol = ?")
        params.append(symbol.upper())
    if since:
        clauses.append("day >= ?")
        params.append(since)
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    sql += " ORDER BY id DESC LIMIT ?"
    params.append(limit)
    with _db("tenant") as conn:
        return [dict(r) for r in conn.execute(sql, params).fetchall()]


# --- entry-zone watches (Track 3 — the entry-zone monitor) ----------------- #
def entry_watch_add(watch: dict) -> None:
    """Insert one entry watch (id supplied by the caller)."""
    now = _now()
    with _db("tenant") as conn:
        conn.execute(
            "INSERT INTO entry_watches (id, owner, created_at, updated_at, symbol, asset, "
            "direction, zone_low, zone_high, stop, target, target2, status, last_price, "
            "triggered_at, note, seen_low, seen_high, seed_ts) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (watch["id"], watch.get("owner") or LOCAL_DATA_OWNER, now, now,
             watch["symbol"], watch.get("asset"),
             watch["direction"], watch["zone_low"], watch["zone_high"],
             watch.get("stop"), watch.get("target"), watch.get("target2"),
             watch.get("status", "waiting"),
             watch.get("last_price"), watch.get("triggered_at"), watch.get("note"),
             watch.get("seen_low"), watch.get("seen_high"), watch.get("seed_ts")),
        )


def entry_watches_list(
    status: str | None = None, *, owner: str | None = None
) -> list[dict]:
    """All entry watches, newest first; optionally filtered to one status."""
    clauses: list[str] = []
    params: list[Any] = []
    if status:
        clauses.append("status=?")
        params.append(status)
    if owner is not None:
        clauses.append("owner=?")
        params.append(owner)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with _db("tenant") as conn:
        rows = conn.execute(
            "SELECT * FROM entry_watches" + where + " ORDER BY created_at DESC", params,
        ).fetchall()
    return [dict(r) for r in rows]


def entry_watch_update(
    watch_id: str, *, owner: str | None = None, **fields
) -> None:
    """Patch a watch's mutable fields (status/last_price/triggered_at); bumps updated_at."""
    allowed = {"status", "last_price", "triggered_at", "closed_at",
               "zone_low", "zone_high", "stop", "target", "seen_low", "seen_high", "trigger_ts",
               "bars_through"}
    sets = {k: v for k, v in fields.items() if k in allowed}
    if not sets:
        return
    cols = ", ".join(f"{k}=?" for k in sets)
    owner_clause = "" if owner is None else " AND owner=?"
    params = [*sets.values(), _now(), watch_id]
    if owner is not None:
        params.append(owner)
    with _db("tenant") as conn:
        conn.execute(
            f"UPDATE entry_watches SET {cols}, updated_at=? WHERE id=?{owner_clause}",
            params,
        )


def entry_watch_delete(watch_id: str, *, owner: str = LOCAL_DATA_OWNER) -> bool:
    with _db("tenant") as conn:
        cur = conn.execute(
            "DELETE FROM entry_watches WHERE id=? AND owner=?", (watch_id, owner)
        )
    return cur.rowcount > 0


# --- outcome tracker: tracks + the tamper-evident event ledger ------------- #

_TRACK_COLS = ("id", "signal_event_id", "fill_model", "symbol", "asset", "direction",
               "zone_low", "zone_high", "stop", "original_stop", "target", "target2",
               "status", "entry_price", "exit_price", "last_price", "breakeven",
               "bars_seen", "last_seen_day", "score", "conviction", "confidence",
               "issued_at", "signal_price", "opened_at", "triggered_at", "trigger_ts",
               "closed_at", "bars_through")

#: Columns a running track may legitimately change. Everything else — the symbol, the
#: direction, the published levels, the issue timestamp — is frozen at open: those are the
#: facts the record is a record OF, and a code path that can rewrite them is the one thing a
#: tamper-evident ledger cannot compensate for.
_TRACK_MUTABLE = frozenset({"status", "stop", "entry_price", "exit_price", "last_price",
                            "breakeven", "bars_seen", "last_seen_day", "triggered_at",
                            "trigger_ts", "closed_at", "bars_through"})


def signal_track_add(track: dict) -> bool:
    """Insert one tracked position. Idempotent on `(signal_event_id, fill_model)` so a
    re-scan of the same issued signal can never double-track it. True when a row landed."""
    vals = tuple(track.get(c) for c in _TRACK_COLS)
    with _db("shared") as conn:
        cur = conn.execute(
            "INSERT OR IGNORE INTO signal_tracks (" + ", ".join(_TRACK_COLS) + ") "
            "VALUES (" + ", ".join("?" for _ in _TRACK_COLS) + ")", vals)
        return cur.rowcount > 0


def signal_tracks_open(tracks: list[tuple[dict, dict]]) -> int:
    """Insert an issued signal's tracked positions AND each one's `opened` chain event, all in ONE
    transaction. `tracks` is `[(track_row, event_body), …]` — one per fill model.

    Separate writes (the previous shape) could leave a track with no event in the chain if the
    process died between them — a position outside the tamper-evident record — or open one fill
    model and not the other, after which the signal counted as tracked and the missing arm was
    never retried. All or nothing closes both. Idempotent on `(signal_event_id, fill_model)`: an
    event is written only for a row the insert actually created. Returns rows created."""
    created = 0
    with _db("ledger", "shared") as conn:
        conn.execute("BEGIN IMMEDIATE")
        for track, body in tracks:
            vals = tuple(track.get(c) for c in _TRACK_COLS)
            cur = conn.execute(
                "INSERT OR IGNORE INTO signal_tracks (" + ", ".join(_TRACK_COLS) + ") "
                "VALUES (" + ", ".join("?" for _ in _TRACK_COLS) + ")", vals)
            if cur.rowcount > 0:
                _chain_append(conn, track["id"], "opened", body)
                created += 1
    return created


def signal_track_skip(skip: dict, event_body: dict) -> bool:
    """Record that an issued GO was NOT tracked, and why — the skip row and its `not_tracked`
    chain event in ONE transaction. Idempotent on `signal_event_id`. True when newly recorded."""
    with _db("ledger") as conn:
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.execute(
            "INSERT OR IGNORE INTO signal_track_skips (signal_event_id, symbol, direction, "
            "reason, issued_at, recorded_at) VALUES (?, ?, ?, ?, ?, ?)",
            (skip["signal_event_id"], skip["symbol"], skip.get("direction"), skip["reason"],
             skip.get("issued_at"), _now()))
        if cur.rowcount <= 0:
            return False
        _chain_append(conn, f"sig:{skip['signal_event_id']}", "not_tracked", event_body)
        return True


def signal_track_skipped_ids() -> set[int]:
    """The `signal_events.id`s already recorded as not tracked — the opener's second dedupe set."""
    with _db("ledger") as conn:
        rows = conn.execute("SELECT signal_event_id FROM signal_track_skips").fetchall()
    return {int(r[0]) for r in rows}


def signal_track_coverage(symbol: str | None = None) -> dict:
    """How many issued GOs the record holds: tracked, and not tracked by reason.

    Counts DISTINCT issued signals, not tracks — each tracked signal has one track per fill
    model, and counting tracks would double the number a reader compares against."""
    tracked_sql = ("SELECT COUNT(DISTINCT signal_event_id) FROM signal_tracks "
                   "WHERE signal_event_id IS NOT NULL")
    skips_sql = "SELECT reason, COUNT(*) AS n FROM signal_track_skips"
    params: list = []
    if symbol:
        tracked_sql += " AND symbol = ?"
        skips_sql += " WHERE symbol = ?"
        params.append(symbol.upper())
    skips_sql += " GROUP BY reason"
    with _db("ledger", "shared") as conn:
        tracked = int(conn.execute(tracked_sql, params).fetchone()[0] or 0)
        not_tracked = {r["reason"]: int(r["n"])
                       for r in conn.execute(skips_sql, params).fetchall()}
    return {"tracked": tracked, "not_tracked": dict(sorted(not_tracked.items())),
            "on_record": tracked + sum(not_tracked.values())}


def signal_track_counts(symbol: str | None = None) -> list[dict]:
    """Track counts over the WHOLE table, grouped by `(fill_model, status, filled)`.

    The summary used to aggregate `signal_tracks_list(limit=1000)` in Python — newest first —
    so past ~500 issued signals every headline number would have silently described only the
    most recent ones: the record filtered to a window nobody chose. Aggregating in SQL has no
    window, and it stays one indexed scan as the table grows."""
    sql = ("SELECT fill_model, status, (entry_price IS NOT NULL) AS filled, COUNT(*) AS n "
           "FROM signal_tracks")
    params: list = []
    if symbol:
        sql += " WHERE symbol = ?"
        params.append(symbol.upper())
    sql += " GROUP BY fill_model, status, filled"
    with _db("shared") as conn:
        return [{"fill_model": r["fill_model"], "status": r["status"],
                 "filled": bool(r["filled"]), "n": int(r["n"])}
                for r in conn.execute(sql, params).fetchall()]


def signal_track_record_by_symbol(symbols: list[str]) -> dict[str, dict]:
    """`signal_track_counts` and `signal_track_coverage` for MANY symbols in two grouped queries.

    For surfaces that show one record line per symbol (the briefing): calling the single-symbol
    reads per card would be 2×N queries. Same whole-table aggregation, same upper-cased key —
    only grouped by symbol. A symbol with nothing on record is simply absent from the result.
    `{SYM: {"counts": [{fill_model, status, filled, n}], "tracked": int, "not_tracked": int}}`.
    """
    syms = sorted({str(s).upper() for s in symbols if str(s or "").strip()})
    if not syms:
        return {}
    marks = ",".join("?" * len(syms))
    out: dict[str, dict] = {}

    def _row(sym: str) -> dict:
        return out.setdefault(sym, {"counts": [], "tracked": 0, "not_tracked": 0})

    with _db("ledger", "shared") as conn:
        for r in conn.execute(
                "SELECT symbol, fill_model, status, (entry_price IS NOT NULL) AS filled, "
                f"COUNT(*) AS n FROM signal_tracks WHERE symbol IN ({marks}) "
                "GROUP BY symbol, fill_model, status, filled", syms).fetchall():
            _row(r["symbol"])["counts"].append(
                {"fill_model": r["fill_model"], "status": r["status"],
                 "filled": bool(r["filled"]), "n": int(r["n"])})
        for r in conn.execute(
                "SELECT symbol, COUNT(DISTINCT signal_event_id) AS n FROM signal_tracks "
                f"WHERE signal_event_id IS NOT NULL AND symbol IN ({marks}) GROUP BY symbol",
                syms).fetchall():
            _row(r["symbol"])["tracked"] = int(r["n"])
        for r in conn.execute(
                "SELECT symbol, COUNT(*) AS n FROM signal_track_skips "
                f"WHERE symbol IN ({marks}) GROUP BY symbol", syms).fetchall():
            _row(r["symbol"])["not_tracked"] = int(r["n"])
    return out


def track_chain_started_at() -> str | None:
    """The timestamp of the ledger's first event, or None for an empty ledger — the record's own
    start. An issued GO older than this PREDATES the record; it is not missing from it."""
    with _db("ledger") as conn:
        row = conn.execute(
            "SELECT ts FROM signal_track_events ORDER BY seq ASC LIMIT 1").fetchone()
    return row["ts"] if row else None


def signal_track_update(track_id: str, **fields) -> None:
    """Update the mutable state of a running track. Any immutable column is rejected loudly
    rather than silently dropped — a caller trying to rewrite a published level is a bug, and
    a silent no-op would leave the ledger and the track disagreeing with nobody the wiser."""
    bad = set(fields) - _TRACK_MUTABLE
    if bad:
        raise ValueError(f"signal_tracks columns are frozen after open: {sorted(bad)}")
    if not fields:
        return
    sets = ", ".join(f"{k} = ?" for k in fields)
    with _db("shared") as conn:
        conn.execute(f"UPDATE signal_tracks SET {sets} WHERE id = ?",
                     (*fields.values(), track_id))


def signal_tracks_list(status: str | None = None, symbol: str | None = None,
                       open_only: bool = False, limit: int = 500) -> list[dict]:
    """Tracked positions, newest first. `open_only` selects the still-running statuses."""
    sql = "SELECT " + ", ".join(_TRACK_COLS) + " FROM signal_tracks"
    clauses, params = [], []
    if status:
        clauses.append("status = ?")
        params.append(status)
    if open_only:
        clauses.append("status IN ('waiting', 'triggered', 'target1_hit')")
    if symbol:
        clauses.append("symbol = ?")
        params.append(symbol.upper())
    if clauses:
        sql += " WHERE " + " AND ".join(clauses)
    sql += " ORDER BY rowid DESC LIMIT ?"
    params.append(limit)
    with _db("shared") as conn:
        return [dict(r) for r in conn.execute(sql, params).fetchall()]


def signal_track_event_ids() -> set[int]:
    """The `signal_events.id`s already tracked — the dedupe set for the opener."""
    with _db("shared") as conn:
        rows = conn.execute(
            "SELECT DISTINCT signal_event_id FROM signal_tracks "
            "WHERE signal_event_id IS NOT NULL").fetchall()
    return {int(r[0]) for r in rows}


def track_event_append(track_id: str, kind: str, body: dict) -> dict:
    """Append one hash-chained lifecycle event and return its chain fields.

    The sequence number, the link to the previous hash, and the INSERT happen inside a single
    IMMEDIATE transaction: two concurrent writers (the scheduler and a manual sweep) reading
    the same head would otherwise both chain onto it and produce two rows claiming the same
    `prev_hash`, which verification would correctly — but confusingly — report as tampering.
    """
    with _db("ledger") as conn:
        conn.execute("BEGIN IMMEDIATE")
        return _chain_append(conn, track_id, kind, body)


def _chain_append(conn, track_id: str, kind: str, body: dict) -> dict:
    """Append one chain event on a connection that already holds an IMMEDIATE transaction.
    The head read, the link and the INSERT must share that transaction (see
    `track_event_append`); a caller that writes a row beside its event puts both in it."""
    from tracker import chain
    payload = dict(body)
    row = conn.execute(
        "SELECT seq, hash FROM signal_track_events ORDER BY seq DESC LIMIT 1").fetchone()
    seq = (int(row["seq"]) + 1) if row else 1
    prev = row["hash"] if row else chain.GENESIS
    ts = _now()
    full = {"ts": ts, "track_id": track_id, "kind": kind, "payload": payload}
    linked = chain.link(seq, prev, full)
    conn.execute(
        "INSERT INTO signal_track_events (seq, ts, track_id, kind, body, prev_hash, hash) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        (seq, ts, track_id, kind, json.dumps(payload, sort_keys=True, default=str),
         linked["prev_hash"], linked["hash"]))
    return {**linked, "ts": ts}


def track_events_read(track_id: str | None = None, limit: int | None = None) -> list[dict]:
    """Lifecycle events in chain order (ascending `seq`). Unfiltered and unlimited by default
    because that is what verification needs — a partial slice cannot be chain-verified, so
    `verify_track_chain` never passes either argument."""
    sql = "SELECT seq, ts, track_id, kind, body, prev_hash, hash FROM signal_track_events"
    params: list = []
    if track_id:
        sql += " WHERE track_id = ?"
        params.append(track_id)
    sql += " ORDER BY seq ASC"
    if limit is not None:
        sql += " LIMIT ?"
        params.append(limit)
    with _db("ledger") as conn:
        rows = [dict(r) for r in conn.execute(sql, params).fetchall()]
    for r in rows:
        try:
            r["payload"] = json.loads(r["body"]) if r.get("body") else {}
        except (ValueError, TypeError):
            r["payload"] = {}
    return rows


def verify_track_chain() -> dict:
    """Re-derive every hash in the ledger. `{ok, length, head, broken_at, reason}`.

    Always verifies the WHOLE chain — a per-track slice is not a chain (its rows link through
    events belonging to other tracks), so verifying one would compare hashes that were never
    meant to be adjacent and report a break that is not one.
    """
    from tracker import chain
    rows = track_events_read()
    return chain.verify(
        rows,
        body_of=lambda r: {"ts": r["ts"], "track_id": r["track_id"], "kind": r["kind"],
                           "payload": r.get("payload") or {}})


# --- trade-outcome ledger (learning-layer Phase 0) ------------------------- #

_OUTCOME_COLS = ("source", "ref", "symbol", "asset", "direction", "entry_price",
                 "exit_price", "stop", "target", "barrier", "pnl_pct",
                 "entry_ts", "exit_ts", "detail")


def trade_outcome_record(row: dict) -> bool:
    """Append one labeled trade outcome. Idempotent on `(source, ref)` — a re-sync of an
    already-recorded close is a no-op. `detail` is JSON-encoded if a dict/list is passed.
    Returns True when a new row was inserted, False when it already existed."""
    detail = row.get("detail")
    if isinstance(detail, (dict, list)):
        detail = json.dumps(detail)
    vals = (row.get("source"), row.get("ref"), row.get("symbol"), row.get("asset"),
            row.get("direction"), row.get("entry_price"), row.get("exit_price"),
            row.get("stop"), row.get("target"), row.get("barrier"), row.get("pnl_pct"),
            row.get("entry_ts"), row.get("exit_ts"), detail)
    with _db("shared") as conn:
        cur = conn.execute(
            "INSERT OR IGNORE INTO trade_outcomes (ts, " + ", ".join(_OUTCOME_COLS) + ") "
            "VALUES (?, " + ", ".join("?" for _ in _OUTCOME_COLS) + ")",
            (_now(), *vals),
        )
        return cur.rowcount > 0


def trade_outcomes_list(asset: str | None = None, source: str | None = None,
                        since: str | None = None) -> list[dict]:
    """Labeled trade outcomes, oldest first; optionally filtered by asset / source / `ts` since."""
    clauses: list[str] = []
    params: list = []
    if asset:
        clauses.append("asset=?")
        params.append(asset)
    if source:
        clauses.append("source=?")
        params.append(source)
    if since:
        clauses.append("ts>=?")
        params.append(since)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with _db("shared") as conn:
        rows = conn.execute(
            "SELECT * FROM trade_outcomes" + where + " ORDER BY id", params,
        ).fetchall()
    return [dict(r) for r in rows]


def trade_outcome_refs(source: str) -> set[str]:
    """The set of already-recorded `ref`s for a source — lets a sync skip known closes cheaply."""
    with _db("shared") as conn:
        rows = conn.execute(
            "SELECT ref FROM trade_outcomes WHERE source=?", (source,),
        ).fetchall()
    return {r[0] for r in rows}


# --- meta-labeler models (learning-layer Phase 1) -------------------------- #

def meta_model_save(asset: str, kind: str, model: dict) -> None:
    """Upsert the trained meta-model JSON for an (asset, kind). `auc`/`n` are denormalized for
    cheap listing; `model` holds the full JSON (coef/intercept/features/CV)."""
    auc = ((model.get("cv") or {}).get("auc")) if isinstance(model, dict) else None
    with _db("shared") as conn:
        conn.execute(
            "INSERT OR REPLACE INTO meta_models (asset, kind, created_at, n, auc, model) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (asset, kind, _now(), model.get("n") if isinstance(model, dict) else None,
             auc, json.dumps(model)),
        )


def meta_model_get(asset: str, kind: str) -> dict | None:
    """The persisted meta-model for an (asset, kind), or None if never trained."""
    with _db("shared") as conn:
        row = conn.execute(
            "SELECT model FROM meta_models WHERE asset=? AND kind=?", (asset, kind),
        ).fetchone()
    return json.loads(row[0]) if row else None


def meta_models_all() -> list[dict]:
    """Lightweight listing of every trained meta-model: [{asset, kind, created_at, n, auc}]."""
    with _db("shared") as conn:
        rows = conn.execute(
            "SELECT asset, kind, created_at, n, auc FROM meta_models ORDER BY asset, kind",
        ).fetchall()
    return [dict(r) for r in rows]


# --- user price alerts ----------------------------------------------------- #
def price_alert_add(alert: dict) -> None:
    """Insert one price alert (id supplied by the caller)."""
    now = _now()
    with _db("tenant") as conn:
        conn.execute(
            "INSERT INTO price_alerts (id, owner, created_at, updated_at, symbol, asset, op, "
            "threshold, label, repeat, enabled, armed, last_price, fire_count, "
            "kind, param, last_state) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (alert["id"], alert.get("owner") or LOCAL_DATA_OWNER, now, now,
             alert["symbol"], alert.get("asset"), alert.get("op") or "",
             alert.get("threshold") or 0.0, alert.get("label"),
             1 if alert.get("repeat") else 0, 1 if alert.get("enabled", True) else 0,
             1 if alert.get("armed", True) else 0, alert.get("last_price"), 0,
             alert.get("kind", "price"), alert.get("param"), alert.get("last_state")),
        )


def price_alerts_list(
    enabled_only: bool = False, *, owner: str | None = None
) -> list[dict]:
    """All price alerts, newest first; optionally only the enabled ones."""
    clauses: list[str] = []
    params: list[Any] = []
    if enabled_only:
        clauses.append("enabled=1")
    if owner is not None:
        clauses.append("owner=?")
        params.append(owner)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with _db("tenant") as conn:
        rows = conn.execute(
            "SELECT * FROM price_alerts" + where + " ORDER BY created_at DESC",
            params,
        ).fetchall()
    return [dict(r) for r in rows]


def price_alert_update(
    alert_id: str, *, owner: str | None = None, **fields
) -> bool:
    """Patch a price alert's mutable fields; bumps updated_at."""
    allowed = {"enabled", "armed", "last_price", "last_fired_at", "fire_count",
               "op", "threshold", "label", "repeat", "last_state"}
    sets = {k: v for k, v in fields.items() if k in allowed}
    if not sets:
        return False
    cols = ", ".join(f"{k}=?" for k in sets)
    owner_clause = "" if owner is None else " AND owner=?"
    params = [*sets.values(), _now(), alert_id]
    if owner is not None:
        params.append(owner)
    with _db("tenant") as conn:
        cur = conn.execute(
            f"UPDATE price_alerts SET {cols}, updated_at=? WHERE id=?{owner_clause}",
            params,
        )
    return cur.rowcount > 0


def price_alert_delete(alert_id: str, *, owner: str = LOCAL_DATA_OWNER) -> bool:
    with _db("tenant") as conn:
        cur = conn.execute(
            "DELETE FROM price_alerts WHERE id=? AND owner=?", (alert_id, owner)
        )
    return cur.rowcount > 0


# --- reset produced data (start-fresh baseline) ---------------------------- #
# Tables the SYSTEM produces (signals / bridge logs). Wiped by a reset.
# NOT listed (kept): users, watchlist, alerts, kv-settings — and the separate bars.db
# (imported price history) is never touched by this module at all.
#
# 🔴 THE OUTCOME RECORD IS NOT PRODUCED DATA AND A RESET NEVER TOUCHES IT (2026-09-26).
# `signal_tracks`, `signal_track_events`, `signal_track_skips` and the tracker's own
# `trade_outcomes` rows (source 'auto_signal') used to be wiped here, "for a clean baseline".
# That is exactly what the product may never do: the track record "can never be filtered to
# flatter — no surface may … start its clock at a convenient date" (CLAUDE.md), and a reset
# button that restarts the chain from GENESIS is that, with a confirm dialog. The chain's
# events carry the published levels themselves, so they stay meaningful after `signal_events`
# is wiped, and AUTOINCREMENT ids mean a new signal can never collide with an old track.
# The append-only triggers would refuse the DELETE anyway; this list is where the intent lives.
_PRODUCED_TABLES = ("verdicts", "signal_events", "factor_votes", "entry_watches",
                    "approval_ledger", "ea_events", "ea_polls", "tv_signals",
                    "trade_outcomes", "meta_models")
#: The `trade_outcomes` source that belongs to the outcome record — kept by a reset.
_RECORD_OUTCOME_SOURCE = "auto_signal"
# kv keys that hold produced *state* (dedup sets, cached scan output). Cleared so today's
# standing GOs re-log/re-notify fresh against the new baseline. Settings keys are kept.
_PRODUCED_KV_KEYS = ("notify:last_go_symbols", "notify:last_swing_symbols",
                     "signal_log:last_go_symbols", "signal_log:last_swing_keys",
                     "scanner:latest")


def reset_produced_data(*, include_snapshots: bool = True) -> dict:
    """Wipe system-produced data for a clean forward-monitoring baseline, in ONE
    transaction. Keeps accounts/watchlist/alerts/settings and the outcome record (see
    `_PRODUCED_TABLES`); never touches bars.db (imported price history). Returns
    {table: rows_deleted}. `include_snapshots` also clears the vol/regime snapshot history."""
    tables = list(_PRODUCED_TABLES) + (["snapshots"] if include_snapshots else [])
    removed: dict[str, int] = {}
    with _db("ops", "shared", "tenant") as conn:
        for t in tables:
            if t == "trade_outcomes":
                cur = conn.execute("DELETE FROM trade_outcomes WHERE source IS NOT ?",
                                   (_RECORD_OUTCOME_SOURCE,))
            else:
                cur = conn.execute(f"DELETE FROM {t}")  # noqa: S608 — fixed allowlist
            removed[t] = cur.rowcount
        placeholders = ",".join("?" * len(_PRODUCED_KV_KEYS))
        kv_cleared = conn.execute(
            f"DELETE FROM kv WHERE key IN ({placeholders})",  # noqa: S608 — fixed allowlist
            _PRODUCED_KV_KEYS,
        ).rowcount
    removed["kv_state_keys"] = kv_cleared
    return removed


# --- diagnostics (/doctor) ------------------------------------------------- #
def stats() -> dict:
    """DB health for /doctor: path, existence, writability, row counts per table,
    and the recorded snapshot series. Opening `_db()` also exercises a write (it
    creates tables / sets WAL), so a read-only filesystem surfaces as
    writable=False rather than raising."""
    path = Path(get_settings().db_path)
    out: dict = {"path": str(path), "exists": path.exists()}
    try:
        with _db("auth", "ops", "shared", "tenant") as conn:
            out["counts"] = {
                t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                for t in ("watchlist", "snapshots", "users", "alerts", "kv")
            }
            out["series"] = [
                r[0] for r in conn.execute("SELECT DISTINCT series FROM snapshots").fetchall()
            ]
        out["writable"] = True
    except Exception as exc:  # noqa: BLE001 — report the failure, don't raise
        out["writable"] = False
        # The class names the failure; the message (a sqlite error can quote SQL or a path) goes
        # to the log, never the /doctor payload — CLAUDE.md § Error handling.
        logging.getLogger(__name__).warning("db stats failed: %s", exc, exc_info=exc)
        out["error"] = type(exc).__name__
    return out


# --- Per-account usage counters (services/metering.py) ----------------------------------


def usage_bump(owner: str, capability: str, window_start: str, cost: int = 1) -> int:
    """Add `cost` to this (owner, capability, window) and return the resulting total.

    🔴 ATOMIC BY CONSTRUCTION, NOT BY CONVENTION. A read-then-write would let two concurrent
    requests both read `used = limit - 1` and both proceed, which is precisely the race a quota
    exists to stop — and the repo already carries a `threading.Lock` for that shape on shared kv.
    Here the UPSERT does the arithmetic inside SQLite, and the follow-up SELECT runs in the SAME
    transaction, which holds the WAL write lock from the UPSERT until commit — so no other writer
    can interleave between the increment and the read of its result.

    Returns the post-increment total so the caller can decide whether it was allowed. A caller
    that refuses must hand the cost back with a negative `cost` — see `metering.consume`.
    """
    with _db("tenant") as conn:
        return _usage_bump_in(conn, owner, capability, window_start, cost)


def _usage_bump_in(conn, owner: str, capability: str, window_start: str, cost: int) -> int:
    """`usage_bump` inside the caller's transaction (`futures_sim_charge`)."""
    conn.execute(
        "INSERT INTO usage_counters (owner, capability, window_start, used, updated_at) "
        "VALUES (?,?,?,?,?) "
        "ON CONFLICT(owner, capability, window_start) "
        "DO UPDATE SET used = used + excluded.used, updated_at = excluded.updated_at",
        (owner, capability, window_start, int(cost), _now()))
    row = conn.execute(
        "SELECT used FROM usage_counters "
        "WHERE owner = ? AND capability = ? AND window_start = ?",
        (owner, capability, window_start)).fetchone()
    return int(row["used"]) if row else 0


def usage_event_record(owner: str, capability: str, feature: str, window_start: str,
                       cost: int) -> None:
    """Append one signed charge to the attribution ledger. Best-effort — a recording failure
    must never sink a charge that already landed (the `llm_usage_record` contract).

    A REFUND passes a negative `cost` under the SAME feature, so "charged then refunded" nets to
    zero while both halves stay on the record. Nothing here decides anything; it only explains
    the counter that does.
    """
    try:
        with _db("tenant") as conn:
            _usage_event_in(conn, owner, capability, feature, window_start, cost)
    except Exception:  # noqa: BLE001 — accounting detail, never a request's problem
        pass


def _usage_event_in(conn, owner: str, capability: str, feature: str, window_start: str,
                    cost: int) -> None:
    """`usage_event_record` inside the caller's transaction (`futures_sim_charge`)."""
    now = datetime.now(UTC)
    conn.execute(
        "INSERT INTO usage_events (ts, day, owner, capability, feature, cost, "
        "window_start) VALUES (?,?,?,?,?,?,?)",
        (now.replace(microsecond=0).isoformat().replace("+00:00", "Z"),
         now.date().isoformat(), owner, capability, feature, int(cost), window_start))


def usage_attribution(window_start: str, *,
                      owner: str | _Unscoped | _ScopeRequired = _SCOPE_REQUIRED) -> list[dict]:
    """What spent the allowance in one window: [{capability, feature, charges, refunds, net,
    last_ts}, …], biggest net spender first.

    🔴 **SCOPE IS MANDATORY**, the `llm_usage_summary` / `signal_events_read` contract. This is
    per-tenant cost data, so omitting scope raises rather than defaulting to a system-wide read —
    the exact silent default that leaked every account's LLM spend before #1053.

    `charges` counts only the positive rows and `refunds` the negative ones, so a capability that
    was charged and handed back reads `charges: 1, refunds: 1, net: 0` — visibly different from
    one that never charged at all.
    """
    if isinstance(owner, _ScopeRequired):
        raise TypeError(
            "usage_attribution: pass owner='<username>' for one tenant, or owner=db.UNSCOPED "
            "for a deliberate system-wide read")
    clauses = ["window_start = ?"]
    params_list: list[object] = [window_start]
    if not isinstance(owner, _Unscoped):
        clauses.append("owner = ?")
        params_list.append(owner)
    where = "WHERE " + " AND ".join(clauses)
    with _db("tenant") as conn:
        rows = conn.execute(
            f"""SELECT capability, feature,
                       COALESCE(SUM(CASE WHEN cost > 0 THEN cost ELSE 0 END), 0) AS charges,
                       COALESCE(-SUM(CASE WHEN cost < 0 THEN cost ELSE 0 END), 0) AS refunds,
                       COALESCE(SUM(cost), 0) AS net,
                       MAX(ts) AS last_ts
                  FROM usage_events {where}
                 GROUP BY capability, feature
                 ORDER BY net DESC, charges DESC""",
            tuple(params_list)).fetchall()
    return [{"capability": r["capability"], "feature": r["feature"],
             "charges": int(r["charges"]), "refunds": int(r["refunds"]),
             "net": int(r["net"]), "last_ts": r["last_ts"]} for r in rows]


def usage_read(owner: str, window_start: str) -> dict[str, int]:
    """`capability -> used` for one tenant's current window. Scoped in the WHERE clause, so a
    tenant can never read another's spend."""
    with _db("tenant") as conn:
        rows = conn.execute(
            "SELECT capability, used FROM usage_counters WHERE owner = ? AND window_start = ?",
            (owner, window_start)).fetchall()
    return {r["capability"]: int(r["used"]) for r in rows}


def usage_prune(before_window: str) -> int:
    """Drop counters for windows that closed before `before_window`; returns rows removed.

    Counters are per-window, so without this the table grows forever — one row per tenant per
    capability per window. Nothing reads a closed window (a quota is about the CURRENT one), so
    this is pure housekeeping and safe to run at any time."""
    with _db("tenant") as conn:
        cur = conn.execute("DELETE FROM usage_counters WHERE window_start < ?", (before_window,))
        # The attribution ledger is per-window too, and it grows FASTER than the counters (one
        # row per charge, not one per capability). Pruned on the same schedule so explaining a
        # window and enforcing it retire together.
        conn.execute("DELETE FROM usage_events WHERE window_start < ?", (before_window,))
    return cur.rowcount


# --- NQ/MNQ research simulation runs (services/futures_sim.py) -------------------------------
#: Lifecycle statuses. `running` and `charged` hold the attempt's lease; `completed` and `failed`
#: are terminal for the run; `quota_refused` and `interrupted` end only the attempt.
FUTURES_SIM_TERMINAL = ("completed", "failed")
_FUTURES_SIM_HELD = ("running", "charged")


def _futures_sim_events(conn, owner: str, run_id: str) -> list[dict]:
    rows = conn.execute(
        "SELECT seq, attempt, status, body, created_at FROM futures_sim_events "
        "WHERE owner = ? AND run_id = ? ORDER BY seq", (owner, run_id)).fetchall()
    return [{"seq": r["seq"], "attempt": r["attempt"], "status": r["status"],
             "body": json.loads(r["body"]), "created_at": r["created_at"]} for r in rows]


def futures_sim_lookup(owner: str, idempotency_key: str) -> dict | None:
    """`{run_id, input_sha256}` of `owner`'s run under this key, or None."""
    with _db("tenant") as conn:
        row = conn.execute(
            "SELECT run_id, input_sha256 FROM futures_sim_runs "
            "WHERE owner = ? AND idempotency_key = ?", (owner, idempotency_key)).fetchone()
    return None if row is None else {"run_id": row["run_id"], "input_sha256": row["input_sha256"]}


def futures_sim_claim(owner: str, idempotency_key: str, *, run_id: str, kind: str,
                      input_sha256: str, dataset_sha256: str, input_json: str, now: str,
                      lease_until: str) -> dict:
    """Create the run for `(owner, idempotency_key)`, or find it, and decide what the caller does.

    One `BEGIN IMMEDIATE` transaction, so only ONE concurrent caller can hold an attempt:
      * `started`     — this caller now holds attempt N (a new run, or a retry after an expired
                        lease — `interrupted` is written — or after a refused quota charge).
                        `needs_charge` is True only while the run has no `charged` event, so the
                        quota unit is spent by the attempt holder alone, at most once per run;
      * `existing`    — the run already has its terminal event; return it, compute nothing;
      * `in_progress` — another attempt holds an unexpired lease;
      * `conflict`    — the key is taken by a DIFFERENT canonical input; nothing is written.
    Times are ISO-8601 UTC strings of one format, so they compare as text."""
    with _db("tenant") as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT run_id, input_sha256 FROM futures_sim_runs "
            "WHERE owner = ? AND idempotency_key = ?", (owner, idempotency_key)).fetchone()
        if row is None:
            conn.execute(
                "INSERT INTO futures_sim_runs (owner, run_id, idempotency_key, kind, input_sha256, "
                "dataset_sha256, input, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (owner, run_id, idempotency_key, kind, input_sha256, dataset_sha256, input_json, now))
            conn.execute(
                "INSERT INTO futures_sim_events (owner, run_id, attempt, status, body, created_at) "
                "VALUES (?, ?, 1, 'running', ?, ?)",
                (owner, run_id, json.dumps({"lease_until": lease_until}), now))
            return {"state": "started", "run_id": run_id, "attempt": 1, "needs_charge": True}
        if row["input_sha256"] != input_sha256:
            return {"state": "conflict", "run_id": row["run_id"]}
        run_id = row["run_id"]
        events = _futures_sim_events(conn, owner, run_id)
        if any(e["status"] in FUTURES_SIM_TERMINAL for e in events):
            return {"state": "existing", "run_id": run_id}
        last = events[-1] if events else None
        attempt = last["attempt"] if last else 0
        held = last is not None and last["status"] in _FUTURES_SIM_HELD
        if held and str(last["body"].get("lease_until", "")) > now:
            return {"state": "in_progress", "run_id": run_id, "attempt": attempt}
        if held:
            conn.execute(
                "INSERT INTO futures_sim_events (owner, run_id, attempt, status, body, created_at) "
                "VALUES (?, ?, ?, 'interrupted', ?, ?)",
                (owner, run_id, attempt,
                 json.dumps({"reason": "lease expired before the attempt finished"}), now))
        conn.execute(
            "INSERT INTO futures_sim_events (owner, run_id, attempt, status, body, created_at) "
            "VALUES (?, ?, ?, 'running', ?, ?)",
            (owner, run_id, attempt + 1, json.dumps({"lease_until": lease_until}), now))
        charged = any(e["status"] == "charged" for e in events)
        return {"state": "started", "run_id": run_id, "attempt": attempt + 1,
                "needs_charge": not charged, "resumed": True}


def futures_sim_append(owner: str, run_id: str, attempt: int, status: str, body: dict, *,
                       now: str) -> bool:
    """Append the terminal `status` (`completed` | `failed`) for `attempt` while that attempt still
    HOLDS the run (its newest event is `running` or `charged`). The quota step has its own writer,
    `futures_sim_charge`. False when another attempt took over or the run already ended — the
    caller then reads the run as it stands."""
    if status not in FUTURES_SIM_TERMINAL:
        raise ValueError(f"unsupported futures_sim status {status!r}")
    with _db("tenant") as conn:
        conn.execute("BEGIN IMMEDIATE")
        last = conn.execute(
            "SELECT attempt, status, body FROM futures_sim_events WHERE owner = ? AND run_id = ? "
            "ORDER BY seq DESC LIMIT 1", (owner, run_id)).fetchone()
        if last is None or last["status"] not in _FUTURES_SIM_HELD or last["attempt"] != attempt:
            return False
        conn.execute(
            "INSERT INTO futures_sim_events (owner, run_id, attempt, status, body, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?)", (owner, run_id, attempt, status, json.dumps(body), now))
    return True


def futures_sim_charge(owner: str, run_id: str, attempt: int, terms: dict | None, *,
                       now: str) -> dict:
    """Spend the run's ONE quota unit and write its `charged` marker in ONE transaction.

    Exactly once per run, whatever stops where: the counter bump, its attribution row and the
    `charged` event commit together or not at all, so a process that dies before the commit has
    spent nothing, and a retry that finds `charged` spends nothing again. The caller is FENCED:
    the attempt must still hold the run — its own `running` event is the newest, its lease
    unexpired — or nothing is written (`superseded`), so a slow attempt that a retry took over
    cannot charge the run a second time.

    `terms` comes from `services.metering.charge_terms` (who pays, the capability, the plan's limit
    and window). The counter is the same `usage_counters` row `metering.consume` bumps; the check
    runs under this transaction's write lock, so it cannot be raced. `terms=None` (a direct service
    call with no quota) writes the marker alone. Returns `{state}`: `charged`, `refused` (with
    `used`; a `quota_refused` event ends the attempt), `superseded` or `already_charged`."""
    with _db("tenant") as conn:
        conn.execute("BEGIN IMMEDIATE")
        events = _futures_sim_events(conn, owner, run_id)
        last = events[-1] if events else None
        lease = str((last or {}).get("body", {}).get("lease_until") or "")
        if last is None or last["attempt"] != attempt or last["status"] != "running" or lease <= now:
            return {"state": "superseded"}
        if any(e["status"] == "charged" for e in events):
            return {"state": "already_charged"}
        marker = {"capability": None, "lease_until": lease}
        if terms is not None:
            payer, cap, cost = terms["owner"], terms["capability"], int(terms["cost"])
            marker.update(capability=cap, cost=cost, plan=terms["plan"],
                          window_start=terms["window_start"])
            if terms["limit"] is not None:
                row = conn.execute(
                    "SELECT used FROM usage_counters "
                    "WHERE owner = ? AND capability = ? AND window_start = ?",
                    (payer, cap, terms["window_start"])).fetchone()
                used = int(row["used"]) if row else 0
                if used + cost > int(terms["limit"]):
                    conn.execute(
                        "INSERT INTO futures_sim_events (owner, run_id, attempt, status, body, "
                        "created_at) VALUES (?, ?, ?, 'quota_refused', ?, ?)",
                        (owner, run_id, attempt, json.dumps(
                            {"reason": "quota refused; retry with the same key when allowed"}), now))
                    return {"state": "refused", "used": used}
                _usage_bump_in(conn, payer, cap, terms["window_start"], cost)
            _usage_event_in(conn, payer, cap, terms["feature"], terms["window_start"], cost)
        conn.execute(
            "INSERT INTO futures_sim_events (owner, run_id, attempt, status, body, created_at) "
            "VALUES (?, ?, ?, 'charged', ?, ?)", (owner, run_id, attempt, json.dumps(marker), now))
    return {"state": "charged"}


def futures_sim_run_get(owner: str, run_id: str) -> dict | None:
    """One run of `owner` with its whole lifecycle, or None. Another owner's run reads as None."""
    with _db("tenant") as conn:
        row = conn.execute(
            "SELECT run_id, idempotency_key, kind, input_sha256, dataset_sha256, input, created_at "
            "FROM futures_sim_runs WHERE owner = ? AND run_id = ?", (owner, run_id)).fetchone()
        if row is None:
            return None
        events = _futures_sim_events(conn, owner, run_id)
    return {"run_id": row["run_id"], "idempotency_key": row["idempotency_key"], "kind": row["kind"],
            "input_sha256": row["input_sha256"], "dataset_sha256": row["dataset_sha256"],
            "input": json.loads(row["input"]), "created_at": row["created_at"], "events": events}


def futures_sim_runs_list(owner: str, *, limit: int, offset: int = 0, kind: str | None = None) -> list[dict]:
    """`owner`'s runs, newest first, each with its newest event's status and lease (never an input
    or a result body). `kind` keeps only the runs of that kind."""
    with _db("tenant") as conn:
        rows = conn.execute(
            """SELECT r.run_id, r.idempotency_key, r.kind, r.input_sha256, r.dataset_sha256,
                      r.created_at, e.attempt, e.status, e.created_at AS status_at,
                      json_extract(e.body, '$.lease_until') AS lease_until
                 FROM futures_sim_runs r
                 JOIN futures_sim_events e ON e.seq = (
                      SELECT MAX(seq) FROM futures_sim_events
                       WHERE owner = r.owner AND run_id = r.run_id)
                WHERE r.owner = ? AND (? IS NULL OR r.kind = ?)
                ORDER BY r.created_at DESC, r.run_id DESC
                LIMIT ? OFFSET ?""", (owner, kind, kind, int(limit), int(offset))).fetchall()
    return [{"run_id": r["run_id"], "idempotency_key": r["idempotency_key"], "kind": r["kind"],
             "input_sha256": r["input_sha256"], "dataset_sha256": r["dataset_sha256"],
             "created_at": r["created_at"],
             "last_event": {"attempt": r["attempt"], "status": r["status"],
                            "created_at": r["status_at"], "lease_until": r["lease_until"]}}
            for r in rows]


# --- owner research snapshots and run bindings (services/strategy_studio.py) ----------------------
def research_snapshot_put(owner: str, idempotency_key: str, *, snapshot_id: str, request_sha256: str,
                          content_sha256: str, status: str, root: str, source_id: str, summary: dict,
                          content: dict, now: str) -> dict:
    """Store `owner`'s snapshot under this key, or find the one already there, in ONE `BEGIN
    IMMEDIATE` transaction. Returns `{state, snapshot_id}`: `created`, `existing` (same request,
    nothing written) or `conflict` (the key names a different request, nothing written)."""
    with _db("tenant") as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT snapshot_id, request_sha256 FROM research_snapshots "
            "WHERE owner = ? AND idempotency_key = ?", (owner, idempotency_key)).fetchone()
        if row is not None:
            state = "existing" if row["request_sha256"] == request_sha256 else "conflict"
            return {"state": state, "snapshot_id": row["snapshot_id"]}
        conn.execute(
            "INSERT INTO research_snapshots (owner, snapshot_id, idempotency_key, request_sha256, "
            "content_sha256, status, root, source_id, summary, content, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (owner, snapshot_id, idempotency_key, request_sha256, content_sha256, status, root,
             source_id, json.dumps(summary, sort_keys=True), json.dumps(content, sort_keys=True), now))
    return {"state": "created", "snapshot_id": snapshot_id}


def research_snapshot_lookup(owner: str, idempotency_key: str) -> dict | None:
    """`{snapshot_id, request_sha256}` of `owner`'s snapshot under this key, or None."""
    with _db("tenant") as conn:
        row = conn.execute(
            "SELECT snapshot_id, request_sha256 FROM research_snapshots "
            "WHERE owner = ? AND idempotency_key = ?", (owner, idempotency_key)).fetchone()
    return None if row is None else {"snapshot_id": row["snapshot_id"],
                                     "request_sha256": row["request_sha256"]}


def research_snapshot_get(owner: str, snapshot_id: str) -> dict | None:
    """One snapshot of `owner` with its content, or None. Another owner's snapshot reads as None."""
    with _db("tenant") as conn:
        row = conn.execute(
            "SELECT snapshot_id, idempotency_key, request_sha256, content_sha256, status, root, "
            "source_id, summary, content, created_at FROM research_snapshots "
            "WHERE owner = ? AND snapshot_id = ?", (owner, snapshot_id)).fetchone()
    if row is None:
        return None
    out = {k: row[k] for k in ("snapshot_id", "idempotency_key", "request_sha256", "content_sha256",
                               "status", "root", "source_id", "created_at")}
    out["summary"], out["content"] = json.loads(row["summary"]), json.loads(row["content"])
    return out


def research_snapshots_list(owner: str, *, limit: int, offset: int = 0) -> list[dict]:
    """`owner`'s snapshots, newest first, summaries only (never the observations)."""
    with _db("tenant") as conn:
        rows = conn.execute(
            "SELECT snapshot_id, idempotency_key, content_sha256, status, root, source_id, summary, "
            "created_at FROM research_snapshots WHERE owner = ? "
            "ORDER BY created_at DESC, snapshot_id DESC LIMIT ? OFFSET ?",
            (owner, int(limit), int(offset))).fetchall()
    return [{**{k: r[k] for k in ("snapshot_id", "idempotency_key", "content_sha256", "status", "root",
                                  "source_id", "created_at")}, "summary": json.loads(r["summary"])}
            for r in rows]


def research_run_link_put(owner: str, run_id: str, snapshot_id: str, binding: dict, *, now: str) -> None:
    """Bind a Time Machine run to its snapshot, strategy and costs. Idempotent: the first binding of
    a run stands (a retry of the same request binds the same values)."""
    with _db("tenant") as conn:
        conn.execute(
            "INSERT OR IGNORE INTO research_run_links (owner, run_id, snapshot_id, binding, created_at) "
            "VALUES (?, ?, ?, ?, ?)", (owner, run_id, snapshot_id, json.dumps(binding, sort_keys=True), now))


def research_run_link_get(owner: str, run_id: str) -> dict | None:
    with _db("tenant") as conn:
        row = conn.execute(
            "SELECT run_id, snapshot_id, binding, created_at FROM research_run_links "
            "WHERE owner = ? AND run_id = ?", (owner, run_id)).fetchone()
    return None if row is None else {"run_id": row["run_id"], "snapshot_id": row["snapshot_id"],
                                     "binding": json.loads(row["binding"]),
                                     "created_at": row["created_at"]}


def strategy_version_put(owner: str, *, version_id: str, strategy_id: str, code_version: str,
                         content_sha256: str, content: dict, provenance: dict, now: str) -> dict:
    """Store a frozen version of `owner`, or find the one with the same content, in ONE `BEGIN
    IMMEDIATE` transaction. Returns `{state, version_id, set_number}`: `created` or `existing`
    (same content, nothing written). `set_number` is the next number for this strategy code version."""
    with _db("tenant") as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT version_id, set_number FROM strategy_versions WHERE owner = ? AND content_sha256 = ?",
            (owner, content_sha256)).fetchone()
        if row is not None:
            return {"state": "existing", "version_id": row["version_id"], "set_number": row["set_number"]}
        top = conn.execute(
            "SELECT COALESCE(MAX(set_number), 0) AS n FROM strategy_versions "
            "WHERE owner = ? AND strategy_id = ? AND code_version = ?",
            (owner, strategy_id, code_version)).fetchone()["n"]
        conn.execute(
            "INSERT INTO strategy_versions (owner, version_id, strategy_id, code_version, set_number, "
            "content_sha256, content, provenance, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (owner, version_id, strategy_id, code_version, top + 1, content_sha256,
             json.dumps(content, sort_keys=True), json.dumps(provenance, sort_keys=True), now))
    return {"state": "created", "version_id": version_id, "set_number": top + 1}


def _strategy_version_row(row) -> dict:
    return {**{k: row[k] for k in ("version_id", "strategy_id", "code_version", "set_number",
                                   "content_sha256", "created_at")},
            "content": json.loads(row["content"]), "provenance": json.loads(row["provenance"])}


def strategy_run_decision_put(owner: str, run_id: str, *, decision: str, note: str,
                              version_id: str | None, now: str) -> bool:
    """Record the owner's one decision on a run. False when the run already has a decision."""
    with _db("tenant") as conn:
        cur = conn.execute(
            "INSERT OR IGNORE INTO strategy_run_decisions (owner, run_id, decision, note, version_id, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?)", (owner, run_id, decision, note, version_id, now))
    return cur.rowcount == 1


def strategy_run_decision_get(owner: str, run_id: str) -> dict | None:
    with _db("tenant") as conn:
        row = conn.execute(
            "SELECT run_id, decision, note, version_id, created_at FROM strategy_run_decisions "
            "WHERE owner = ? AND run_id = ?", (owner, run_id)).fetchone()
    return None if row is None else dict(row)


def strategy_run_adds(owner: str) -> list[dict]:
    """`owner`'s `add` decisions, oldest first, each with the code hash its run recorded. Independent
    of any run list window (MAR-279)."""
    with _db("tenant") as conn:
        rows = conn.execute(
            """SELECT d.run_id, d.note, d.version_id, d.created_at,
                      json_extract(r.input, '$.code_sha256') AS run_code_sha256
                 FROM strategy_run_decisions d
                 LEFT JOIN futures_sim_runs r ON r.owner = d.owner AND r.run_id = d.run_id
                WHERE d.owner = ? AND d.version_id IS NOT NULL
                ORDER BY d.created_at, d.run_id""", (owner,)).fetchall()
    return [dict(r) for r in rows]


def tape_run_summaries(owner: str, *, limit: int) -> list[dict]:
    """`owner`'s completed `tape_backtest` runs, newest first: each result WITHOUT its trade list, so a
    list never decodes thousands of trades per run (MAR-279). SQLite strips the list."""
    with _db("tenant") as conn:
        rows = conn.execute(
            """SELECT r.run_id, r.created_at,
                      json_remove(json_extract(e.body, '$.result'), '$.trades_list') AS result
                 FROM futures_sim_runs r
                 JOIN futures_sim_events e ON e.owner = r.owner AND e.run_id = r.run_id
                                          AND e.status = 'completed'
                WHERE r.owner = ? AND r.kind = 'tape_backtest'
                ORDER BY r.created_at DESC, r.run_id DESC
                LIMIT ?""", (owner, int(limit))).fetchall()
    return [{"run_id": r["run_id"], "created_at": r["created_at"], "result": json.loads(r["result"])}
            for r in rows if r["result"] is not None]


def strategy_draft_put(owner: str, draft_id: str, content: dict, *, now: str) -> None:
    with _db("tenant") as conn:
        conn.execute("INSERT INTO strategy_drafts (owner, draft_id, content, created_at) VALUES (?, ?, ?, ?)",
                     (owner, draft_id, json.dumps(content, sort_keys=True), now))


def strategy_draft_get(owner: str, draft_id: str) -> dict | None:
    with _db("tenant") as conn:
        row = conn.execute("SELECT content FROM strategy_drafts WHERE owner = ? AND draft_id = ?",
                           (owner, draft_id)).fetchone()
    return None if row is None else json.loads(row["content"])


def strategy_drafts_list(owner: str, *, limit: int) -> list[dict]:
    """`owner`'s drafts, newest first."""
    with _db("tenant") as conn:
        rows = conn.execute("SELECT content FROM strategy_drafts WHERE owner = ? "
                            "ORDER BY created_at DESC, draft_id DESC LIMIT ?", (owner, int(limit))).fetchall()
    return [json.loads(r["content"]) for r in rows]


def strategy_version_get(owner: str, version_id: str) -> dict | None:
    """One frozen version of `owner`, or None. Another owner's version reads as None."""
    with _db("tenant") as conn:
        row = conn.execute(
            "SELECT version_id, strategy_id, code_version, set_number, content_sha256, content, provenance, "
            "created_at FROM strategy_versions WHERE owner = ? AND version_id = ?", (owner, version_id)).fetchone()
    return None if row is None else _strategy_version_row(row)


def strategy_versions_list(owner: str, *, limit: int, offset: int = 0) -> list[dict]:
    """`owner`'s frozen versions, newest set first."""
    with _db("tenant") as conn:
        rows = conn.execute(
            "SELECT version_id, strategy_id, code_version, set_number, content_sha256, content, provenance, "
            "created_at FROM strategy_versions WHERE owner = ? "
            "ORDER BY created_at DESC, set_number DESC LIMIT ? OFFSET ?",
            (owner, int(limit), int(offset))).fetchall()
    return [_strategy_version_row(r) for r in rows]


def symbol_set_put(owner: str, *, set_id: str, name: str, content_sha256: str, content: dict, now: str) -> dict:
    """Store `owner`'s symbol set, or find the one with the same content, in ONE `BEGIN IMMEDIATE`
    transaction. Returns `{state, set_id, set_number}`: `created` or `existing` (nothing written)."""
    with _db("tenant") as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT set_id, set_number FROM symbol_sets WHERE owner = ? AND content_sha256 = ?",
                           (owner, content_sha256)).fetchone()
        if row is not None:
            return {"state": "existing", "set_id": row["set_id"], "set_number": row["set_number"]}
        top = conn.execute("SELECT COALESCE(MAX(set_number), 0) AS n FROM symbol_sets WHERE owner = ? AND name = ?",
                           (owner, name)).fetchone()["n"]
        conn.execute(
            "INSERT INTO symbol_sets (owner, set_id, name, set_number, content_sha256, content, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (owner, set_id, name, top + 1, content_sha256, json.dumps(content, sort_keys=True), now))
    return {"state": "created", "set_id": set_id, "set_number": top + 1}


def _symbol_set_row(row) -> dict:
    return {**{k: row[k] for k in ("set_id", "name", "set_number", "content_sha256", "created_at")},
            "content": json.loads(row["content"])}


def symbol_set_get(owner: str, set_id: str) -> dict | None:
    """One symbol set of `owner`, or None. Another owner's set reads as None."""
    with _db("tenant") as conn:
        row = conn.execute("SELECT set_id, name, set_number, content_sha256, content, created_at FROM symbol_sets "
                           "WHERE owner = ? AND set_id = ?", (owner, set_id)).fetchone()
    return None if row is None else _symbol_set_row(row)


def symbol_sets_list(owner: str, *, limit: int, offset: int = 0) -> list[dict]:
    """`owner`'s symbol sets, newest first."""
    with _db("tenant") as conn:
        rows = conn.execute("SELECT set_id, name, set_number, content_sha256, content, created_at FROM symbol_sets "
                            "WHERE owner = ? ORDER BY created_at DESC, set_number DESC LIMIT ? OFFSET ?",
                            (owner, int(limit), int(offset))).fetchall()
    return [_symbol_set_row(r) for r in rows]


def version_symbol_set_assign(owner: str, version_id: str, *, set_id: str, set_content_sha256: str,
                              now: str) -> dict:
    """Append an assignment of a set to a version in ONE `BEGIN IMMEDIATE` transaction. Returns
    `{state, seq}`: `assigned`, or `existing` when that set is already the current one."""
    with _db("tenant") as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT seq, set_id FROM version_symbol_sets WHERE owner = ? AND version_id = ? "
                           "ORDER BY seq DESC LIMIT 1", (owner, version_id)).fetchone()
        if row is not None and row["set_id"] == set_id:
            return {"state": "existing", "seq": row["seq"]}
        seq = (row["seq"] if row is not None else 0) + 1
        conn.execute("INSERT INTO version_symbol_sets (owner, version_id, seq, set_id, set_content_sha256, "
                     "created_at) VALUES (?, ?, ?, ?, ?, ?)", (owner, version_id, seq, set_id, set_content_sha256, now))
    return {"state": "assigned", "seq": seq}


def version_symbol_sets_list(owner: str, version_id: str) -> list[dict]:
    """Every assignment of one version of `owner`, oldest first. The last one is current."""
    with _db("tenant") as conn:
        rows = conn.execute("SELECT seq, set_id, set_content_sha256, created_at FROM version_symbol_sets "
                            "WHERE owner = ? AND version_id = ? ORDER BY seq", (owner, version_id)).fetchall()
    return [{k: r[k] for k in ("seq", "set_id", "set_content_sha256", "created_at")} for r in rows]


_SOURCE_ITEM_COLS = ("position", "kind", "media_type", "filename", "size_bytes", "sha256", "created_at")


def strategy_source_create(owner: str, *, source_id: str, idempotency_key: str, name: str, now: str) -> dict:
    """Make `owner`'s source package, or find the one with this key, in ONE `BEGIN IMMEDIATE`
    transaction. Returns `{state, source_id}`: `created`, `existing` (same key and name, nothing
    written) or `conflict` (same key, another name, nothing written)."""
    with _db("tenant") as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT source_id, name FROM strategy_source_packages WHERE owner = ? AND "
                           "idempotency_key = ?", (owner, idempotency_key)).fetchone()
        if row is not None:
            return {"state": "existing" if row["name"] == name else "conflict", "source_id": row["source_id"]}
        conn.execute("INSERT INTO strategy_source_packages (owner, source_id, idempotency_key, name, created_at) "
                     "VALUES (?, ?, ?, ?, ?)", (owner, source_id, idempotency_key, name, now))
    return {"state": "created", "source_id": source_id}


def _strategy_source_usage(conn, owner: str, source_id: str) -> dict:
    """The facts an item write checks: the seal, the package's items and bytes, and the owner's
    stored bytes (each distinct original once, because the store keeps one file per hash)."""
    sealed = conn.execute("SELECT 1 FROM strategy_source_seals WHERE owner = ? AND source_id = ?",
                          (owner, source_id)).fetchone() is not None
    pkg = conn.execute("SELECT COUNT(*) AS n, COALESCE(SUM(size_bytes), 0) AS b FROM strategy_source_items "
                       "WHERE owner = ? AND source_id = ?", (owner, source_id)).fetchone()
    owner_bytes = conn.execute(
        "SELECT COALESCE(SUM(b), 0) AS b FROM (SELECT MAX(size_bytes) AS b FROM strategy_source_items "
        "WHERE owner = ? GROUP BY sha256)", (owner,)).fetchone()["b"]
    return {"sealed": sealed, "items": pkg["n"], "package_bytes": pkg["b"], "owner_bytes": owner_bytes}


def strategy_source_usage(owner: str, source_id: str) -> dict:
    """`_strategy_source_usage` for a check before a file is read."""
    with _db("tenant") as conn:
        return _strategy_source_usage(conn, owner, source_id)


def strategy_source_item_put(owner: str, source_id: str, *, item: dict, max_items: int, max_package_bytes: int,
                             max_owner_bytes: int, now: str) -> dict:
    """Add one original to `owner`'s open package in ONE `BEGIN IMMEDIATE` transaction, after the
    same checks as before the read. Returns `{state}`: `created`, `existing` (the same hash at that
    position), `conflict` (another hash there), `sealed`, `too_many_items` or `too_large` with
    `limit`. Only `created` writes."""
    with _db("tenant") as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT sha256 FROM strategy_source_items WHERE owner = ? AND source_id = ? AND "
                           "position = ?", (owner, source_id, item["position"])).fetchone()
        if row is not None:
            return {"state": "existing" if row["sha256"] == item["sha256"] else "conflict"}
        use = _strategy_source_usage(conn, owner, source_id)
        if use["sealed"]:
            return {"state": "sealed"}
        if use["items"] >= max_items:
            return {"state": "too_many_items"}
        if use["package_bytes"] + item["size_bytes"] > max_package_bytes:
            return {"state": "too_large", "limit": "package"}
        known = conn.execute("SELECT 1 FROM strategy_source_items WHERE owner = ? AND sha256 = ? LIMIT 1",
                             (owner, item["sha256"])).fetchone() is not None
        if not known and use["owner_bytes"] + item["size_bytes"] > max_owner_bytes:
            return {"state": "too_large", "limit": "owner"}
        conn.execute(
            "INSERT INTO strategy_source_items (owner, source_id, position, kind, media_type, filename, size_bytes, "
            "sha256, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (owner, source_id, item["position"], item["kind"], item["media_type"], item["filename"],
             item["size_bytes"], item["sha256"], now))
    return {"state": "created"}


def strategy_source_sha_used(owner: str, sha256: str) -> bool:
    """Whether any item of `owner` names this original, so its file must stay."""
    with _db("tenant") as conn:
        return conn.execute("SELECT 1 FROM strategy_source_items WHERE owner = ? AND sha256 = ? LIMIT 1",
                            (owner, sha256)).fetchone() is not None


def strategy_source_seal(owner: str, source_id: str, *, content_sha256: str, item_count: int, total_bytes: int,
                         now: str) -> dict:
    """Seal `owner`'s package in ONE `BEGIN IMMEDIATE` transaction. The caller hashed the items it
    read. Returns `{state}`: `sealed`, `existing` (already sealed, nothing written) or `changed`
    (the items moved since the read, nothing written)."""
    with _db("tenant") as conn:
        conn.execute("BEGIN IMMEDIATE")
        if conn.execute("SELECT 1 FROM strategy_source_seals WHERE owner = ? AND source_id = ?",
                        (owner, source_id)).fetchone() is not None:
            return {"state": "existing"}
        n = conn.execute("SELECT COUNT(*) AS n FROM strategy_source_items WHERE owner = ? AND source_id = ?",
                         (owner, source_id)).fetchone()["n"]
        if n != item_count:
            return {"state": "changed"}
        conn.execute("INSERT INTO strategy_source_seals (owner, source_id, content_sha256, item_count, total_bytes, "
                     "created_at) VALUES (?, ?, ?, ?, ?, ?)",
                     (owner, source_id, content_sha256, item_count, total_bytes, now))
    return {"state": "sealed"}


def _strategy_source_package(conn, owner: str, row) -> dict:
    items = conn.execute(f"SELECT {', '.join(_SOURCE_ITEM_COLS)} FROM strategy_source_items "
                         "WHERE owner = ? AND source_id = ? ORDER BY position",
                         (owner, row["source_id"])).fetchall()
    seal = conn.execute("SELECT content_sha256, item_count, total_bytes, created_at FROM strategy_source_seals "
                        "WHERE owner = ? AND source_id = ?", (owner, row["source_id"])).fetchone()
    return {"source_id": row["source_id"], "name": row["name"], "created_at": row["created_at"],
            "items": [{k: r[k] for k in _SOURCE_ITEM_COLS} for r in items],
            "seal": None if seal is None else {k: seal[k] for k in ("content_sha256", "item_count", "total_bytes",
                                                                    "created_at")}}


def strategy_source_get(owner: str, source_id: str) -> dict | None:
    """One package of `owner` with its items and seal, or None. Another owner's package reads as None."""
    with _db("tenant") as conn:
        row = conn.execute("SELECT source_id, name, created_at FROM strategy_source_packages "
                           "WHERE owner = ? AND source_id = ?", (owner, source_id)).fetchone()
        return None if row is None else _strategy_source_package(conn, owner, row)


def strategy_sources_list(owner: str, *, limit: int, offset: int = 0) -> list[dict]:
    """`owner`'s packages with their items and seals, newest first."""
    with _db("tenant") as conn:
        rows = conn.execute("SELECT source_id, name, created_at FROM strategy_source_packages WHERE owner = ? "
                            "ORDER BY created_at DESC, source_id DESC LIMIT ? OFFSET ?",
                            (owner, int(limit), int(offset))).fetchall()
        return [_strategy_source_package(conn, owner, r) for r in rows]


def research_completed_runs_for_version(owner: str, version_id: str) -> list[dict]:
    """`owner`'s bound runs that name `version_id` and whose newest event is `completed`: the run id
    and its root, oldest first. A completed run never reads as interrupted, so no lease check is needed."""
    with _db("tenant") as conn:
        rows = conn.execute(
            """SELECT l.run_id, json_extract(l.binding, '$.root') AS root
                 FROM research_run_links l
                 JOIN futures_sim_runs r ON r.owner = l.owner AND r.run_id = l.run_id
                 JOIN futures_sim_events e ON e.seq = (
                      SELECT MAX(seq) FROM futures_sim_events WHERE owner = r.owner AND run_id = r.run_id)
                WHERE l.owner = ? AND json_extract(l.binding, '$.strategy_version.version_id') = ?
                  AND e.status = 'completed'
                ORDER BY r.created_at, r.run_id""", (owner, version_id)).fetchall()
    return [{"run_id": r["run_id"], "root": r["root"]} for r in rows]


def research_runs_list(owner: str, *, limit: int, offset: int = 0) -> list[dict]:
    """`owner`'s bound research runs, newest first: the binding, the run's hashes and its newest
    event (never an input or a result body)."""
    with _db("tenant") as conn:
        rows = conn.execute(
            """SELECT l.run_id, l.snapshot_id, l.binding, r.idempotency_key, r.kind, r.input_sha256,
                      r.dataset_sha256, r.created_at, e.attempt, e.status, e.created_at AS status_at,
                      json_extract(e.body, '$.lease_until') AS lease_until,
                      json_extract(e.body, '$.result.outcome.kind') AS outcome
                 FROM research_run_links l
                 JOIN futures_sim_runs r ON r.owner = l.owner AND r.run_id = l.run_id
                 JOIN futures_sim_events e ON e.seq = (
                      SELECT MAX(seq) FROM futures_sim_events
                       WHERE owner = r.owner AND run_id = r.run_id)
                WHERE l.owner = ?
                ORDER BY r.created_at DESC, r.run_id DESC
                LIMIT ? OFFSET ?""", (owner, int(limit), int(offset))).fetchall()
    return [{"run_id": r["run_id"], "snapshot_id": r["snapshot_id"], "binding": json.loads(r["binding"]),
             "idempotency_key": r["idempotency_key"], "kind": r["kind"],
             "input_sha256": r["input_sha256"], "dataset_sha256": r["dataset_sha256"],
             "created_at": r["created_at"], "outcome": r["outcome"],
             "last_event": {"attempt": r["attempt"], "status": r["status"],
                            "created_at": r["status_at"], "lease_until": r["lease_until"]}}
            for r in rows]


# --- market scorecard snapshots (MAR-298) ---------------------------------- #
_SCORECARD_RUN_AT = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z")


def market_scorecard_put(run_at: str, symbol: str, horizon_days: int, ok: bool, payload: dict) -> None:
    """Insert one scorecard row. A second row with the same run and symbol raises IntegrityError.
    `run_at` is `YYYY-MM-DDTHH:MM:SSZ` (UTC, seconds, a literal Z). Any other form raises ValueError.
    A NaN or inf in `payload` raises ValueError. A failed run stores its reason in `payload["reason"]`.
    A `payload` that is not a dict raises ValueError."""
    if not isinstance(run_at, str) or not _SCORECARD_RUN_AT.fullmatch(run_at):
        raise ValueError(f"run_at must be YYYY-MM-DDTHH:MM:SSZ, got {run_at!r}")
    if not isinstance(payload, dict):
        raise ValueError(f"payload must be a dict, got {type(payload).__name__}")
    body = json.dumps(payload, allow_nan=False)
    with _db("shared") as conn:
        conn.execute(
            "INSERT INTO market_scorecards (run_at, symbol, horizon_days, ok, payload) "
            "VALUES (?, ?, ?, ?, ?)",
            (run_at, symbol, int(horizon_days), 1 if ok else 0, body))


def _scorecard_payload(body: str) -> dict:
    """One stored scorecard payload. A value that is not a JSON object reads as `{}`."""
    value = json.loads(body)
    return value if isinstance(value, dict) else {}


def market_scorecard_latest() -> list[dict]:
    """For each symbol, the newest `ok` row. A newer failed row adds `failed_at` and `reason`.
    A symbol with only failed rows has `run_at` and `payload` None. `run_at` is `YYYY-MM-DDTHH:MM:SSZ`.
    A stored payload that is not a dict reads as `{}`, so one bad row never blanks the others."""
    with _db("shared") as conn:
        rows = conn.execute(
            "SELECT run_at, symbol, horizon_days, ok, payload FROM market_scorecards "
            "ORDER BY symbol, run_at DESC").fetchall()
    best: dict[str, dict] = {}
    failed: dict[str, dict] = {}
    for r in rows:
        sym = r["symbol"]
        if sym in best:
            continue
        if r["ok"]:
            best[sym] = {"symbol": sym, "run_at": r["run_at"], "horizon_days": r["horizon_days"],
                         "payload": _scorecard_payload(r["payload"])}
        elif sym not in failed:
            failed[sym] = r
    for sym, bad in failed.items():
        best.setdefault(sym, {"symbol": sym, "run_at": None, "horizon_days": bad["horizon_days"],
                              "payload": None})
    out = []
    for sym, row in best.items():
        bad = failed.get(sym)
        if bad is not None:
            row["failed_at"] = bad["run_at"]
            row["reason"] = _scorecard_payload(bad["payload"]).get("reason")
        out.append(row)
    return out
