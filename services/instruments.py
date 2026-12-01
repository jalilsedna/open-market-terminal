"""Unified instrument registry — the terminal's tracked universe.

All forex, futures, crypto, equity, and ETF symbols the user adds live here
(SQLite). Views iterate this list instead of a hardcoded futures map. Optional
metadata (COT code, TradingView symbol, news proxy) enriches capability-aware
panels. On first boot (empty registry) it seeds a reference set — CME futures +
spot forex/metals — see `seed_defaults`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from marketdata.instrument_templates import INSTRUMENT_TEMPLATES, template_for
from services import custom_store
from services.degrade import UserFacingError

ASSET_CLASSES = custom_store.VALID_ASSETS

# Reference futures seeded on first boot so the terminal isn't blank out of the
# box (COT / term-structure / vol have something to read). Users can remove any
# of them; the seed only runs when the registry is completely empty, so a
# deliberate "remove all" survives a restart only until the registry empties.
DEFAULT_SEED = ("6E", "6B", "GC", "NQ", "YM")

# Spot forex + metals seeded alongside the reference futures (ROADMAP A10): the
# majors and the spot metals. These are SPOT symbols (EURUSD, XAUUSD), distinct
# from the CME futures above (6E, GC); the forex brain / market_setup /
# decision_brief read them directly. Metals route as `forex` (no `metal` asset
# class): the terminal's price/vol/momentum + USD backdrop apply cleanly.
DEFAULT_FOREX_SEED: tuple[tuple[str, str], ...] = (
    ("EURUSD", "Euro / US Dollar"),
    ("GBPUSD", "British Pound / US Dollar"),
    ("USDJPY", "US Dollar / Japanese Yen"),
    ("USDCHF", "US Dollar / Swiss Franc"),
    ("AUDUSD", "Australian Dollar / US Dollar"),
    ("USDCAD", "US Dollar / Canadian Dollar"),
    ("XAUUSD", "Gold (spot) / US Dollar"),
    ("XAGUSD", "Silver (spot) / US Dollar"),
)

# Per-asset capabilities (panels degrade when data unavailable).
_BASE_CAPS: dict[str, set[str]] = {
    "futures": {"price", "vol", "news", "cot", "term_structure"},
    "crypto": {"price", "vol", "news"},
    "forex": {"price", "vol", "news", "cot"},   # majors + metals inherit their futures COT
    "equity": {"price", "vol", "news", "fundamentals"},
    "etf": {"price", "vol", "news", "fundamentals"},
}


@dataclass
class TrackedInstrument:
    id: str
    asset: str
    symbol: str
    label: str
    meta: dict[str, Any] = field(default_factory=dict)

    @property
    def code(self) -> str | None:
        return self.meta.get("code") or (self.symbol.replace("=F", "") if self.asset == "futures" else None)

    @property
    def cot_code(self) -> str | None:
        """CFTC code: stored metadata, else resolved from the futures root map.

        Resolving from the root means futures already in the registry (added
        before they had a stored code) still get COT, no migration needed.
        """
        if self.meta.get("cot_code"):
            return self.meta["cot_code"]
        if self.asset == "forex":
            # Spot FX / metals inherit their CME/COMEX futures COT (EURUSD→6E, XAUUSD→GC).
            from marketdata.instrument_templates import cot_code_for_spot
            return cot_code_for_spot(self.symbol)
        if self.asset != "futures":
            return None
        from marketdata.instrument_templates import cot_code_for

        return cot_code_for(self.code)

    def capabilities(self) -> dict[str, bool]:
        caps = set(_BASE_CAPS.get(self.asset, {"price", "vol"}))
        out = {c: c in caps for c in ("price", "vol", "news", "cot", "term_structure", "fundamentals")}
        if "cot" in caps and not self.cot_code:
            out["cot"] = False
        if "term_structure" in caps:
            from services import term_structure as ts_svc

            root = self.code or self.symbol.replace("=F", "")
            out["term_structure"] = root in getattr(ts_svc, "CURVE_SPECS", {})
        if "news" in caps:
            out["news"] = bool(self.meta.get("news_symbol") or self.asset in ("equity", "etf", "crypto"))
        return out

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "asset": self.asset,
            "symbol": self.symbol,
            "label": self.label,
            "meta": self.meta,
            "capabilities": self.capabilities(),
        }


def _from_row(row: dict) -> TrackedInstrument:
    return TrackedInstrument(
        id=row["id"],
        asset=row["asset"],
        symbol=row["symbol"],
        label=row.get("label") or row["symbol"],
        meta=row.get("meta") or {},
    )


def list_all(*, owner: str | None = None) -> list[TrackedInstrument]:
    """Tracked instruments for one tenant, or the UNION across tenants when `owner is None`.

    🔴 THE DEFAULT IS THE UNION, AND THAT IS A TRANSITIONAL STATE, NOT THE DESTINATION. It keeps
    every existing system caller (sweep, pre-cache, news wire) correct — they SHOULD span tenants,
    because a verdict for a symbol is the same answer whoever asked, and computing it once per
    distinct symbol is what keeps sweep cost O(universe) instead of O(tenants × universe).

    ⚠️ But a USER-FACING read that takes the default shows every customer's universe to every
    customer. Those surfaces must pass an explicit `owner`; see `db.watchlist_list`.
    """
    return [_from_row(r) for r in custom_store.list_items(owner=owner)]


def tracked_symbols(*, owner: str) -> set[str]:
    """The upper-cased symbols one tenant tracks — the ONE place that set is derived.

    🔴 THE SHARED-RESULT FILTER. The sweep, the verdict log and the issued-signal log are all
    written ONCE over the deduped union of every tenant's symbols, because a verdict for a symbol
    is the same answer whoever asked. A user-facing read of any of those shared tables must
    therefore filter DOWN to this set — otherwise it names which symbols the operator (and every
    other customer) tracks, which is precisely the half `docs/permissions.md` defines as private.

    ⚠️ An empty set means "this account tracks nothing" and MUST render as an empty log, never as
    an unfiltered one. Callers pass it straight through to `db`, which treats empty as no rows.
    """
    return {(item.symbol or "").upper() for item in list_all(owner=owner) if item.symbol}


def get(item_id: str, *, owner: str | None = None) -> TrackedInstrument | None:
    for inst in list_all(owner=owner):
        if inst.id == item_id:
            return inst
    return None


def resolve(ref: str, *, owner: str | None = None) -> TrackedInstrument:
    """Resolve by id ('crypto:BTC-USD'), legacy code ('GC'), or symbol."""
    key = (ref or "").strip()
    if not key:
        raise UserFacingError("instrument reference is required")
    hit = get(key, owner=owner)
    if hit:
        return hit
    upper = key.upper()
    for inst in list_all(owner=owner):
        if inst.id.upper() == upper:
            return inst
        if (inst.code or "").upper() == upper:
            return inst
        if inst.symbol.upper() == upper:
            return inst
        if inst.label.upper() == upper:
            return inst
    raise UserFacingError(f"unknown instrument {ref!r}; add it to the registry first")


def infer_asset(symbol: str) -> str:
    """Best-effort asset class from a symbol's SPELLING alone (no registry, no provider)."""
    s = (symbol or "").upper().strip()
    if s.endswith("=F"):
        return "futures"
    if "-USD" in s or (s.endswith("USD") and "-" in s):
        return "crypto"
    if len(s) == 6 and s.isalpha():
        return "forex"
    return "equity"


def _futures_symbol(upper: str) -> str:
    """`GC` / `GC=F` → the data symbol `GC=F` (a template's own spelling when it has one)."""
    for t in INSTRUMENT_TEMPLATES.values():
        if upper in (t.code.upper(), t.futures_symbol.upper()):
            return t.futures_symbol
    return upper if upper.endswith("=F") else f"{upper}=F"


#: The CME equity-index futures roots (the "Equity index" group of `CFTC_CODES`). A bare one is the
#: future, as a template root is (owner decision 2026-11-09, MAR-81): `ES` was composed as a stock.
#: `ES` is also the Eversource ticker; spell `equity:ES` for the stock. Other roots (`CL`, `SI`) stay
#: ambiguous, as below.
_INDEX_FUTURES_ROOTS = frozenset({"ES", "NQ", "YM", "RTY"})


def resolve_static(ref: str, asset: str | None = None) -> TrackedInstrument | None:
    """The OWNER-INDEPENDENT resolve (owner decision 2026-09-30, brief 19 part C), or None.

    A verdict for a symbol is the same answer whoever asks, so its inputs must not depend on any
    tenant's registry. This builds a transient instrument from STATIC knowledge only: an id
    (`crypto:BTC-USD`), an explicit `asset`, the `=F` suffix, the futures template map
    (`GC`, `marketdata/instrument_templates.py`) or an equity-index root
    (`ES`, `_INDEX_FUTURES_ROOTS`). It never reads a registry row — so no tenant's private `label`
    or `meta` can reach a verdict, and whether ANY tenant tracks a symbol changes nothing (reading
    the union would itself be the existence oracle). None when only a guess from the spelling
    would remain; callers with their own untracked path keep it (`resolve_system` guesses).

    ⚠️ A bare root outside the templates (`CL`) is NOT assumed to be futures without `asset`:
    `SI`, `CC`, `PL`, `LE` … are also equity tickers. The registry used to disambiguate it, per
    tenant — exactly what a verdict input may no longer depend on. Spell it `CL=F`.
    """
    key = (ref or "").strip()
    if not key:
        raise UserFacingError("instrument reference is required")
    head, sep, tail = key.partition(":")
    if sep and head.lower() in _BASE_CAPS and tail.strip():
        asset, key = head.lower(), tail.strip()
    upper = key.upper()
    kind = (asset or "").lower().strip()
    if kind == "futures" or (not kind and (upper.endswith("=F") or upper in _INDEX_FUTURES_ROOTS or any(
            upper == t.code.upper() for t in INSTRUMENT_TEMPLATES.values()))):
        return transient("futures", _futures_symbol(upper))
    return transient(kind, upper) if kind else None


def resolve_system(ref: str, asset: str | None = None) -> TrackedInstrument:
    """`resolve_static`, falling back to the asset the spelling implies (`infer_asset`) — the
    resolve a verdict input uses. Raises `UserFacingError` only for an empty reference."""
    return resolve_static(ref, asset) or transient(infer_asset(ref), (ref or "").strip().upper())


def identity_refusal(ref: str, asset: str | None = None) -> str | None:
    """Why `ref` names no instrument the terminal can identify, or None when it can.

    Delivery correction 2026-11-03, item 4. `infer_asset` calls every six-letter word `forex`, so
    a typo (`GBPUSB`) ran every forex read and got an LLM story about two economies. A spot pair is
    an instrument only when both halves are ISO 4217 currency or metal codes
    (`marketdata/currency_codes.py`, owner decision 2026-11-03: "Full ISO 4217 list, all rows").
    It applies to every row, tracked or not, and `add` refuses to store such a pair. This reads no
    provider. It never suggests or substitutes another symbol.

    Only the forex identity is checked. Futures keep the template map, crypto the `BASE-QUOTE`
    spelling, equity the ticker: those reads refuse an unknown symbol themselves. A broker index
    alias (`SPXUSD`) keeps today's path when no asset is given.
    """
    from dataservices.indices import index_proxy
    from marketdata.currency_codes import is_pair_half

    key = (ref or "").strip()
    head, sep, tail = key.partition(":")
    if sep and head.lower() in _BASE_CAPS and tail.strip():
        asset, key = head.lower(), tail.strip()
    kind = (asset or "").lower().strip()
    declared = bool(kind)
    if not kind:
        static = resolve_static(key)
        kind = static.asset if static else infer_asset(key)
        if kind == "forex" and index_proxy(key.upper()):
            return None
    pair = key.upper().replace("=X", "").replace("/", "")
    legs = (pair[:3], pair[3:]) if len(pair) == 6 and pair.isalpha() else None
    # `GBP/USB` and `GBPUSB=X` are FX spellings that `infer_asset` routes as equity. With no asset
    # declared, their halves get the same check. A valid one (`EUR/USD`) keeps today's route, and a
    # declared asset (`crypto` for `BTC/USD`) is never overridden by the spelling.
    fx_spelling = not declared and legs is not None and ("/" in key or key.upper().endswith("=X"))
    if kind not in ("forex", "fx") and not fx_spelling:
        return None
    unknown = [leg for leg in legs if not is_pair_half(leg)] if legs else [pair]
    if not unknown:
        return None
    named = " and ".join(unknown)
    # No final full stop: a reader appends its own (the UI writes "<reason>. No verdict shows").
    return (f"{key.upper()} is not a known currency pair: {named} is not an ISO 4217 currency "
            "or metal code. Nothing was read. Check the symbol")


#: Owner decision 2026-09-30 (brief 19 part C, ranked options): verdict inputs resolve
#: owner-independently, SHIPPED DEFAULT-OFF so every verdict is byte-identical at deploy and the
#: owner flips it after a same-box before/after of the board. Set via `PUT /opportunity/factors`
#: (`services.opportunity.set_owner_independent_inputs`, which also drops the dependent memos).
OWNER_INDEPENDENT_KV = "decision:owner_independent_inputs"
_OWNER_INDEPENDENT_DEFAULT = False


def owner_independent_enabled() -> bool:
    """Whether verdict inputs resolve owner-independently. Any kv read failure → OFF."""
    try:
        from app import db
        val = db.kv_get(OWNER_INDEPENDENT_KV, None)
    except Exception:  # noqa: BLE001 — kv unavailable (fresh boot / tests) → default
        return _OWNER_INDEPENDENT_DEFAULT
    return _OWNER_INDEPENDENT_DEFAULT if val is None else bool(val)


def resolve_input(ref: str, asset: str | None = None, *, guess: bool = True) -> TrackedInstrument:
    """THE resolve for a verdict input (and the reads that share its code path).

    ON (`decision:owner_independent_inputs`): `resolve_system` (`guess=False`: `resolve_static`,
    and a ref it cannot place raises like an unknown one). OFF (the default): exactly today's
    resolve — over the union of every tenant's registry, by id, code, symbol or label — so nothing
    moves until the owner flips it. `asset` is only a hint for the ON path.
    """
    if not owner_independent_enabled():
        return resolve(ref, owner=None)          # today's union resolve, until the owner flips it
    inst = resolve_system(ref, asset) if guess else resolve_static(ref, asset)
    if inst is None:
        raise UserFacingError(f"unknown instrument {ref!r}; add it to the registry first")
    return inst


def add(asset: str, symbol: str, label: str | None = None, meta: dict | None = None,
        *, owner: str) -> TrackedInstrument:
    """Track an instrument for ONE tenant. `owner` is required — see `db.watchlist_add`."""
    asset = (asset or "").lower().strip()
    symbol = (symbol or "").strip()
    # A pair that names no instrument is never stored (owner decision 2026-11-03, `identity_refusal`).
    refusal = identity_refusal(symbol, asset or None) if symbol else None   # empty: the store says so
    if refusal:
        raise UserFacingError(refusal)
    merged_meta = {**template_for(asset, symbol), **(meta or {})}
    default_label = merged_meta.get("name") or symbol
    row = custom_store.add(asset, symbol, label or default_label, merged_meta, owner=owner)
    return _from_row(row)


def ensure(asset: str, symbol: str, label: str | None = None,
           *, owner: str) -> TrackedInstrument:
    """Return a tracked instrument, adding it when missing (idempotent on asset+symbol).

    Resolution is scoped to the SAME tenant it would add to: resolving against the union and
    then adding to a tenant would return another account's instrument and silently skip the add,
    leaving the caller's own registry without it.
    """
    try:
        return resolve(symbol, owner=owner)
    except ValueError:
        return add(asset, symbol, label, owner=owner)


def transient(asset: str, symbol: str, label: str | None = None, meta: dict | None = None) -> TrackedInstrument:
    """An in-memory instrument that is **never persisted** to the registry.

    Research tools (decision_brief / news_pulse and their vol+news enrichers) need a
    `TrackedInstrument` to drive registry-scoped enrichers, but a one-off lookup on an
    arbitrary symbol must NOT silently add it to the user's tracked universe — that
    pollution then leaks into the scanner sweep / watchlist. This mirrors `add()`'s
    shape (same id + metadata template) but only lives for the call. Pass the object
    straight to `volatility()` / `news.feed()`, which accept an instance.
    """
    asset = (asset or "").lower().strip()
    symbol = (symbol or "").strip()
    merged_meta = {**template_for(asset, symbol), **(meta or {})}
    default_label = merged_meta.get("name") or symbol
    return TrackedInstrument(
        id=f"{asset}:{symbol}",
        asset=asset,
        symbol=symbol,
        label=label or default_label,
        meta=merged_meta,
    )


def remove(item_id: str, *, owner: str) -> bool:
    """Untrack an instrument for ONE tenant. Another tenant's id matches nothing."""
    return custom_store.remove(item_id, owner=owner)


#: Per-tenant, not global. A single flag would mean the FIRST account to boot consumes the
#: seed and every later account gets a blank terminal — the seed exists precisely so a new
#: registry is not empty. Legacy global key is honoured below for the operator's own tenant.
_SEEDED_FLAG = "registry_seeded"


def _seeded_flag(owner: str) -> str:
    return f"{_SEEDED_FLAG}:{owner}"


def seed_defaults(*, owner: str) -> int:
    """Seed the reference futures + spot forex/metals on the **very first boot only**.
    Returns count added.

    Gated by a persistent `registry_seeded` flag (not by "is the registry empty"):
    once we've seeded once, we never seed again — so a user who deletes every
    instrument keeps an empty registry instead of having the defaults reappear on the
    next restart/redeploy. Still a no-op if the registry already has entries.
    """
    from app import db

    flag = _seeded_flag(owner)
    if db.kv_get(flag):
        return 0
    # The pre-tenancy global flag still speaks for the tenant that INHERITED the old registry.
    # Without this the migrated operator would look unseeded and, on an emptied registry, have
    # the defaults reappear — the exact behaviour the flag was introduced to prevent.
    if owner == db.primary_owner() and db.kv_get(_SEEDED_FLAG):
        db.kv_set(flag, True)
        return 0
    if custom_store.list_items(owner=owner):
        # Pre-existing registry (e.g. upgraded from before the flag existed) — mark
        # seeded so we don't re-seed if the user later empties it.
        db.kv_set(flag, True)
        return 0
    added = 0
    for code in DEFAULT_SEED:
        tmpl = INSTRUMENT_TEMPLATES.get(code)
        if not tmpl:
            continue
        add("futures", tmpl.futures_symbol, tmpl.name, owner=owner)
        added += 1
    for symbol, label in DEFAULT_FOREX_SEED:
        add("forex", symbol, label, owner=owner)
        added += 1
    db.kv_set(flag, True)           # this tenant's first boot done — never auto-seed again
    return added


def ensure_default_book(*, owner: str) -> dict:
    """Idempotently ensure the canonical default book (reference futures + spot
    forex/metals) is tracked — regardless of current registry contents.

    Unlike `seed_defaults` (empty-registry only), this is a deliberate ADD-only
    admin action: it adds any missing default instruments and removes nothing, so
    it is safe to run against a populated (or polluted) registry to guarantee the
    forex+metals book exists. Returns what it did.
    """
    added: list[str] = []
    present: list[str] = []
    for code in DEFAULT_SEED:
        tmpl = INSTRUMENT_TEMPLATES.get(code)
        if not tmpl:
            continue
        sym = tmpl.futures_symbol
        try:
            resolve(sym, owner=owner)
            present.append(sym)
        except ValueError:
            add("futures", sym, tmpl.name, owner=owner)
            added.append(sym)
    for symbol, label in DEFAULT_FOREX_SEED:
        try:
            resolve(symbol, owner=owner)
            present.append(symbol)
        except ValueError:
            add("forex", symbol, label, owner=owner)
            added.append(symbol)
    return {"added": added, "already_present": present, "added_count": len(added)}


def prune(refs: list[str], *, owner: str) -> dict:
    """Bulk-remove a caller-supplied list of instruments (by id, code, or symbol).

    Explicit and safe — only removes what is named (never a blanket wipe). Useful
    for clearing transient/junk tickers (e.g. momentum movers) from the registry
    in one call instead of many UI clicks. Returns removed ids + any not found.
    """
    removed: list[str] = []
    not_found: list[str] = []
    for ref in refs:
        ref = (ref or "").strip()
        if not ref:
            continue
        try:
            inst = resolve(ref, owner=owner)
        except ValueError:
            not_found.append(ref)
            continue
        if remove(inst.id, owner=owner):
            removed.append(inst.id)
        else:
            not_found.append(ref)
    return {"removed": removed, "not_found": not_found, "removed_count": len(removed)}


def news_wire_targets(*, owner: str | None = None) -> dict[str, TrackedInstrument]:
    """Instruments that can supply per-symbol news (proxy or direct).

    `owner=None` is THE UNION, by design, for the system fetch (keyed by SYMBOL: a headline
    about GC is the same headline for everyone tracking it). A user-facing read passes its
    owner: the world-wire fallback of `news.feed` used to list every tenant's instruments."""
    out: dict[str, TrackedInstrument] = {}
    for inst in list_all(owner=owner):
        if not inst.capabilities().get("news"):
            continue
        key = inst.code or inst.id
        out[key] = inst
    return out
