"""Futures cache keys and entries that keep identity, provenance, original timestamps and freshness
through cache reads (brief 65 S5).

Pure and in-process — no clock, no socket, no provider, no setting; every time is passed in. NOTHING in
the app uses it yet (`tests/test_futures_cache.py`): brief 69 T4's closed candles and brief 65 S4's
quote facade adopt it later, each behind its own default-OFF switch.

🔑 The rules:
  * **The key names the exact contract.** provider · data kind · root · CONTRACT · selection policy ·
    schema version · the call's parameters (canonical JSON, order-free). A root alone is never a key:
    a roll changes every key, so a value of one contract can never answer a request for another.
  * **Only an exact identity is cached.** A value whose identity is not `declared` (TickStream's
    canonical records) or `resolved` (`marketdata/contract_identity.py`), or that names no contract,
    is refused — `unverified`, `ambiguous` and `unknown` values are never memoized.
  * **A read returns what was stored, untouched:** the value (a deep copy both ways, so a reader
    cannot mutate the cache), its provenance, and its ORIGINAL event and receipt times. The time it
    was stored is reported beside them and never replaces them.
  * **Freshness is recomputed at every read** from the original event time, by brief 65 S2's rule
    (`marketdata/event_freshness.py`) with the READER's clock, threshold, session and entitlement. A
    cache hit never makes a value younger; an event time ahead of the reader is `future_event_time`
    with no tolerance (owner decision 2026-10-28).
  * **Live state dies with its contract and its connection.** `LIVE_KINDS` (quote, book, trade tape)
    are dropped for a root when it rolls to another front (`note_roll`) or reconnects with a new
    generation (`note_reconnect`), and a LATE live value — an old front's, or an older generation's
    — is refused when stored. Closed history (a closed candle) stays true of its own contract and
    survives both.
  * **The caller's obligations.** `note_reconnect` before the first put of a new generation (until
    then a newer generation's live value is refused — fail closed); before any reconnect notice
    for a root, live puts are not gated by generation. Generations only move forward: a lower one is
    ignored and counted. Roll notices carry no order of their own, so the caller serialises them
    (the latest notice wins). A `resolved` identity can later go `stale` in the resolver: keep the
    TTL no longer than the identity's own validity, or call `note_roll` / `invalidate` when it lapses.
  * **Newest event wins a key:** a put whose event time is older than the stored, unexpired one is
    refused (`older_event`), so an out-of-order or retried write never replaces newer data. An
    expired entry is gone even before a read purges it, so it blocks nothing.
  * **Expiry** is the caller's TTL from the time it was stored (at least 1 ns; no default is chosen
    here); `invalidate(root)` / `invalidate()` drop explicitly. Bounded: the oldest entry goes first.
  * Key fields are non-empty strings without `:` (the key's delimiter) — CME codes, roots, provider
    and policy names never contain one; anything else is a programming error.

Layering: `marketdata/` — standard library only (`tests/test_marketdata_layering.py`).
"""
from __future__ import annotations

import copy
import hashlib
import json
import math
import threading
from collections import Counter, OrderedDict
from typing import Any

from marketdata import event_freshness

#: Identity statuses that name an exact contract: TickStream's vendor declaration, the resolver's.
EXACT_IDENTITIES = frozenset({"declared", "resolved"})
#: Kinds that are state of a live connection, not history: they die with a roll or a reconnect.
LIVE_KINDS = frozenset({"quote", "book", "trade_tape"})
DEFAULT_MAX_ENTRIES = 1000
_NS = 1_000_000_000


def _is_int(v: object) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def key(kind: str, *, provider: str, root: str, contract: str, selection_policy: str,
        schema_version: int, params: dict | None = None) -> str:
    """The cache key. Readable up to the parameters, which are a digest of their canonical JSON."""
    for name, field in (("kind", kind), ("provider", provider), ("root", root), ("contract", contract),
                        ("selection_policy", selection_policy)):
        if not isinstance(field, str) or not field or ":" in field:
            raise ValueError(f"{name} must be a non-empty string without ':', got {field!r}")
    if not _is_int(schema_version):
        raise ValueError(f"schema_version must be an integer, got {schema_version!r}")
    try:
        blob = json.dumps(params or {}, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"cache parameters must be JSON values: {exc}") from None
    digest = hashlib.sha256(blob.encode("utf-8")).hexdigest()[:16]
    return f"{kind}:{provider}:{root}:{contract}:{selection_policy}:v{schema_version}:{digest}"


class FuturesCache:
    """In-process, bounded, thread-safe. Every method takes the time it should use."""

    def __init__(self, *, max_entries: int = DEFAULT_MAX_ENTRIES) -> None:
        self.max_entries = max_entries
        self._entries: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._front: dict[str, str] = {}           # root → the front contract a roll announced
        self._generation: dict[str, int] = {}      # root → the connection generation of a reconnect
        self._evicted = 0
        self._refused: Counter[str] = Counter()
        self._lock = threading.Lock()

    # --- write ---------------------------------------------------------------------------------- #

    def put(self, kind: str, value: Any, *, provider: str, root: str, contract: str | None,
            identity: str, selection_policy: str, schema_version: int, params: dict | None = None,
            event_ns: object, received_ns: object, connection_generation: int | None,
            now_ns: int, ttl_s: float) -> tuple[bool, str | None]:
        """Store `value` with its provenance and original times. (True, None), or (False, reason)
        when the value may not be cached — never a silent drop."""
        if not _is_int(now_ns):
            raise ValueError(f"now_ns must be integer nanoseconds, got {now_ns!r}")
        if (isinstance(ttl_s, bool) or not isinstance(ttl_s, (int, float)) or not math.isfinite(ttl_s)
                or int(ttl_s * _NS) < 1):
            raise ValueError(f"ttl_s must be a finite number of seconds of at least 1 ns, got {ttl_s!r}")
        if connection_generation is not None and not _is_int(connection_generation):
            raise ValueError(f"connection_generation must be an integer or None, got {connection_generation!r}")
        if identity not in EXACT_IDENTITIES or not isinstance(contract, str) or not contract:
            return self._refuse("no_exact_contract")
        if not _is_int(event_ns) or event_ns <= 0:
            return self._refuse("no_event_time")
        if received_ns is not None and (not _is_int(received_ns) or received_ns <= 0):
            return self._refuse("bad_received_time")
        k = key(kind, provider=provider, root=root, contract=contract,
                selection_policy=selection_policy, schema_version=schema_version, params=params)
        entry = {"kind": kind, "root": root, "value": copy.deepcopy(value),
                 "provenance": {"provider": provider, "root": root, "contract": contract,
                                "identity": identity, "selection_policy": selection_policy,
                                "schema_version": schema_version,
                                "connection_generation": connection_generation},
                 "event_ns": event_ns, "received_ns": received_ns, "stored_ns": now_ns,
                 "expires_ns": now_ns + int(ttl_s * _NS)}
        with self._lock:
            if kind in LIVE_KINDS:
                front = self._front.get(root)
                if front is not None and contract != front:
                    return self._refuse_locked("not_front_contract")
                current = self._generation.get(root)
                if current is not None and connection_generation != current:
                    return self._refuse_locked("stale_generation")
            held = self._entries.get(k)
            if held is not None and now_ns <= held["expires_ns"] and event_ns < held["event_ns"]:
                return self._refuse_locked("older_event")
            self._entries.pop(k, None)
            self._entries[k] = entry
            while len(self._entries) > self.max_entries:
                self._entries.popitem(last=False)
                self._evicted += 1
        return True, None

    def _refuse(self, reason: str) -> tuple[bool, str]:
        with self._lock:
            return self._refuse_locked(reason)

    def _refuse_locked(self, reason: str) -> tuple[bool, str]:
        self._refused[reason] += 1
        return False, reason

    # --- read ----------------------------------------------------------------------------------- #

    def get(self, kind: str, *, provider: str, root: str, contract: str, selection_policy: str,
            schema_version: int, params: dict | None = None, now_ns: int, threshold_s: float,
            session_open: bool | None, delay_class: str | None,
            faults: tuple[str, ...] = ()) -> dict[str, Any]:
        """The stored value with its provenance, original times and freshness AT THIS READ; or
        `{hit: False, reason}` (`miss` / `expired`)."""
        if not _is_int(now_ns):
            raise ValueError(f"now_ns must be integer nanoseconds, got {now_ns!r}")
        k = key(kind, provider=provider, root=root, contract=contract,
                selection_policy=selection_policy, schema_version=schema_version, params=params)
        with self._lock:
            entry = self._entries.get(k)
            if entry is None:
                return {"hit": False, "reason": "miss"}
            if now_ns > entry["expires_ns"]:
                del self._entries[k]
                return {"hit": False, "reason": "expired"}
            value = copy.deepcopy(entry["value"])
            provenance = dict(entry["provenance"])
            event_ns, received_ns, stored_ns = entry["event_ns"], entry["received_ns"], entry["stored_ns"]
        fresh = event_freshness.classify(
            event_ns=event_ns, now_ns=now_ns, threshold_s=threshold_s, session_open=session_open,
            delay_class=delay_class, identity_declared=True, faults=faults)
        return {"hit": True, "value": value, "provenance": provenance, "event_ns": event_ns,
                "received_ns": received_ns, "stored_ns": stored_ns, "freshness": fresh.as_dict()}

    # --- invalidation --------------------------------------------------------------------------- #

    def note_roll(self, root: str, front_contract: str) -> int:
        """The root's front is now `front_contract`: drop other contracts' live state. Returns the count.
        Contract codes carry no order here, so the caller serialises roll notices (the latest wins)."""
        with self._lock:
            self._front[root] = front_contract
            return self._drop(lambda e: e["root"] == root and e["kind"] in LIVE_KINDS
                              and e["provenance"]["contract"] != front_contract)

    def note_reconnect(self, root: str, generation: int) -> int:
        """A new connection generation for `root`: drop older generations' live state. Generations
        only move forward — a lower one (a delayed notice) is ignored, counted, and drops nothing."""
        if not _is_int(generation):
            raise ValueError(f"generation must be an integer, got {generation!r}")
        with self._lock:
            current = self._generation.get(root)
            if current is not None and generation < current:
                self._refused["stale_reconnect_notice"] += 1
                return 0
            self._generation[root] = generation
            return self._drop(lambda e: e["root"] == root and e["kind"] in LIVE_KINDS
                              and e["provenance"]["connection_generation"] != generation)

    def invalidate(self, root: str | None = None) -> int:
        """Drop every entry of `root`, or every entry."""
        with self._lock:
            return self._drop(lambda e: root is None or e["root"] == root)

    def _drop(self, match) -> int:
        doomed = [k for k, e in self._entries.items() if match(e)]
        for k in doomed:
            del self._entries[k]
        return len(doomed)

    def stats(self) -> dict[str, Any]:
        with self._lock:
            return {"entries": len(self._entries), "evicted": self._evicted,
                    "refused": dict(sorted(self._refused.items()))}
