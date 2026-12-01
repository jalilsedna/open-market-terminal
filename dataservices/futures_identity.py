"""Futures contract identity — the provider-neutral service every futures reader asks (brief 65 S1).

One decision per root: `resolve(root)` runs `marketdata.contract_identity.resolve_contract` under
`POLICY` over the evidence held here. The policy is the vendor-declared front because TickStream,
the selected futures source (owner decision 69-Q1), can only serve its own front contract: a root
cannot be addressed by expiry, so the identity of anything it serves IS its declaration. Our
calendar rule and the volume race are recorded as cross-checks and never override it.

Evidence today: the shared TickStream feed (`dataservices/tickstream_runtime.py`) records every
`/symbols` read it makes (`record_vendor_declaration`), declared or not, for each configured root.
Each claim expires after two poll intervals. No other root has a declaration source, so every other root resolves
`unavailable`, truthfully. Nothing here opens a connection or reads a provider.

`admit(consumer, root, candidate, candidate_policy)` is the one call a reader makes where it picks or
labels a contract:
  * flag OFF (`futures_contract_identity_v2`, the default) → True: the reader keeps today's pick
    byte-for-byte, and the call records a shadow row — what the resolver decided and whether the
    reader's pick is that same dated contract;
  * flag ON → True only when the decision is RESOLVED and the candidate is the same dated contract
    (spellings may differ: `NGX26` is `NGX6`); otherwise False, and the reader fails closed. A reader
    never switches to the resolver's contract by itself: it cannot know its provider's spelling, and
    a refusal is honest where a silent re-pick would be a price-scale switch.
It never raises: a failure after the flag is read keeps today's behaviour with the flag OFF and refuses
with it ON; a failure READING the flag refuses.

The session date is the UTC date: exchange session boundaries are brief 65 S3's, not this slice's.
The shadow report is shown on the owner-only feed status (`/tickstream/feed/status`). A refusal reason never names the
declared contract.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import Counter, deque
from datetime import UTC, datetime

from config import get_settings
from marketdata.contract_identity import (
    ContractIdentity,
    IdentityEvidence,
    SelectionPolicy,
    resolve_contract,
    same_contract,
)

_log = logging.getLogger(__name__)

POLICY = SelectionPolicy.VENDOR_DECLARED_FRONT
SHADOW_ROWS = 200
#: (reader, root) pairs held in the latest-row map; readers × registered roots stay far below it.
_LATEST_MAX = 500
#: Declarations kept per root: the newest decides, the one before names a roll.
_KEEP = 2

_lock = threading.Lock()
_declared: dict[str, list[IdentityEvidence]] = {}
#: The newest shadow row per (reader, root), and a bounded log of the rows that CHANGED the
#: comparison — a reader that polls the same answer every minute adds one row, not thousands.
_latest: dict[tuple[str, str], dict] = {}
_changes: deque[dict] = deque(maxlen=SHADOW_ROWS)
_tally: Counter[tuple[str, str]] = Counter()


def enabled() -> bool:
    """`futures_contract_identity_v2` — default OFF; a separate owner act turns it on."""
    return bool(getattr(get_settings(), "futures_contract_identity_v2", False))


def _now() -> int:
    return int(time.time())


def _root(symbol: str) -> str:
    r = (symbol or "").strip().upper()
    return r[:-2] if r.endswith("=F") else r


def record_vendor_declaration(root: str, *, contract: str | None, effective_from_s: int | None,
                              observed_at_s: int, valid_for_s: int, source: str,
                              exchange: str | None = None) -> None:
    """One vendor identity read, declared or not. A read that declared nothing is recorded too:
    "could not look" must replace the last declaration, never leave it standing."""
    ev = IdentityEvidence(policy=POLICY, source=source, contract=contract,
                          observed_at_s=int(observed_at_s), effective_from_s=effective_from_s,
                          valid_until_s=int(observed_at_s) + int(valid_for_s), exchange=exchange)
    with _lock:
        held = _declared.setdefault(_root(root), [])
        held.append(ev)
        del held[:-_KEEP]


def resolve(root: str, *, now_s: int | None = None,
            extra: tuple[IdentityEvidence, ...] = ()) -> ContractIdentity:
    """The decision for `root` now (UTC session date), over the held declarations plus `extra`
    cross-check evidence."""
    now = _now() if now_s is None else int(now_s)
    r = _root(root)
    with _lock:
        held = tuple(_declared.get(r, ()))
    return resolve_contract(r, held + tuple(extra), policy=POLICY,
                            session_date=datetime.fromtimestamp(now, UTC).date(), now_s=now)


def admit(consumer: str, root: str, candidate: str | None, candidate_policy: SelectionPolicy, *,
          now_s: int | None = None) -> bool:
    """May `consumer` use `candidate` as `root`'s contract? See the module docstring."""
    on = True                                 # until the flag is read, a failure refuses
    try:
        on = enabled()
        now = _now() if now_s is None else int(now_s)
        extra = () if SelectionPolicy(candidate_policy) is POLICY else (IdentityEvidence(
            policy=candidate_policy, source=f"reader:{consumer}", contract=candidate,
            observed_at_s=now),)
        decision = resolve(root, now_s=now, extra=extra)
        same = decision.resolved and same_contract(
            candidate, decision.contract, reference=datetime.fromtimestamp(now, UTC).date())
        _record(consumer, candidate, candidate_policy, decision, same, on, now)
    except Exception as exc:  # noqa: BLE001 — identity must never sink a reader; ON fails closed
        _log.warning("futures-identity: %s %s shadow failed (%s)", consumer, root,
                     type(exc).__name__)
        return not on
    return same if on else True


def _record(consumer: str, candidate: str | None, candidate_policy: SelectionPolicy,
            decision: ContractIdentity, same: bool, on: bool, now: int) -> None:
    outcome = ("same_contract" if same else
               "different_contract" if decision.resolved else f"decision_{decision.status}")
    row = {"at_s": now, "consumer": consumer, "root": decision.root, "flag_on": on,
           "candidate": {"contract": candidate, "policy": str(candidate_policy)},
           "decision": {"status": str(decision.status), "contract": decision.contract,
                        "source": decision.source, "reason": decision.reason,
                        "roll_reason": decision.roll_reason},
           "outcome": outcome, "admitted": same if on else True}
    key = (consumer, decision.root)
    same_as = ("flag_on", "candidate", "decision", "outcome")
    with _lock:
        prev = _latest.get(key)
        if prev is None or any(prev[k] != row[k] for k in same_as):
            _changes.append(row)
        if prev is not None or len(_latest) < _LATEST_MAX:
            _latest[key] = row
        _tally[(consumer, outcome)] += 1


def refusal_reason(root: str) -> str:
    """The reader-facing reason when `admit` refused — it never names the declared contract."""
    return (f"futures contract identity: {_root(root)} has no resolved contract matching this "
            "read (contract identity v2)")


def shadow_report(limit: int = 50) -> dict:
    """What the resolver decided and how every reader's pick compared (owner-only surface)."""
    with _lock:
        roots = sorted(_declared)
        latest = [_latest[k] for k in sorted(_latest)]
        changes = list(_changes)[-limit:]
        tally = [{"consumer": c, "outcome": o, "count": n} for (c, o), n in sorted(_tally.items())]
    return {"flag": "futures_contract_identity_v2", "flag_on": enabled(), "policy": str(POLICY),
            "session_basis": "UTC date (exchange sessions are brief 65 S3's)",
            "decisions": {r: resolve(r).to_dict() for r in roots},
            "latest": latest, "changes": changes, "tally": tally,
            "note": "in-process: a restart forgets it; shadow only while the flag is OFF"}
