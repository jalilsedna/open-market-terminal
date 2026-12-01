"""Futures contract identity — the ONE decision every futures reader consumes (brief 65 S1, C-ID).

Before this module, four readers chose "the" contract by three different rules: the trade stream
and the REST trade flow by a calendar roll, quotes and the entry
plan by a volume race with a quarterly fallback, and the
TickStream NQ observation by the vendor's own declaration (`/symbols` `contract` + `contractSince`).
They can disagree around a roll, and gold's calendar front and its most-active month disagree for
months at a time. This module does not pick a winner among those rules: a resolution names its
`SelectionPolicy`, and evidence produced under another policy is a cross-check, never an override.

Three rules, each failing closed:

1. **An exact contract is a dated code.** `NQZ6` is a contract; `NQ`, `NQ=F`, `NQ1!`, `EURUSD`
   and `QQQ` are not, so they can never resolve — a continuous alias, spot FX or an ETF is never
   an exact futures contract. A code naming another root is refused, never mapped (`MNQZ6` is not
   `NQZ6`: a micro is its own instrument).
2. **Declared is not verified.** A vendor's declaration (`VENDOR_DECLARED_FRONT`) is evidence the
   vendor gives; our own calendar rule is a derivation; a volume race is a measurement. None of
   them is an independent check against the exchange's contract calendar, which no source here
   provides — so `independently_verified` is False on every decision this slice can produce.
3. **Missing or old evidence stays missing.** No evidence → `unavailable`; evidence without a
   contract or without its effective time → `unverified`; evidence past its validity → `stale`.
   Nothing falls back to another policy or to a guessed month.

The vendor's contract-code format is NOT documented (TickStream `/docs/symbols`); this module reads
the CME month-code form (`root + month letter + one- or two-digit year`) and reports anything else
as unrecognised. Continuous history and its stitching rule (`ContinuousSeries`, `quarterly_chain`)
are a different object and stay out of this module. Pure: no I/O, no clock — times arrive as
arguments.
"""

from __future__ import annotations

import math
import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import date
from enum import StrEnum

from marketdata.identity import MONTH_CODES

#: Contract version of these types. Bumped on any change a recorded shadow row depends on.
CONTRACT_VERSION = 1

#: Root + month letter + a one- or two-digit year (`NGV26`, `ESU6`, `6EZ6`, `M2KZ6`). The root is
#: matched lazily, so it is the shortest prefix followed by a month letter and only year digits.
#: Always used with `fullmatch`. One parser for every reader.
_CODE = re.compile(r"(?P<root>[0-9A-Z]+?)(?P<month>[FGHJKMNQUVXZ])(?P<year>\d{1,2})")
#: A futures root as the venues spell them: `ES`, `6E`, `M2K`, `SR3`, `MNQ`.
_ROOT = re.compile(r"[0-9A-Z]{1,4}")

#: Said on every decision: no exchange contract calendar is integrated, so nothing here is checked
#: against the exchange. Brief 69's independent identity validation (contract vs the CME expiration
#: calendar, a roll seen on the tape at the declared epoch) is a later unit.
INDEPENDENT_CHECK_UNAVAILABLE = "no exchange contract-calendar source is integrated"


class SelectionPolicy(StrEnum):
    """How a contract was chosen. Three different rules, never interchangeable."""

    VENDOR_DECLARED_FRONT = "vendor_declared_front"   # the vendor names its front (TickStream /symbols)
    CALENDAR_FRONT = "calendar_front"                 # a per-root calendar roll rule we derive
    MOST_ACTIVE_VOLUME = "most_active_volume"         # highest recent volume among candidates


class IdentityStatus(StrEnum):
    RESOLVED = "resolved"          # an exact contract under the requested policy
    UNVERIFIED = "unverified"      # evidence exists but does not prove an exact contract
    UNAVAILABLE = "unavailable"    # no evidence under the requested policy
    STALE = "stale"                # the newest evidence is past its stated validity


#: What kind of claim each policy's evidence is — said on the decision, never upgraded.
_BASIS = {
    SelectionPolicy.VENDOR_DECLARED_FRONT: "vendor_declared",
    SelectionPolicy.CALENDAR_FRONT: "rule_derived",
    SelectionPolicy.MOST_ACTIVE_VOLUME: "measured",
}


@dataclass(frozen=True)
class ParsedContract:
    """A contract code read as CME month-code form, with its year expanded."""

    code: str             # as given, stripped and upper-cased
    root: str
    month_code: str
    contract_month: str   # "YYYY-MM"
    year_digits: int      # 1 or 2: how many year digits the code carried


def split_contract_code(code: object) -> tuple[str, str, str] | None:
    """`(root, month_letter, year_digits)` of a contract code — 'NGV26' → ('NG', 'V', '26'),
    '6EU6' → ('6E', 'U', '6') — or None when it is not one (a bare root, an alias, a spread)."""
    if not isinstance(code, str):
        return None
    m = _CODE.fullmatch(code.strip().upper())
    return (m["root"], m["month"], m["year"]) if m else None


def parse_contract_code(code: object, *, reference: date) -> ParsedContract | None:
    """A contract code → its root and contract month, or None when it is not one.

    A two-digit year is 20YY. A one-digit year is ambiguous across decades, so it expands to the
    year ending in that digit NEAREST `reference` (a tie goes forward): a front or most-active
    contract is always within months of today, so a code whose nearest expansion lies in the past
    is an expired contract, not a contract ten years out."""
    parts = split_contract_code(code)
    if parts is None:
        return None
    root, letter, yy = parts
    if len(yy) == 2:
        year = 2000 + int(yy)
    else:
        d = int(yy)
        base = reference.year - reference.year % 10 + d
        year = min((base - 10, base, base + 10),
                   key=lambda y: (abs(y - reference.year), y < reference.year))
    month = MONTH_CODES.index(letter) + 1
    return ParsedContract(code=str(code).strip().upper(), root=root, month_code=letter,
                          contract_month=f"{year:04d}-{month:02d}", year_digits=len(yy))


def same_contract(a: object, b: object, *, reference: date) -> bool:
    """Do two codes name the same dated contract? `NGX26` and `NGX6` do; `NQZ6` and `MNQZ6` do
    not. False when either is not a contract code — an unknown is never "the same"."""
    pa, pb = parse_contract_code(a, reference=reference), parse_contract_code(b, reference=reference)
    return (pa is not None and pb is not None
            and (pa.root, pa.contract_month) == (pb.root, pb.contract_month))


@dataclass(frozen=True)
class IdentityEvidence:
    """One source's claim about the contract for a root. Times are Unix seconds.

    `contract` is exactly as the source names it (None = the source named none).
    `effective_from_s` is when the source says the contract took effect (TickStream's
    `contractSince`); `valid_until_s` is the producer's statement of how long the claim holds
    (None = for the session it was computed for)."""

    policy: SelectionPolicy
    source: str
    contract: str | None
    observed_at_s: int
    effective_from_s: int | None = None
    valid_until_s: int | None = None
    exchange: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "policy", SelectionPolicy(self.policy))
        if not self.source or not str(self.source).strip():
            raise ValueError("source is required: every claim names who made it")

    def to_dict(self) -> dict:
        return {"policy": str(self.policy), "source": self.source, "contract": self.contract,
                "observed_at_s": self.observed_at_s, "effective_from_s": self.effective_from_s,
                "valid_until_s": self.valid_until_s, "exchange": self.exchange}


@dataclass(frozen=True)
class ContractIdentity:
    """The resolver's decision for one root, one policy, one session date.

    `contract` is set only when `status` is RESOLVED. `cross_checks` lists what every OTHER
    policy's newest evidence named and whether it is the same contract; a disagreement is
    recorded, never acted on (front month is not most-active)."""

    root: str
    status: IdentityStatus
    policy: SelectionPolicy
    session_date: str                     # YYYY-MM-DD the decision is asserted for (UTC date)
    as_of_s: int
    contract: str | None = None
    contract_month: str | None = None
    exchange: str | None = None
    effective_from_s: int | None = None
    source: str | None = None
    basis: str | None = None              # vendor_declared | rule_derived | measured
    roll_reason: str | None = None
    reason: str | None = None
    evidence: tuple[IdentityEvidence, ...] = ()
    cross_checks: tuple[dict, ...] = ()

    @property
    def resolved(self) -> bool:
        return self.status is IdentityStatus.RESOLVED

    def to_dict(self) -> dict:
        return {"root": self.root, "status": str(self.status), "policy": str(self.policy),
                "session_date": self.session_date, "as_of_s": self.as_of_s,
                "contract": self.contract, "contract_month": self.contract_month,
                "exchange": self.exchange, "effective_from_s": self.effective_from_s,
                "source": self.source, "basis": self.basis,
                "independently_verified": False,
                "independent_check": INDEPENDENT_CHECK_UNAVAILABLE,
                "roll_reason": self.roll_reason, "reason": self.reason,
                "evidence": [e.to_dict() for e in self.evidence],
                "cross_checks": list(self.cross_checks),
                "contract_version": CONTRACT_VERSION}


def _newest(evidence: Iterable[IdentityEvidence]) -> list[IdentityEvidence]:
    """Newest first; among equal observation times the one given LAST wins (later = newer)."""
    items = list(evidence)
    order = sorted(range(len(items)), key=lambda i: (items[i].observed_at_s, i), reverse=True)
    return [items[i] for i in order]


def resolve_contract(root: str, evidence: Iterable[IdentityEvidence], *,
                     policy: SelectionPolicy, session_date: date, now_s: int) -> ContractIdentity:
    """The one resolution: the newest evidence under `policy` for `root`, checked, or why not.

    Checks, in order (the first failure decides): a futures root was asked for; evidence exists
    under the policy; it is within its validity; it names a contract (and, for a vendor
    declaration, its effective time); the code is a dated contract of THIS root; its month is
    not before the session month (expired); its effective time is not after `now_s`."""
    r = (root or "").strip().upper()
    pol = SelectionPolicy(policy)
    items = [e for e in evidence if isinstance(e, IdentityEvidence)]
    base = {"root": r, "policy": pol, "session_date": session_date.isoformat(), "as_of_s": now_s,
            "evidence": tuple(_newest(items))}

    def _out(status: IdentityStatus, reason: str | None = None, **extra) -> ContractIdentity:
        return ContractIdentity(status=status, reason=reason, **base, **extra)

    if not _ROOT.fullmatch(r):
        return _out(IdentityStatus.UNAVAILABLE, "not a futures root")
    mine = _newest(e for e in items if e.policy is pol)
    if not mine:
        return _out(IdentityStatus.UNAVAILABLE, f"no {pol} evidence for {r}")
    ev = mine[0]
    found = {"source": ev.source, "basis": _BASIS[pol], "exchange": ev.exchange}
    checks = _cross_checks(ev, items, pol, session_date)
    if ev.valid_until_s is not None and now_s > ev.valid_until_s:
        return _out(IdentityStatus.STALE,
                    f"{pol} evidence observed {now_s - ev.observed_at_s} s ago is past its validity",
                    cross_checks=checks, **found)
    if not ev.contract:
        return _out(IdentityStatus.UNVERIFIED, "the source named no contract",
                    cross_checks=checks, **found)
    if pol is SelectionPolicy.VENDOR_DECLARED_FRONT and ev.effective_from_s is None:
        return _out(IdentityStatus.UNVERIFIED,
                    "the vendor gave no effective time (contractSince): treat as unverified",
                    cross_checks=checks, **found)
    parsed = parse_contract_code(ev.contract, reference=session_date)
    if parsed is None:
        return _out(IdentityStatus.UNVERIFIED,
                    "contract code not recognised as root + month + year",
                    cross_checks=checks, **found)
    if parsed.root != r:
        return _out(IdentityStatus.UNVERIFIED,
                    f"contract {parsed.code} is a {parsed.root} contract, not {r} "
                    "(never mapped across roots)", cross_checks=checks, **found)
    if parsed.contract_month < session_date.isoformat()[:7]:
        return _out(IdentityStatus.UNVERIFIED,
                    f"contract {parsed.code} ({parsed.contract_month}) is before the session "
                    "month: expired", cross_checks=checks, **found)
    if ev.effective_from_s is not None and ev.effective_from_s > now_s:
        return _out(IdentityStatus.UNVERIFIED, "the effective time is in the future",
                    cross_checks=checks, **found)
    return _out(IdentityStatus.RESOLVED, contract=parsed.code,
                contract_month=parsed.contract_month, effective_from_s=ev.effective_from_s,
                roll_reason=_roll_reason(mine, session_date), cross_checks=checks, **found)


def _roll_reason(mine: list[IdentityEvidence], session_date: date) -> str | None:
    """Why the contract is not the one the previous claim under the same policy named."""
    current = mine[0]
    previous = next((e for e in mine[1:] if e.contract), None)
    if previous is None or same_contract(previous.contract, current.contract,
                                         reference=session_date):
        return None
    when = (f" effective {current.effective_from_s}" if current.effective_from_s is not None
            else "")
    return f"{current.source}: {previous.contract} → {current.contract}{when}"


def _cross_checks(ev: IdentityEvidence, items: list[IdentityEvidence],
                  pol: SelectionPolicy, session_date: date) -> tuple[dict, ...]:
    out = []
    for other in sorted({e.policy for e in items if e.policy is not pol}, key=str):
        o = _newest(e for e in items if e.policy is other)[0]
        out.append({"policy": str(other), "source": o.source, "contract": o.contract,
                    "same_contract": same_contract(o.contract, ev.contract,
                                                   reference=session_date)})
    return tuple(out)


# --- roll boundaries: which contract a root-stamped print belongs to ------------------------ #

@dataclass(frozen=True)
class ContractEpoch:
    """A contract in force from `effective_from_s` (inclusive, whole Unix seconds) until the next
    epoch's start. TickStream's root stream carries no contract on a print, so a print is placed
    by its own event time against these epochs."""

    contract: str
    effective_from_s: int


def assign_epoch(ts_s: float, epochs: Sequence[ContractEpoch]) -> tuple[str | None, str | None]:
    """`(contract, None)` for the epoch a print at `ts_s` belongs to, or `(None, why)`.

    A print in the same whole second as an epoch's start is AMBIGUOUS — the effective time is
    stamped to the second, so it may belong to either contract — and is never silently assigned.
    A print before the first known epoch is UNATTRIBUTED, not given to the first contract."""
    if not isinstance(ts_s, (int, float)) or isinstance(ts_s, bool) or not math.isfinite(ts_s):
        return None, "bad_ts"
    ordered = sorted(epochs, key=lambda e: e.effective_from_s)
    if not ordered or ts_s < ordered[0].effective_from_s:
        return None, "before_first_epoch"
    if any(math.floor(ts_s) == e.effective_from_s for e in ordered):
        return None, "ambiguous_roll_second"
    return [e for e in ordered if e.effective_from_s <= ts_s][-1].contract, None


def partition_by_contract(events: Iterable[dict], epochs: Sequence[ContractEpoch], *,
                          ts_key: str = "ts_s") -> dict:
    """Split prints by contract epoch so no CVD, book or cache ever spans a roll. Every print is
    accounted for: `by_contract` plus the ones `excluded` with their reason. Nothing is dropped
    from the source — this is a read over the recording, never a rewrite of it."""
    by_contract: dict[str, list[dict]] = {}
    excluded: dict[str, list[dict]] = {}
    for ev in events:
        contract, why = assign_epoch(ev.get(ts_key) if isinstance(ev, dict) else None, epochs)
        if contract is None:
            excluded.setdefault(why or "bad_ts", []).append(ev)
        else:
            by_contract.setdefault(contract, []).append(ev)
    return {"by_contract": by_contract, "excluded": excluded}
