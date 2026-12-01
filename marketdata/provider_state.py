"""The owner-DECLARED state of a market-data subscription (brief 74, contract C-PROV's entitlement half).

"Enabled" used to mean "a key string exists" (a key-based `enabled` check). After the owner's
non-renewal of a provider (2026-10-17) a retained key read as configured, every call was made and refused,
and the surfaces told the operator to "add the key" — advice that cannot help. A key is not an
entitlement. This module is the one place a declared subscription state is parsed and worded:

- ``""`` (unset) or ``"active"`` → ACTIVE: today's behaviour, byte for byte — whether a read works is
  still decided by the key and the provider's own answer.
- ``"not_renewed"`` → NOT_RENEWED: the owner declared the subscription lapsed. No request is made, and
  every refusal carries `NOT_RENEWED_REASON`, whatever the key says.
- anything else → INVALID: a visible configuration error, never a silent default. It fails CLOSED (no
  request), because the operator was trying to say something and an unparsed value must not resume
  calls to a lapsed provider.

The repo's precedent for a declared absence is `vx_curve_source=none` (`services/term_structure.py`):
explicitly unavailable, never substituted. Declaring a provider not renewed never routes its reads to
another provider. Pure, stdlib-only, no I/O (`tests/test_marketdata_layering.py`).
"""
from __future__ import annotations

ACTIVE = "active"
NOT_RENEWED = "not_renewed"
INVALID = "invalid"

#: The values an operator may set. Unset/empty means ACTIVE.
ACCEPTED = (ACTIVE, NOT_RENEWED)

#: The ONE reason every surface shows for a declared-lapsed provider (brief 74). Deliberately not
#: parameterised by provider name, like every `services/degrade.py` reason: which provider is a chain
#: detail, and `/doctor` names it.
NOT_RENEWED_REASON = "provider not renewed (owner decision) — no request is made"

#: The reason for an unrecognised declared value. Names the accepted ones, not the offending value
#: (a mistyped value can be anything; the setting itself is shown in Settings).
INVALID_REASON = ("provider status setting is not recognised (accepted: active, not_renewed) — "
                  "no request is made")


#: A vendor the owner RETIRED (brief 76 R6, owner decision 2026-10-28: two vendors, both declared
#: lapsed on 2026-10-25). Its adapter code is deleted, so no setting can resume it: every read that only it
#: served answers with this kind and reason — never a zero, a neutral reading, an empty success or
#: another provider's number. A read that still has a working retained source keeps that source; this
#: is only for the capabilities that had none (`docs/openbb-removal.md` § R6 lists them).
RETIRED = "provider_retired"
RETIRED_REASON = "provider retired (owner decision) — this read has no other source yet"


class ProviderRetired(RuntimeError):
    """A read whose only provider was retired (brief 76 R6). Carries `kind = RETIRED`, so
    `services/degrade.reason` words it and `degrade.provider_failure` treats it as a provider's
    refusal, not a code defect. `what` names the read in the log, never on a surface."""

    kind = RETIRED
    #: A fixed answer, made with no request, so `circuit.guarded` does not count it as a failure.
    counts_toward_breaker = False

    def __init__(self, what: str = "") -> None:
        super().__init__(f"{RETIRED}: {what}" if what else RETIRED)


def parse(raw: object) -> str:
    """ACTIVE, NOT_RENEWED or INVALID for a declared value (case and surrounding space ignored)."""
    value = str(raw if raw is not None else "").strip().lower()
    if value in ("", ACTIVE):
        return ACTIVE
    if value == NOT_RENEWED:
        return NOT_RENEWED
    return INVALID


def reason(state: str) -> str | None:
    """The refusal reason for a parsed state, or None when the state allows requests."""
    if state == NOT_RENEWED:
        return NOT_RENEWED_REASON
    if state == INVALID:
        return INVALID_REASON
    return None
