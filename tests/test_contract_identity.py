"""The one futures contract-identity resolver (`marketdata/contract_identity.py`).

Pure tests: every time is an argument, every code is a literal. Synthetic evidence only — no row here
was read from a vendor. `NQZ6` mirrors the vendor-declared contract the box read on 2026-10-17
used as a plain string.
"""
from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from marketdata.contract_identity import (
    INDEPENDENT_CHECK_UNAVAILABLE,
    ContractEpoch,
    IdentityEvidence,
    IdentityStatus,
    SelectionPolicy,
    assign_epoch,
    parse_contract_code,
    partition_by_contract,
    resolve_contract,
    same_contract,
    split_contract_code,
)

DAY = date(2026, 10, 20)
NOW = int(datetime(2026, 10, 20, 15, 0, tzinfo=UTC).timestamp())
SINCE = NOW - 30 * 86400          # the front became NQZ6 a month ago
V = SelectionPolicy.VENDOR_DECLARED_FRONT
CAL = SelectionPolicy.CALENDAR_FRONT
MA = SelectionPolicy.MOST_ACTIVE_VOLUME


def _declared(contract="NQZ6", *, since=SINCE, at=NOW - 60, valid_for=600, source="tickstream:/symbols"):
    return IdentityEvidence(policy=V, source=source, contract=contract, observed_at_s=at,
                            effective_from_s=since, valid_until_s=at + valid_for, exchange="CME")


def _resolve(evidence, root="NQ", policy=V, *, day=DAY, now=NOW):
    return resolve_contract(root, evidence, policy=policy, session_date=day, now_s=now)


# --- parsing: root, month, year ---------------------------------------------------------------- #

@pytest.mark.parametrize("code, root, month", [
    ("NQZ6", "NQ", "2026-12"), ("NGX26", "NG", "2026-11"), ("NGX6", "NG", "2026-11"),
    ("6EZ6", "6E", "2026-12"), ("M2KZ6", "M2K", "2026-12"), ("MNQZ6", "MNQ", "2026-12"),
    ("ZNZ6", "ZN", "2026-12"), ("QMZ6", "QM", "2026-12"), ("SR3H7", "SR3", "2027-03"),
    ("esh7", "ES", "2027-03"), (" GCZ6 ", "GC", "2026-12"),
])
def test_a_contract_code_parses_to_its_root_and_month(code, root, month):
    p = parse_contract_code(code, reference=DAY)
    assert (p.root, p.contract_month) == (root, month)


@pytest.mark.parametrize("code, month", [
    ("ESZ6", "2026-12"), ("ESH7", "2027-03"), ("ESZ5", "2025-12"),   # nearest decade: Z5 is LAST year
    ("ESZ1", "2031-12"),                                              # a 2021/2031 tie goes forward
    ("ESZ26", "2026-12"), ("ESZ30", "2030-12"),                       # two digits are never guessed
])
def test_a_one_digit_year_expands_to_the_nearest_decade(code, month):
    assert parse_contract_code(code, reference=DAY).contract_month == month


@pytest.mark.parametrize("not_a_contract", [
    "NQ", "NQ=F", "NQ1!", "@NQ", "EURUSD", "QQQ", "SPY", "^NDX", "6E", ":ESZ6-ESH7", "NQZ",
    "NQZ636", "", "   ", None, 123, "NQZ6\nX",
])
def test_aliases_spot_fx_etfs_and_bare_roots_are_not_contracts(not_a_contract):
    assert parse_contract_code(not_a_contract, reference=DAY) is None
    assert split_contract_code(not_a_contract) is None


def test_two_spellings_of_one_contract_are_the_same_and_a_micro_is_not():
    assert same_contract("NGX26", "NGX6", reference=DAY)
    assert not same_contract("NQZ6", "MNQZ6", reference=DAY)
    assert not same_contract("NQZ6", "NQH7", reference=DAY)
    assert not same_contract(None, None, reference=DAY)       # two unknowns are never "the same"
    assert not same_contract("NQ=F", "NQ=F", reference=DAY)


# --- the resolution ---------------------------------------------------------------------------- #

def test_a_vendor_declaration_resolves_as_declared_never_as_verified():
    d = _resolve([_declared()])
    assert d.status is IdentityStatus.RESOLVED and d.resolved
    assert (d.contract, d.contract_month, d.exchange) == ("NQZ6", "2026-12", "CME")
    assert d.effective_from_s == SINCE and d.policy is V and d.basis == "vendor_declared"
    out = d.to_dict()
    assert out["independently_verified"] is False
    assert out["independent_check"] == INDEPENDENT_CHECK_UNAVAILABLE
    assert out["status"] == "resolved" and out["session_date"] == "2026-10-20"


@pytest.mark.parametrize("ev, status, why", [
    ([], IdentityStatus.UNAVAILABLE, "no vendor_declared_front evidence"),
    ([_declared(None)], IdentityStatus.UNVERIFIED, "named no contract"),
    ([_declared(since=None)], IdentityStatus.UNVERIFIED, "contractSince"),
    ([_declared("NQ=F")], IdentityStatus.UNVERIFIED, "not recognised"),
    ([_declared("QQQ")], IdentityStatus.UNVERIFIED, "not recognised"),
    ([_declared("NQ")], IdentityStatus.UNVERIFIED, "not recognised"),
])
def test_missing_metadata_never_resolves(ev, status, why):
    d = _resolve(ev)
    assert d.status is status and why in d.reason
    assert d.contract is None and d.contract_month is None


def test_stale_identity_is_stale_not_resolved():
    d = _resolve([_declared(at=NOW - 700, valid_for=600)])
    assert d.status is IdentityStatus.STALE and d.contract is None
    assert _resolve([_declared(at=NOW - 600, valid_for=600)]).resolved   # the boundary second holds


def test_an_unverified_read_replaces_the_last_declaration():
    # "could not look" must never turn into "nothing changed": the NEWEST evidence decides.
    older = _declared("NQZ6", at=NOW - 300)
    newer = IdentityEvidence(policy=V, source="tickstream:/symbols", contract=None,
                             observed_at_s=NOW - 10, valid_until_s=NOW + 590)
    assert _resolve([older, newer]).status is IdentityStatus.UNVERIFIED


@pytest.mark.parametrize("root, code, ok", [
    ("NQ", "NQZ6", True), ("MNQ", "MNQZ6", True), ("NQ", "MNQZ6", False), ("MNQ", "NQZ6", False),
    ("ES", "MESZ6", False), ("GC", "MGCZ6", False), ("MGC", "MGCZ6", True),
])
def test_each_micro_is_its_own_contract_and_never_mapped(root, code, ok):
    d = _resolve([_declared(code)], root=root)
    assert d.resolved is ok
    if not ok:
        assert "never mapped across roots" in d.reason and d.contract is None


@pytest.mark.parametrize("root", ["NQ=F", "EURUSD", "", "  ", "NQ 1"])
def test_a_symbol_that_is_not_a_futures_root_is_unavailable(root):
    d = _resolve([_declared()], root=root)
    assert d.status is IdentityStatus.UNAVAILABLE and d.reason == "not a futures root"


def test_an_expired_contract_is_never_the_front():
    d = _resolve([_declared("NQU6")])           # September 2026, asked on 2026-10-20
    assert d.status is IdentityStatus.UNVERIFIED and "expired" in d.reason
    assert _resolve([_declared("NQZ5")]).status is IdentityStatus.UNVERIFIED


def test_an_effective_time_in_the_future_is_unverified():
    d = _resolve([_declared(since=NOW + 5)])
    assert d.status is IdentityStatus.UNVERIFIED and "future" in d.reason


def test_a_roll_names_both_contracts_and_its_effective_time():
    # Session 2026-09-18, so the September contract is not yet expired by the month rule.
    now = int(datetime(2026, 9, 18, 15, tzinfo=UTC).timestamp())
    roll_at = now - 3600
    d = _resolve([_declared("NQU6", since=now - 90 * 86400, at=now - 7200),
                  _declared("NQZ6", since=roll_at, at=now - 60)], day=date(2026, 9, 18), now=now)
    assert d.resolved and d.contract == "NQZ6"
    assert d.roll_reason == f"tickstream:/symbols: NQU6 → NQZ6 effective {roll_at}"
    assert _resolve([_declared(), _declared(at=NOW - 30)]).roll_reason is None   # no change, no roll


def test_calendar_front_and_most_active_disagree_without_overriding_each_other():
    # Late July: gold's calendar front is August (GCQ6) while December (GCZ6) carries the volume.
    day = date(2026, 7, 25)
    now = int(datetime(2026, 7, 25, 15, tzinfo=UTC).timestamp())
    cal = IdentityEvidence(policy=CAL, source="rule:front_contract", contract="GCQ6", observed_at_s=now)
    ma = IdentityEvidence(policy=MA, source="measure:most_active", contract="GCZ6", observed_at_s=now)
    by_cal = _resolve([cal, ma], root="GC", policy=CAL, day=day, now=now)
    by_ma = _resolve([cal, ma], root="GC", policy=MA, day=day, now=now)
    assert by_cal.contract == "GCQ6" and by_cal.basis == "rule_derived"
    assert by_ma.contract == "GCZ6" and by_ma.basis == "measured"
    assert by_cal.cross_checks == ({"policy": "most_active_volume", "source": "measure:most_active",
                                    "contract": "GCZ6", "same_contract": False},)
    # The vendor policy has no evidence here: it is unavailable, never filled from the others.
    by_vendor = _resolve([cal, ma], root="GC", policy=V, day=day, now=now)
    assert by_vendor.status is IdentityStatus.UNAVAILABLE and by_vendor.contract is None


def test_cross_checks_compare_dated_contracts_not_spellings():
    cal = IdentityEvidence(policy=CAL, source="rule", contract="NGZ26", observed_at_s=NOW)
    d = _resolve([_declared("NGZ6"), cal], root="NG")
    assert d.resolved and d.cross_checks[0]["same_contract"] is True


def test_evidence_requires_a_source():
    with pytest.raises(ValueError):
        IdentityEvidence(policy=V, source=" ", contract="NQZ6", observed_at_s=NOW)


# --- roll boundaries: no print is placed in two contracts --------------------------------------- #

EPOCHS = (ContractEpoch("NQU6", 1_000), ContractEpoch("NQZ6", 2_000))


@pytest.mark.parametrize("ts, contract, why", [
    (1_500, "NQU6", None), (1_999.999, "NQU6", None), (2_001, "NQZ6", None),
    (2_000, None, "ambiguous_roll_second"), (2_000.4, None, "ambiguous_roll_second"),
    (1_000.2, None, "ambiguous_roll_second"),
    (999, None, "before_first_epoch"), (float("nan"), None, "bad_ts"), (None, None, "bad_ts"),
    (True, None, "bad_ts"),
])
def test_a_print_is_placed_by_its_own_time_and_the_roll_second_is_ambiguous(ts, contract, why):
    assert assign_epoch(ts, EPOCHS) == (contract, why)
    assert assign_epoch(1_500, reversed(EPOCHS)) == ("NQU6", None)       # order of epochs is irrelevant
    assert assign_epoch(1_500, ()) == (None, "before_first_epoch")


def test_a_roll_never_produces_a_mixed_contract_partition():
    prints = [{"ts_s": t, "size": 1} for t in (900, 1_500, 1_999, 2_000, 2_500, 3_000)]
    before = [dict(p) for p in prints]
    out = partition_by_contract(prints, EPOCHS)
    assert {c: [p["ts_s"] for p in ps] for c, ps in out["by_contract"].items()} == {
        "NQU6": [1_500, 1_999], "NQZ6": [2_500, 3_000]}
    assert {k: [p["ts_s"] for p in v] for k, v in out["excluded"].items()} == {
        "before_first_epoch": [900], "ambiguous_roll_second": [2_000]}
    assert sum(map(len, out["by_contract"].values())) + sum(map(len, out["excluded"].values())) == 6
    assert prints == before                                               # the source is never rewritten
