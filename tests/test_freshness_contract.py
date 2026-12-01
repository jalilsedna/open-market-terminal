"""services/freshness.py — the Phase 5 five-state freshness/actionability presentation contract.

See docs/freshness-contract.json for the approved contract this pins. Pure
function, no network.
"""
from __future__ import annotations

from services.freshness import freshness_metadata


def test_all_five_states_pass_through_unchanged():
    for state in ("live", "closed", "complete", "stale", "unknown", "degraded"):
        meta = freshness_metadata(state=state, observed_at="2026-08-21T10:00:00Z",
                                   age_seconds=5.0, provider="test-provider")
        assert meta["state"] == state


def test_invalid_state_degrades_to_unknown_never_raises():
    meta = freshness_metadata(state="not-a-real-state", observed_at="2026-08-21T10:00:00Z",
                               age_seconds=5.0, provider="test-provider")
    assert meta["state"] == "unknown"


def test_missing_state_degrades_to_unknown():
    meta = freshness_metadata(state="", observed_at=None, age_seconds=None, provider=None)
    assert meta["state"] == "unknown"
    assert meta["observed_at"] is None
    assert meta["age_seconds"] is None
    assert meta["provider"] is None


def test_tradeability_verified_can_only_be_true_for_live():
    # A caller cannot assert tradeability for a non-live state — the helper refuses it.
    for state in ("closed", "complete", "stale", "unknown", "degraded"):
        meta = freshness_metadata(state=state, observed_at="2026-08-21T10:00:00Z",
                                   age_seconds=5.0, provider="p", tradeability_verified=True)
        assert meta["tradeability_verified"] is False
    live_meta = freshness_metadata(state="live", observed_at="2026-08-21T10:00:00Z",
                                    age_seconds=5.0, provider="p", tradeability_verified=True)
    assert live_meta["tradeability_verified"] is True
    live_meta_unverified = freshness_metadata(state="live", observed_at="2026-08-21T10:00:00Z",
                                               age_seconds=5.0, provider="p")
    assert live_meta_unverified["tradeability_verified"] is False


def test_malformed_age_and_delay_are_dropped_not_coerced():
    meta = freshness_metadata(state="closed", observed_at="x", age_seconds="fifteen minutes",
                               provider="p", delay_seconds="a while", available_sources="two",
                               required_sources=3.5)
    assert meta["age_seconds"] is None
    assert meta["delay_seconds"] is None
    assert meta["available_sources"] is None
    assert meta["required_sources"] is None


def test_degraded_source_counts_and_missing_sources_pass_through():
    meta = freshness_metadata(state="degraded", observed_at="2026-08-21T10:00:00Z",
                               age_seconds=50.0, provider="composed",
                               available_sources=2, required_sources=3,
                               missing_sources=["cboe", "cftc"])
    assert meta["available_sources"] == 2
    assert meta["required_sources"] == 3
    assert meta["missing_sources"] == ["cboe", "cftc"]


def test_missing_sources_defaults_to_empty_list_and_is_always_a_list():
    meta = freshness_metadata(state="unknown", observed_at=None, age_seconds=None, provider=None)
    assert meta["missing_sources"] == []


def test_full_field_shape_is_stable():
    meta = freshness_metadata(state="live", observed_at="2026-08-21T10:00:00Z", age_seconds=1.0,
                               provider="p")
    assert set(meta) == {
        "state", "observed_at", "age_seconds", "provider", "delay_seconds",
        "available_sources", "required_sources", "missing_sources", "tradeability_verified",
    }


def test_the_retired_delayed_state_degrades_to_unknown():
    meta = freshness_metadata(state="delayed", observed_at="x", age_seconds=1.0, provider="p")
    assert meta["state"] == "unknown"


def test_the_contract_file_lists_closed_and_not_delayed():
    import json
    import pathlib
    c = json.loads(pathlib.Path("docs/freshness-contract.json").read_text(encoding="utf-8"))
    allowed = c["domContract"]["allowedValues"]
    assert "closed" in allowed
    assert "delayed" not in allowed
    assert "closed" in c["states"]
    assert "delayed" not in c["states"]
    assert "DELAY" not in c["states"]["closed"]["ageDisplay"]
