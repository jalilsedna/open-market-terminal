"""An owner-DECLARED provider state: a key string is not an entitlement.

The contract has no consumer today. A declared status is one of {unset/"active", "not_renewed"}; anything else fails closed. Unset keeps every
message and payload as it was (acceptance (c)); "not_renewed" makes no request and every refusal
says so from ONE wording (`marketdata/provider_state.py`), never "add the key" (acceptance (a)/(b));
an unrecognised value is a named configuration error, never a silent default (acceptance (d)).

This file imports no `obb_layer` module, so the legacy-edge ratchet does not move. Network-free.
"""
from __future__ import annotations

import pytest

from marketdata import provider_state

# --- the contract ------------------------------------------------------------------------------ #

@pytest.mark.parametrize(("raw", "state"), [
    (None, "active"), ("", "active"), ("  ", "active"), ("active", "active"), (" Active ", "active"),
    ("not_renewed", "not_renewed"), ("NOT_RENEWED", "not_renewed"),
    ("not renewed", "invalid"), ("off", "invalid"), ("none", "invalid"), ("1", "invalid"),
])
def test_parse(raw, state):
    assert provider_state.parse(raw) == state


def test_only_a_declared_lapse_or_an_invalid_value_has_a_reason():
    assert provider_state.reason(provider_state.ACTIVE) is None
    assert provider_state.reason(provider_state.NOT_RENEWED) == provider_state.NOT_RENEWED_REASON
    assert provider_state.reason(provider_state.INVALID) == provider_state.INVALID_REASON
    for text in (provider_state.NOT_RENEWED_REASON, provider_state.INVALID_REASON):
        assert "no request is made" in text and "key" not in text.lower()


# --- surfaces ---------------------------------------------------------------------------------- #

def test_degrade_words_the_declared_kinds_from_the_contract():
    from services import degrade

    class Declared(RuntimeError):
        def __init__(self, kind):
            super().__init__("detail")
            self.kind = kind

    assert degrade.reason(Declared("not_renewed")) == provider_state.NOT_RENEWED_REASON
    assert degrade.reason(Declared("invalid")) == provider_state.INVALID_REASON
