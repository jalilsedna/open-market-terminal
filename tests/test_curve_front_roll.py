"""The live-roll commodity curve of a retired vendor is gone.

The GC/CL/NG forward curve was built from the per-expiry contracts of that vendor; it is deleted with the vendor
and its curve route is removed. The curves now read the stored
Databento daily curve. Its roll calendar is not moved: the one
contract decision is `marketdata/contract_identity.py`.
Network-free.
"""
from __future__ import annotations

from marketdata import provider_state
from services import term_structure


def test_no_commodity_curve_names_the_retired_route():
    for code in ("GC", "SI", "CL", "NG"):
        assert term_structure.CURVE_SPECS[code][2] == "databento_stored"
        assert term_structure._unavailable_reason(code) != provider_state.RETIRED_REASON
