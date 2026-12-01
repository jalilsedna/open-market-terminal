"""The data service in front of the Databento `ohlcv-1h` adapter (MAR-302 phase 4).

Scripts and services reach the adapter through this module, not through `providers` (layering rule,
`tests/test_tickstream_nq_layering.py`). It adds the client and the contract ranges of the stored series.
"""
from __future__ import annotations

from dataservices import databento_futures as dbf
from providers.databento import hourly as _h

#: The full roots of the stored daily series (owner yes 2026-11-29: 2.6589 USD for these nine).
ROOTS = ("NQ", "ES", "YM", "GC", "SI", "HG", "6E", "6B", "CL")

plan = _h.plan
buy = _h.buy
raw_path = _h.raw_path
stored_files = _h.stored_files
read_records = _h.read_records
count_records = _h.count_records
read_store = _h.read_store
contract_ranges = dbf.contract_ranges

__all__ = ["ROOTS", "buy", "client", "contract_ranges", "count_records", "plan", "raw_path", "read_records", "read_store", "stored_files"]


def client():
    """The Databento client (`DATABENTO_API_KEY`). Raises `RuntimeError` without the key."""
    return dbf.client()
