"""The data service in front of the Databento `definition` adapter (MAR-302).

Scripts and services reach the adapter through this module, not through `providers` (layering rule,
`tests/test_tickstream_nq_layering.py`). It adds the client and the window start of the full history.
"""
from __future__ import annotations

from providers.databento import definitions as _d
from providers.databento.futures_cost import DATASET_START

ROOTS = _d.ROOTS
plan = _d.plan
buy = _d.buy
raw_path = _d.raw_path
stored_files = _d.stored_files
read_records = _d.read_records

__all__ = ["DATASET_START", "ROOTS", "buy", "client", "plan", "raw_path", "read_records", "stored_files"]


def client():
    """The Databento client (`DATABENTO_API_KEY`). Raises `RuntimeError` without the key."""
    from dataservices import databento_futures as dbf
    return dbf.client()
