"""Circuit breakers do not leak from one test into the next.

`circuit._breakers` is process-global, like the cache that conftest's autouse
`isolated_process_state` clears around every test. It was not reset there, so a test that drove a
guarded read into the OPEN state left it open for whatever ran next on the same xdist worker:
`tests/test_substituted_symbol.py` then failed with `CircuitOpen: proxy_history:('^NDX',)…` in a
local full run on 2026-10-27 (passing alone, 7/7). Which test ran next depended on worker
scheduling, so the failure came and went.

A module-scoped fixture is set up BEFORE any function-scoped fixture, so it stands in for "an
earlier test on this worker" deterministically — no ordering or worker assumption.
"""
from __future__ import annotations

import pytest

import circuit


@circuit.guarded(fail_threshold=1, cooldown_s=3600)
def _always_fails() -> None:
    raise RuntimeError("provider down")


@pytest.fixture(scope="module")
def breaker_left_open_by_an_earlier_test():
    with pytest.raises(RuntimeError):
        _always_fails()
    assert circuit.snapshot()["open"] >= 1           # the leak this test is about, really created
    yield
    circuit.reset()


def test_a_test_starts_with_no_breaker_left_by_an_earlier_one(breaker_left_open_by_an_earlier_test):
    assert circuit.snapshot()["total"] == 0, circuit.snapshot()["breakers"]
