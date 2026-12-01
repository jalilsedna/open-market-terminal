"""Databento client — symbol/dataset resolution + trade normalization.

Verifies the **equity path** (DBEQ.BASIC / raw_symbol) that was never positively
confirmed live (the only live test hit a holiday and correctly degraded), alongside
the futures path. The resolution tests are dependency-free; the normalization test
mocks the `databento` package so no key/network is needed (and `importorskip`s pandas,
which the client uses to shape the response — present in CI)."""
from __future__ import annotations

import sys
import types

from providers.databento import client as databento


def test_resolve_equity_uses_dbeq_basic_raw_symbol():
    # The equity path: raw ticker on the consolidated US-equities dataset.
    assert databento._resolve("AAPL", "equity") == ("AAPL", "DBEQ.BASIC", "raw_symbol")
    assert databento._resolve("aapl", None) == ("AAPL", "DBEQ.BASIC", "raw_symbol")


def test_resolve_futures_uses_continuous_front_month():
    assert databento._resolve("6E", "futures") == ("6E.c.0", "GLBX.MDP3", "continuous")
    assert databento._resolve("NQ=F", "futures") == ("NQ.c.0", "GLBX.MDP3", "continuous")


def test_equity_trades_resolve_and_normalize(monkeypatch):
    """End-to-end equity fetch with a mocked Databento client: confirms the request
    targets DBEQ.BASIC / raw_symbol / trades and the df is normalized to our
    {ts, price, size, side} shape."""
    import pytest

    pd = pytest.importorskip("pandas")  # client shapes the response via pandas (CI has it)

    captured: dict = {}

    class _Store:
        def to_df(self):
            idx = pd.to_datetime([0, 60], unit="s", utc=True)  # epoch s → ns index
            return pd.DataFrame(
                {"price": [150.0, 150.1], "size": [10, 5], "side": ["A", "B"]}, index=idx
            )

    class _TS:
        def get_range(self, **kw):
            captured.update(kw)
            return _Store()

    class _Hist:
        def __init__(self, key):
            captured["key"] = key

        timeseries = _TS()

    fake = types.ModuleType("databento")
    fake.Historical = _Hist
    monkeypatch.setitem(sys.modules, "databento", fake)
    monkeypatch.setattr(databento, "enabled", lambda: True)
    monkeypatch.setattr(databento, "get_settings",
                        lambda: types.SimpleNamespace(databento_api_key="db-test"))

    out = databento.trades("AAPL", "equity", day="2026-06-18")

    assert captured["dataset"] == "DBEQ.BASIC"
    assert captured["stype_in"] == "raw_symbol"
    assert captured["symbols"] == ["AAPL"]
    assert captured["schema"] == "trades"
    assert captured["start"] == "2026-06-18T00:00:00"
    assert out == [
        {"ts": 0, "price": 150.0, "size": 10.0, "side": "A"},
        {"ts": 60, "price": 150.1, "size": 5.0, "side": "B"},
    ]


def test_trades_raises_without_key(monkeypatch):
    monkeypatch.setattr(databento, "enabled", lambda: False)
    try:
        databento.trades("AAPL", "equity", day="2026-06-18")
    except RuntimeError as exc:
        assert "DATABENTO_API_KEY" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected RuntimeError when no key is configured")


def test_credit_guard_allowlist_blocks_unlisted(monkeypatch):
    import types as _t
    monkeypatch.setattr(databento, "get_settings", lambda: _t.SimpleNamespace(
        databento_symbol_allowlist="ES, NQ", databento_max_pulls_per_day=0))
    # listed root passes (no raise); unlisted raises
    databento._guard("ES.c.0")
    try:
        databento._guard("6E.c.0")
    except databento.CreditGuardError as exc:
        assert "not in the Databento symbol allowlist" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected CreditGuardError for an unlisted root")


def test_credit_guard_daily_cap(monkeypatch):
    import types as _t
    monkeypatch.setattr(databento, "get_settings", lambda: _t.SimpleNamespace(
        databento_symbol_allowlist=None, databento_max_pulls_per_day=2))
    databento._pull_counts.clear()
    databento._guard("ES.c.0")   # 1
    databento._guard("ES.c.0")   # 2
    try:
        databento._guard("ES.c.0")  # 3 → over cap
    except databento.CreditGuardError as exc:
        assert "daily Databento pull limit reached" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected CreditGuardError once the cap is hit")
    databento._pull_counts.clear()


def test_credit_guard_noop_when_unset(monkeypatch):
    import types as _t
    monkeypatch.setattr(databento, "get_settings", lambda: _t.SimpleNamespace(
        databento_symbol_allowlist="", databento_max_pulls_per_day=0))
    for _ in range(5):
        databento._guard("ANYTHING")  # no raise


def test_public_credit_guard_runs_the_patched_guard_once_and_reraises(monkeypatch):
    """`credit_guard` (the operator preflight's public name) calls `_guard` at call time, once, with the
    symbol, and lets `CreditGuardError` through unchanged."""
    calls = []
    monkeypatch.setattr(databento, "_guard", lambda dbsym: calls.append(dbsym))
    databento.credit_guard("VX.c.0")
    assert calls == ["VX.c.0"]

    refusal = databento.CreditGuardError("credit guard: test")

    def _refuse(dbsym):
        raise refusal

    monkeypatch.setattr(databento, "_guard", _refuse)
    try:
        databento.credit_guard("VX.c.0")
    except databento.CreditGuardError as exc:
        assert exc is refusal
    else:  # pragma: no cover
        raise AssertionError("expected the CreditGuardError from _guard")


def test_get_range_retries_with_capped_end_on_unavailable_range():
    """A `dataset_unavailable_range` 422 (license embargo on the recent window) → retry
    once with `end` capped to the latest time the error reports."""
    calls = []

    class _Client:
        class timeseries:
            @staticmethod
            def get_range(**kw):
                calls.append(kw)
                if len(calls) == 1:
                    raise RuntimeError(
                        "422 dataset_unavailable_range — Part or all of your request for "
                        "dataset 'GLBX.MDP3' requires a subscription. Try again with an end "
                        "time before 2026-06-22T21:20")
                return "STORE"

    out = databento._get_range(_Client(), dataset="GLBX.MDP3", start="2026-06-22T00:00:00",
                               end="2026-06-22T23:59:59")
    assert out == "STORE"
    assert len(calls) == 2 and calls[1]["end"] == "2026-06-22T21:20"


def test_get_range_retries_on_data_end_after_available_end():
    """The other availability 422 (asking past the latest data, e.g. intraday today) →
    retry with `end` capped to the 'available up to' timestamp it reports."""
    calls = []

    class _Client:
        class timeseries:
            @staticmethod
            def get_range(**kw):
                calls.append(kw)
                if len(calls) == 1:
                    raise RuntimeError(
                        "422 data_end_after_available_end — The dataset GLBX.MDP3 has data "
                        "available up to '2026-06-23 05:30:00+00:00'. The `end` in the query "
                        "('2026-06-23 23:59:59+00:00') is after the available end.")
                return "STORE"

    out = databento._get_range(_Client(), dataset="GLBX.MDP3", start="2026-06-23T00:00:00",
                               end="2026-06-23T23:59:59")
    assert out == "STORE"
    # The cap is reported space-separated; the retry must normalize it to ISO8601 (`T`),
    # else get_range 422s `data_invalid_datetime_string` on the space.
    assert len(calls) == 2 and calls[1]["end"] == "2026-06-23T05:30:00+00:00"


def test_get_range_reraises_unrelated_errors():
    class _Client:
        class timeseries:
            @staticmethod
            def get_range(**kw):
                raise RuntimeError("rate limited")

    try:
        databento._get_range(_Client(), dataset="X", end="2026-06-22T23:59:59")
    except RuntimeError as exc:
        assert "rate limited" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected the unrelated error to propagate")


def test_depth_parses_mbp10_levels_and_downsamples(monkeypatch):
    """MBP-10 fetch: bid_px/ask_px/bid_sz/ask_sz_NN columns → {ts, bids, asks}, with
    last-per-bucket downsampling before parsing."""
    import pytest

    pd = pytest.importorskip("pandas")

    captured: dict = {}

    class _Store:
        def to_df(self):
            # two rows in the same 30s bucket (ts 0 and 5) + one in the next (ts 40);
            # downsampling keeps the LAST of each bucket (ts 5 and 40).
            idx = pd.to_datetime([0, 5, 40], unit="s", utc=True)
            return pd.DataFrame({
                "bid_px_00": [99.0, 98.5, 100.0], "bid_sz_00": [10, 7, 4],
                "ask_px_00": [101.0, 101.5, 101.0], "ask_sz_00": [12, 9, 3],
                "bid_px_01": [98.0, 97.5, 99.0], "bid_sz_01": [20, 5, 2],
            }, index=idx)

    class _TS:
        def get_range(self, **kw):
            captured.update(kw)
            return _Store()

    class _Hist:
        def __init__(self, key):
            pass

        timeseries = _TS()

    fake = types.ModuleType("databento")
    fake.Historical = _Hist
    monkeypatch.setitem(sys.modules, "databento", fake)
    monkeypatch.setattr(databento, "enabled", lambda: True)
    monkeypatch.setattr(databento, "get_settings",
                        lambda: types.SimpleNamespace(databento_api_key="db-test"))

    out = databento.depth("ES", "futures", start="2026-06-19T13:30:00",
                          end="2026-06-19T14:30:00", levels=2, sample_seconds=30)

    assert captured["schema"] == "mbp-10" and captured["symbols"] == ["ES.c.0"]
    assert len(out) == 2                                   # downsampled to 2 buckets
    assert out[0]["ts"] == 5                               # last row of bucket 0
    assert out[0]["bids"] == [{"price": 98.5, "size": 7.0}, {"price": 97.5, "size": 5.0}]
    assert out[0]["asks"] == [{"price": 101.5, "size": 9.0}]
    assert out[1]["ts"] == 40
