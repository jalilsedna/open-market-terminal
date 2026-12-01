"""The data services put between the services and the adapters change nothing they pass on.

Each forwarder calls the adapter's CURRENT attribute at call time (so a patch on the adapter still
applies), with the same arguments, and returns its result or raises its exception untouched; the
classes and constants it names are the adapter's own objects. The Alpaca catalog's cache moved with
its `reference` category; only its namespace (module path) changed. Network-free.
"""

from __future__ import annotations

import importlib

import pytest

FORWARDERS = {
    "dataservices.twelvedata_reads": ("providers.twelvedata.client",
                                      ["enabled", "check", "quote", "series", "identity_reasons",
                                       "venue_reason", "earliest_timestamp", "crypto_listing",
                                       "api_usage"]),
    "dataservices.quote_stream": ("providers.twelvedata.stream", ["connector"]),
    "dataservices.databento_reads": ("providers.databento.client", ["enabled", "daily_bars", "depth"]),
    "dataservices.fred_series": ("providers.fred.client", ["series_observations"]),
}
SAME_OBJECTS = {
    "dataservices.twelvedata_reads": ["TwelveDataDisabled", "TwelveDataError", "QUOTE_NAMES",
                                      "CRYPTO_USD_VENUE", "MAX_OUTPUT"],
    "dataservices.quote_stream": ["Session", "TwelveDataStreamUnavailable"],
    "dataservices.databento_reads": ["CreditGuardError"],
    "dataservices.fred_series": ["FredDisabled", "FredError"],
    "dataservices.symbol_catalog": ["AlpacaDisabled", "AlpacaError"],
}
_ADAPTER_OF = {**{k: v[0] for k, v in FORWARDERS.items()},
               "dataservices.symbol_catalog": "providers.alpaca.catalog"}


_CASES = [(ds, adapter, n) for ds, (adapter, names) in FORWARDERS.items() for n in names]


@pytest.mark.parametrize("ds,adapter_name,name", _CASES)
def test_a_forwarder_passes_arguments_result_and_errors_through(monkeypatch, ds, adapter_name, name):
    svc, adapter = importlib.import_module(ds), importlib.import_module(adapter_name)
    seen, result = [], object()

    def fake(*args, **kwargs):
        seen.append((args, kwargs))
        return result

    monkeypatch.setattr(adapter, name, fake)
    assert getattr(svc, name)("A", 2, key=None) is result
    assert seen == [(("A", 2), {"key": None})]

    class Boom(Exception):
        pass

    def boom(*_a, **_k):
        raise Boom("x")

    monkeypatch.setattr(adapter, name, boom)
    with pytest.raises(Boom):
        getattr(svc, name)()


@pytest.mark.parametrize("ds,name", [(ds, n) for ds, names in SAME_OBJECTS.items() for n in names])
def test_classes_and_constants_are_the_adapters_own(ds, name):
    svc, adapter = importlib.import_module(ds), importlib.import_module(_ADAPTER_OF[ds])
    assert getattr(svc, name) is getattr(adapter, name)


def test_the_trade_tape_returns_the_adapter_modules_themselves():
    from dataservices import trade_tape
    from providers.coinbase import client as coinbase
    from providers.databento import client as databento

    assert trade_tape.adapter_for("crypto") is coinbase
    for asset in ("futures", "equity", "etf"):
        assert trade_tape.adapter_for(asset) is databento
    assert trade_tape.adapters() == (("databento", databento), ("coinbase", coinbase))


def test_the_catalog_cache_kept_its_category_and_the_adapter_lost_it(monkeypatch):
    from cache import store
    from dataservices import symbol_catalog
    from providers.alpaca import catalog

    assert symbol_catalog._us_equity_catalog._cache_category == "reference"
    assert symbol_catalog._us_equity_catalog._cache_namespace == (
        "dataservices.symbol_catalog._us_equity_catalog")
    assert not hasattr(catalog.fetch_us_equity_catalog, "_cache_namespace")
    calls = []
    monkeypatch.setattr(catalog, "fetch_us_equity_catalog",
                        lambda *, status: calls.append(status) or [{"symbol": "X"}])
    store.clear()
    assert symbol_catalog._us_equity_catalog(status="active") == [{"symbol": "X"}]
    assert symbol_catalog._us_equity_catalog(status="active") == [{"symbol": "X"}]
    assert calls == ["active"]


def test_the_key_presence_read_moved_into_the_adapter_unchanged():
    from types import SimpleNamespace

    from dataservices import price_history

    assert price_history.key_present(SimpleNamespace(twelvedata_api_key="k")) is True
    assert price_history.key_present(SimpleNamespace(twelvedata_api_key="")) is False
    assert price_history.key_present(SimpleNamespace()) is False
