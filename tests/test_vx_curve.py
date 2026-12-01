"""VX curve from CFE settlements via Databento XCBF.PITCH (`providers/databento/vx_curve.py`). Network-free.

No Databento request has been made to establish entitlement, cost, or how CFE's settlement `Issue` is
encoded — these tests pin the DOCUMENTED contract (the pinned `databento-dbn` enums and field docs, the CFE
PITCH settlement message) and every negative. The default VIX source is unchanged (`cboe`) and a test says so.
"""
from __future__ import annotations

import sys
import types
from datetime import date

import pytest

from providers.databento import vx_curve

pd = pytest.importorskip("pandas")

D = date(2026, 9, 16)          # a Wednesday


def _defn(iid, symbol, expiration, klass="F"):
    return {"instrument_id": iid, "raw_symbol": symbol, "instrument_class": klass,
            "expiration": pd.Timestamp(expiration, tz="UTC")}


def _stat(iid, price, ts_ref, *, stat_type=3, action=1, flags=0, ts_recv="2026-09-16T21:00:00Z"):
    return {"instrument_id": iid, "stat_type": stat_type, "price": price, "update_action": action,
            "stat_flags": flags, "ts_ref": pd.Timestamp(ts_ref, tz="UTC"), "ts_recv": pd.Timestamp(ts_recv)}


DEFS = [_defn(1, "VX/V6", "2026-10-21"), _defn(2, "VX/X6", "2026-11-18"), _defn(3, "VX/U6", "2026-09-16"),
        _defn(4, "VX/Z6", "2026-12-16"), _defn(9, "VX38/V6", "2026-09-23"), _defn(10, "VX/V6-VX/X6", "2026-10-21", "S"),
        _defn(11, "VXM/V6", "2026-10-21")]


def test_the_curve_is_monthly_settlements_for_one_trading_date_in_expiry_order():
    stats = [_stat(4, 22.1, "2026-09-16"), _stat(1, 19.5, "2026-09-16"), _stat(2, 20.8, "2026-09-16"),
             _stat(9, 18.0, "2026-09-16"), _stat(10, -1.3, "2026-09-16"), _stat(11, 19.5, "2026-09-16")]
    curve = vx_curve.build_curve(DEFS, stats, D)
    assert curve["trading_date"] == "2026-09-16" and curve["price_basis"] == "CFE daily settlement price"
    assert [(p["symbol"], p["expiration"], p["price"]) for p in curve["points"]] == [
        ("VX/V6", "2026-10-21", 19.5), ("VX/X6", "2026-11-18", 20.8), ("VX/Z6", "2026-12-16", 22.1)]


def test_a_contract_expiring_on_the_trading_date_counts_but_an_expired_one_does_not():
    stats = [_stat(3, 17.0, "2026-09-16"), _stat(1, 19.5, "2026-09-16")]
    assert [p["symbol"] for p in vx_curve.build_curve(DEFS, stats, D)["points"]] == ["VX/U6", "VX/V6"]
    later = [_stat(3, 17.0, "2026-09-17"), _stat(1, 19.5, "2026-09-17"), _stat(2, 20.0, "2026-09-17")]
    assert [p["symbol"] for p in vx_curve.build_curve(DEFS, later, date(2026, 9, 17))["points"]] == ["VX/V6", "VX/X6"]


def test_missing_second_month_walks_back_to_the_last_complete_date():
    stats = [_stat(1, 19.5, "2026-09-16"),
             _stat(1, 19.0, "2026-09-15", ts_recv="2026-09-15T21:00:00Z"),
             _stat(2, 20.1, "2026-09-15", ts_recv="2026-09-15T21:00:00Z")]
    curve = vx_curve.build_curve(DEFS, stats, D)
    assert curve["trading_date"] == "2026-09-15" and len(curve["points"]) == 2
    assert any("2026-09-16: 1 monthly settlement" in s for s in curve["skipped"])


def test_only_a_front_month_anywhere_is_incomplete_not_a_one_point_curve():
    with pytest.raises(vx_curve.VxCurveUnavailable) as err:
        vx_curve.build_curve(DEFS, [_stat(1, 19.5, "2026-09-16")], D)
    assert err.value.kind == "incomplete"


def test_no_settlements_is_empty_and_non_settlement_stats_are_ignored():
    stats = [_stat(1, 19.5, "2026-09-16", stat_type=11), _stat(2, 20.0, "2026-09-16", stat_type=9)]
    with pytest.raises(vx_curve.VxCurveUnavailable, match="empty"):
        vx_curve.build_curve(DEFS, stats, D)


def test_an_old_complete_curve_is_stale_not_served():
    stats = [_stat(1, 19.5, "2026-09-09"), _stat(2, 20.0, "2026-09-09")]
    with pytest.raises(vx_curve.VxCurveUnavailable) as err:
        vx_curve.build_curve(DEFS, stats, D)
    assert err.value.kind == "stale" and "7 days" in err.value.detail


def test_settlements_after_the_requested_date_are_never_used():
    stats = [_stat(1, 19.5, "2026-09-17"), _stat(2, 20.0, "2026-09-17"),
             _stat(1, 18.0, "2026-09-16"), _stat(2, 18.5, "2026-09-16")]
    curve = vx_curve.build_curve(DEFS, stats, D)
    assert curve["trading_date"] == "2026-09-16" and curve["points"][0]["price"] == 18.0


@pytest.mark.parametrize("bad", [0.0, -2.0, float("nan"), float("inf"), None, "19.5"])
def test_invalid_prices_are_skipped_and_recorded_never_served(bad):
    stats = [_stat(1, bad, "2026-09-16"), _stat(2, 20.0, "2026-09-16"), _stat(4, 21.0, "2026-09-16")]
    curve = vx_curve.build_curve(DEFS, stats, D)
    assert [p["symbol"] for p in curve["points"]] == ["VX/X6", "VX/Z6"]
    assert any("VX/V6" in s and "invalid" in s for s in curve["skipped"])


def test_the_last_settlement_record_wins_and_a_delete_removes_it():
    stats = [_stat(1, 19.0, "2026-09-16", flags=0, ts_recv="2026-09-16T20:00:00Z"),
             _stat(1, 19.4, "2026-09-16", flags=1, ts_recv="2026-09-16T21:30:00Z"),
             _stat(2, 20.0, "2026-09-16"), _stat(4, 21.0, "2026-09-16"),
             _stat(4, 21.0, "2026-09-16", action=2, ts_recv="2026-09-16T22:00:00Z")]
    points = vx_curve.build_curve(DEFS, stats, D)["points"]
    assert [(p["symbol"], p["price"], p["stat_flags"]) for p in points] == [("VX/V6", 19.4, 1), ("VX/X6", 20.0, 0)]


# --- fetch: the request, the guard, and the typed failures ------------------------------------------------

class _Store:
    def __init__(self, rows):
        self.rows = rows

    def to_df(self):
        return pd.DataFrame(self.rows)


@pytest.fixture
def client(monkeypatch):
    from providers.databento import client as databento

    calls = {"requests": [], "guards": []}
    responses = {"definition": DEFS, "statistics": [_stat(1, 19.5, "2026-09-16"), _stat(2, 20.8, "2026-09-16")]}

    class _TS:
        def get_range(self, **kw):
            calls["requests"].append(kw)
            behaviour = responses[kw["schema"]]
            if isinstance(behaviour, Exception):
                raise behaviour
            return _Store(behaviour)

    class _Hist:
        def __init__(self, key):
            calls["key"] = key
        timeseries = _TS()

    fake = types.ModuleType("databento")
    fake.Historical = _Hist
    monkeypatch.setitem(sys.modules, "databento", fake)
    monkeypatch.setattr(databento, "enabled", lambda: True)
    monkeypatch.setattr(databento, "_guard", lambda sym: calls["guards"].append(sym))
    from config import get_settings
    monkeypatch.setattr(get_settings(), "databento_api_key", "db-test", raising=False)
    return calls, responses


def test_fetch_requests_definitions_and_statistics_for_the_vx_parent_and_counts_two_pulls(client):
    calls, _ = client
    out = vx_curve.fetch(D)
    assert [r["schema"] for r in calls["requests"]] == ["definition", "statistics"]
    for req in calls["requests"]:
        assert req["dataset"] == "XCBF.PITCH" and req["symbols"] == ["VX.FUT"] and req["stype_in"] == "parent"
        assert req["start"] == "2026-09-06" and req["end"] == "2026-09-17"
    assert calls["guards"] == ["VX.FUT", "VX.FUT"]
    assert out["provider"] == "databento" and out["trading_date"] == "2026-09-16" and len(out["points"]) == 2


def test_no_key_is_not_configured_and_nothing_is_requested(client, monkeypatch):
    from providers.databento import client as databento
    calls, _ = client
    monkeypatch.setattr(databento, "enabled", lambda: False)
    with pytest.raises(vx_curve.VxCurveUnavailable, match="not_configured"):
        vx_curve.fetch(D)
    assert calls["requests"] == []


def test_a_credit_guard_refusal_is_budget_and_nothing_is_requested(client, monkeypatch):
    from providers.databento import client as databento
    calls, _ = client

    def refuse(sym):
        raise databento.CreditGuardError("credit guard: VX not in the Databento symbol allowlist")
    monkeypatch.setattr(databento, "_guard", refuse)
    with pytest.raises(vx_curve.VxCurveUnavailable, match="budget"):
        vx_curve.fetch(D)
    assert calls["requests"] == []


@pytest.mark.parametrize("message, kind", [
    ("403 Forbidden: not authorized for dataset XCBF.PITCH", "entitlement"),
    ("license_not_found for XCBF.PITCH", "entitlement"),
    ("429 Too Many Requests", "rate_limited"),
    ("Read timed out", "timeout"),
    ("500 Internal Server Error", "provider_error"),
])
def test_client_failures_are_typed(client, message, kind):
    _, responses = client
    responses["statistics"] = RuntimeError(message)
    with pytest.raises(vx_curve.VxCurveUnavailable) as err:
        vx_curve.fetch(D)
    assert err.value.kind == kind


def test_records_missing_documented_fields_are_malformed(client):
    _, responses = client
    responses["definition"] = [{"instrument_id": 1, "raw_symbol": "VX/V6"}]
    with pytest.raises(vx_curve.VxCurveUnavailable, match="malformed"):
        vx_curve.fetch(D)


# --- wiring: the default source is unchanged; the databento source is explicit ----------------------------

def test_the_default_vix_source_is_still_cboe():
    from config import Settings
    from services import term_structure

    assert Settings.model_fields["vx_curve_source"].default == "cboe"
    assert term_structure._spec("VIX") == ("VIX (fear gauge)", "VX_EOD", "cboe")


def test_selecting_databento_routes_vix_there_and_says_why_it_is_unavailable_without_a_key(monkeypatch):
    from config import get_settings
    from providers.databento import client as databento
    from services import term_structure

    monkeypatch.setattr(get_settings(), "vx_curve_source", "databento", raising=False)
    assert term_structure._spec("VIX")[2] == "databento"
    assert term_structure._spec("GC")[2] == "databento_stored"
    monkeypatch.setattr(databento, "enabled", lambda: False)
    with pytest.raises(term_structure.CurveUnavailable, match="DATABENTO_API_KEY"):
        term_structure.curve("VIX")


def test_a_databento_vix_card_states_its_price_basis_and_trading_date(monkeypatch):
    from config import get_settings
    from providers.databento import client as databento
    from services import term_structure

    monkeypatch.setattr(get_settings(), "vx_curve_source", "databento", raising=False)
    monkeypatch.setattr(databento, "enabled", lambda: True)
    monkeypatch.setattr(vx_curve, "fetch", lambda requested=None: {
        "trading_date": "2026-09-16", "price_basis": vx_curve.PRICE_BASIS, "route": vx_curve.ROUTE,
        "fetched_at": "2026-09-16T22:00:00+00:00", "skipped": [],
        "points": [{"expiration": "2026-10-21", "symbol": "VX/V6", "price": 21.0, "trading_date": "2026-09-16",
                    "stat_flags": 0},
                   {"expiration": "2026-11-18", "symbol": "VX/X6", "price": 19.0, "trading_date": "2026-09-16",
                    "stat_flags": 0}]})
    from cache import store
    store.clear()
    card = term_structure.curve("VIX")
    assert card["provider"] == "databento" and card["structure"] == "backwardation"
    assert card["price_basis"] == "CFE daily settlement price" and card["trading_date"] == "2026-09-16"
    assert card["fear_signal"] == "stress / risk-off"
