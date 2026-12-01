"""Term structure helpers — no network in unit tests.

The GC/SI/CL/NG commodity curves read the stored Databento daily curve. The classification, snapshot and trend machinery is
exercised here on the VIX curve, which has its Cboe source.
"""

from __future__ import annotations

from services import term_structure as svc


def _vix_curve(points):
    return lambda symbol, provider="cboe", date=None: points


def test_curve_classify_contango(monkeypatch):
    monkeypatch.setattr("dataservices.term_structure.futures_curve", _vix_curve([
        {"expiration": "2026-06", "price": 19.0},
        {"expiration": "2026-12", "price": 22.0},
    ]))
    result = svc.curve("VIX")
    assert result["structure"] == "contango"
    assert result["front_price"] == 19.0
    assert result["back_price"] == 22.0
    assert result["code"] == "VIX"
    assert result["provider"] == "cboe"


def test_curve_classify_backwardation(monkeypatch):
    monkeypatch.setattr("dataservices.term_structure.futures_curve", _vix_curve([
        {"expiration": "2026-06", "price": 30.0},
        {"expiration": "2026-12", "price": 24.0},
    ]))
    assert svc.curve("VIX")["structure"] == "backwardation"


def test_dashboard_degrades_commodities_without_a_store_keeps_vix(monkeypatch):
    # No real DB writes/reads from the snapshot accrual in this unit test.
    monkeypatch.setattr(svc.db, "record_snapshot_daily", lambda *a, **k: True)
    monkeypatch.setattr(svc.db, "history", lambda *a, **k: [])
    monkeypatch.setattr(svc.ts, "vx_curve_route", lambda: ("VX_EOD", "cboe"))
    vix, real = _vix_curve([
        {"expiration": "2026-06", "price": 19.0},
        {"expiration": "2026-12", "price": 22.0},
    ]), svc.ts.futures_curve
    monkeypatch.setattr("dataservices.term_structure.futures_curve",
                        lambda symbol, provider="cboe", date=None: vix(symbol) if provider == "cboe"
                        else real(symbol, provider=provider, date=date))
    d = svc.dashboard()
    for code in ("GC", "SI", "CL", "NG"):
        assert d[code]["ok"] is False
        assert d[code]["error"] == f"no curve stored for {code}"
    assert d["VIX"]["ok"] is True
    assert d["VIX"].get("unavailable") is None
    assert d["VIX"]["structure"] == "contango"


def test_snapshot_and_history_seed(monkeypatch):
    """A classified curve is recorded once/day and read back as an ascending trajectory."""
    monkeypatch.setattr("dataservices.term_structure.futures_curve", _vix_curve([
        {"expiration": "2026-06", "price": 20.0},
        {"expiration": "2026-12", "price": 21.2},
    ]))
    store: dict = {}
    monkeypatch.setattr(svc.db, "record_snapshot_daily",
                        lambda series, value, **k: (store.__setitem__(series, [{"ts": "2026-07-16T00:00:00+00:00", "value": value}]), True)[1])
    monkeypatch.setattr(svc.db, "history",
                        lambda series, limit=365: list(store.get(series, [])))

    res = svc.snapshot("VIX")
    assert res["recorded"] is True
    assert res["point"]["structure"] == "contango"
    assert res["point"]["spread_pct"] == 6.0

    hist = svc.history("VIX")
    assert hist["ok"] is True and hist["n"] == 1
    assert hist["series"][0]["structure"] == "contango"


def test_dashboard_attaches_trend(monkeypatch):
    monkeypatch.setattr(svc.db, "record_snapshot_daily", lambda *a, **k: True)
    # db.history returns most-recent-first (ORDER BY ts DESC); _trend reverses → ascending.
    monkeypatch.setattr(svc.db, "history", lambda series, limit=365: [
        {"ts": "2026-07-16T00:00:00+00:00", "value": {"spread_pct": 6.0, "structure": "contango"}},
        {"ts": "2026-07-15T00:00:00+00:00", "value": {"spread_pct": 5.0, "structure": "contango"}},
    ])
    monkeypatch.setattr("dataservices.term_structure.futures_curve", _vix_curve([
        {"expiration": "2026-06", "price": 20.0},
        {"expiration": "2026-12", "price": 21.2},
    ]))
    d = svc.dashboard()
    assert d["VIX"]["ok"] is True and d["VIX"]["structure"] == "contango"
    assert len(d["VIX"]["trend"]) == 2
    assert d["VIX"]["trend"][0]["date"] == "2026-07-15"  # ascending
