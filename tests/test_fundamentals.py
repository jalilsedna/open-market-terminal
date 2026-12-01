"""Fundamentals read: pure helpers (no network)."""

from __future__ import annotations


def test_pick_first_present():
    from services.fundamentals import _pick

    assert _pick({"a": 1, "b": 2}, "x", "a") == 1
    assert _pick({"a": None, "b": 2}, "a", "b") == 2
    assert _pick({}, "a") is None


def test_next_earnings_picks_future_and_last():
    from datetime import UTC, datetime, timedelta

    from services.fundamentals import _next_earnings

    today = datetime.now(UTC).date()
    rows = [
        {"date": (today - timedelta(days=80)).isoformat(), "epsActual": 1.2, "epsEstimated": 1.1},
        {"date": (today + timedelta(days=9)).isoformat()},
        {"date": (today + timedelta(days=100)).isoformat()},
    ]
    out = _next_earnings(rows)
    assert out["days_away"] == 9
    assert out["last_eps_actual"] == 1.2


def test_read_valuation_relative_primary():
    """Premium compounder near its own 5y P/E median reads 'fair', not 'expensive',
    even when a naive DCF is deeply negative (B fix)."""
    from services.fundamentals import _read

    out = _read(
        valuation={"pe": 33.0, "pe_median": 30.0}, quality={"piotroski": 9},
        growth={"revenue": 0.06}, dcf={"gap": -0.47},  # DCF says very expensive
        analyst={"upside": 0.13}, earnings={"days_away": 50},
    )
    assert out["labels"]["valuation"] == "fair"  # P/E 33 vs med 30 → rel 1.1 → fair
    assert "DCF -47%" in out["verdict"]  # DCF still shown as context


def test_read_valuation_relative_cheap_and_expensive():
    from services.fundamentals import _read

    cheap = _read({"pe": 12.0, "pe_median": 20.0}, {}, {}, {}, {}, {})
    assert cheap["labels"]["valuation"] == "cheap"
    rich = _read({"pe": 40.0, "pe_median": 20.0}, {}, {}, {}, {}, {})
    assert rich["labels"]["valuation"] == "expensive"


def test_read_falls_back_to_dcf_without_pe_history():
    from services.fundamentals import _read

    out = _read({"pe": None, "pe_median": None}, {}, {}, {"gap": 0.22}, {}, {})
    assert out["labels"]["valuation"] == "cheap"  # DCF fallback when no P/E history


def test_read_verdict_and_flags():
    from services.fundamentals import _read

    out = _read(
        valuation={}, quality={"piotroski": 8, "altman_z": 6.0},
        growth={"revenue": 0.08}, dcf={"gap": 0.22},
        analyst={"upside": 0.12}, earnings={"days_away": 9},
    )
    assert "cheap" in out["verdict"] and "strong quality" in out["verdict"]
    assert "growing" in out["verdict"] and "analysts +12%" in out["verdict"]
    assert any("event risk" in f for f in out["flags"])  # earnings in 9d
    assert out["labels"]["valuation"] == "cheap"


def test_read_distress_flag_and_insufficient():
    from services.fundamentals import _read

    distress = _read({}, {"piotroski": 2, "altman_z": 1.2}, {}, {}, {}, {})
    assert any("distress" in f for f in distress["flags"])
    assert "weak quality" in distress["verdict"]

    empty = _read({}, {}, {}, {}, {}, {})
    assert empty["verdict"] == "insufficient fundamental data"
