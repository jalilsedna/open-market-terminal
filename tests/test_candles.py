"""Candlestick pattern detection — pure OHLC read (no I/O, no removed data library)."""

from __future__ import annotations

from candles import PATTERNS, detect


def _bar(o, h, lo, c):
    return {"open": o, "high": h, "low": lo, "close": c, "date": "2026-01-01"}


def _down(n=10):
    return [_bar(100 - i, 100 - i + 0.3, 100 - i - 1.2, 100 - i - 1.0) for i in range(n)]


def _up(n=10):
    return [_bar(100 + i, 100 + i + 1.2, 100 + i - 0.3, 100 + i + 1.0) for i in range(n)]


def _keys(bars):
    return [h["key"] for h in detect(bars)]


def test_registry_is_consistent():
    for meta in PATTERNS.values():
        assert meta["bias"] in ("bullish", "bearish", "neutral")
        assert meta["kind"] in ("reversal", "continuation", "indecision")
        assert meta["n"] in (1, 2, 3)


def test_too_short_history_is_empty():
    assert detect([_bar(1, 2, 0.5, 1.5)]) == []


def test_hammer_in_downtrend():
    bars = _down() + [_bar(89.0, 89.3, 86.5, 88.7)]   # small body top, long lower shadow
    assert "hammer" in _keys(bars)


def test_bullish_engulfing():
    bars = _down() + [_bar(89.5, 89.6, 88.9, 89.0), _bar(88.8, 90.5, 88.7, 90.4)]
    assert "bullish_engulfing" in _keys(bars)
    # the strong engulfing candle's marubozu shape must be filtered out as noise
    assert "marubozu_bull" not in _keys(bars)


def test_bearish_engulfing_in_uptrend():
    bars = _up() + [_bar(109.5, 110.1, 109.4, 110.0), _bar(110.2, 110.3, 108.9, 109.0)]
    assert "bearish_engulfing" in _keys(bars)


def test_shooting_star_in_uptrend():
    bars = _up() + [_bar(110.0, 113.0, 109.8, 110.7)]   # long upper shadow, top of uptrend
    assert "shooting_star" in _keys(bars)


def test_morning_star_leads_by_prior():
    bars = _down() + [_bar(92, 92.1, 88, 88.2), _bar(87.85, 88.0, 87.7, 87.82),
                      _bar(87.8, 91.5, 87.7, 91.3)]
    hits = detect(bars)
    assert hits and hits[0]["key"] == "morning_star"      # highest prior, in context
    assert hits[0]["bias"] == "bullish" and hits[0]["trend_ok"] is True


def test_three_white_soldiers():
    bars = _down() + [_bar(88, 89.2, 87.9, 89.0), _bar(88.8, 90.3, 88.7, 90.1),
                      _bar(89.9, 91.4, 89.8, 91.2)]
    assert "three_white_soldiers" in _keys(bars)


def test_payload_shape_and_prior_labelled():
    bars = _down() + [_bar(89.5, 89.6, 88.9, 89.0), _bar(88.8, 90.5, 88.7, 90.4)]
    top = detect(bars)[0]
    assert set(top) >= {"key", "label", "bias", "kind", "candles", "prior", "trend_ok"}
    assert isinstance(top["prior"], (int, type(None)))
