"""Candlestick pattern detection — pure OHLC read (no I/O), mirrors `marketprofile/`,
`structure/`, `vol/`.

Detects the classic reversal/continuation candlestick patterns on the *most recent*
completed bar(s) of an OHLC series, with the trend context each pattern requires (a
hammer is only a hammer at the bottom of a downtrend; the same shape at the top of an
uptrend is a hanging man). Every pattern carries a `prior` — a third-party published
"success rate" (from the operator's pattern booklet). **The prior is a weak seed for
display only, NOT a measured edge**; the real hit-rate is meant to be calibrated on our
own bars later (Phase 3). Signal context — confirmation for a setup, never an order.

Design: thresholds are ATR-relative so detection is scale-free across FX / indices /
metals / stocks. A "small body" is small vs the recent average range, a "long shadow"
is long vs the body, etc. Pure and unit-testable; the service layer feeds the bars.
"""
from __future__ import annotations

# Pattern metadata: bias (bullish/bearish/neutral), kind (reversal/continuation/
# indecision), n candles, and `prior` = the booklet's published success-rate % (a weak
# display seed only — see module docstring). `trend` = the preceding context the pattern
# needs ("down" before a bullish reversal, "up" before a bearish one; None = any).
PATTERNS: dict[str, dict] = {
    "hammer":            {"bias": "bullish", "kind": "reversal",     "n": 1, "prior": 60, "trend": "down"},
    "inverted_hammer":   {"bias": "bullish", "kind": "reversal",     "n": 1, "prior": 67, "trend": "down"},
    "hanging_man":       {"bias": "bearish", "kind": "reversal",     "n": 1, "prior": 59, "trend": "up"},
    "shooting_star":     {"bias": "bearish", "kind": "reversal",     "n": 1, "prior": 61, "trend": "up"},
    "doji":              {"bias": "neutral", "kind": "indecision",   "n": 1, "prior": None, "trend": None},
    "dragonfly_doji":    {"bias": "bullish", "kind": "reversal",     "n": 1, "prior": 61, "trend": "down"},
    "gravestone_doji":   {"bias": "bearish", "kind": "reversal",     "n": 1, "prior": 61, "trend": "up"},
    "marubozu_bull":     {"bias": "bullish", "kind": "continuation", "n": 1, "prior": 55, "trend": None},
    "marubozu_bear":     {"bias": "bearish", "kind": "continuation", "n": 1, "prior": 55, "trend": None},
    "bullish_engulfing": {"bias": "bullish", "kind": "reversal",     "n": 2, "prior": 63, "trend": "down"},
    "bearish_engulfing": {"bias": "bearish", "kind": "reversal",     "n": 2, "prior": 63, "trend": "up"},
    "piercing_line":     {"bias": "bullish", "kind": "reversal",     "n": 2, "prior": 64, "trend": "down"},
    "dark_cloud_cover":  {"bias": "bearish", "kind": "reversal",     "n": 2, "prior": 60, "trend": "up"},
    "bullish_harami":    {"bias": "bullish", "kind": "reversal",     "n": 2, "prior": 53, "trend": "down"},
    "bearish_harami":    {"bias": "bearish", "kind": "reversal",     "n": 2, "prior": 53, "trend": "up"},
    "tweezer_bottom":    {"bias": "bullish", "kind": "reversal",     "n": 2, "prior": 56, "trend": "down"},
    "tweezer_top":       {"bias": "bearish", "kind": "reversal",     "n": 2, "prior": 56, "trend": "up"},
    "morning_star":      {"bias": "bullish", "kind": "reversal",     "n": 3, "prior": 78, "trend": "down"},
    "evening_star":      {"bias": "bearish", "kind": "reversal",     "n": 3, "prior": 72, "trend": "up"},
    "three_white_soldiers": {"bias": "bullish", "kind": "reversal",  "n": 3, "prior": 84, "trend": "down"},
    "three_black_crows": {"bias": "bearish", "kind": "reversal",     "n": 3, "prior": 78, "trend": "up"},
}

_LABELS = {
    "hammer": "Hammer", "inverted_hammer": "Inverted hammer", "hanging_man": "Hanging man",
    "shooting_star": "Shooting star", "doji": "Doji", "dragonfly_doji": "Dragonfly doji",
    "gravestone_doji": "Gravestone doji", "marubozu_bull": "Bullish marubozu",
    "marubozu_bear": "Bearish marubozu", "bullish_engulfing": "Bullish engulfing",
    "bearish_engulfing": "Bearish engulfing", "piercing_line": "Piercing line",
    "dark_cloud_cover": "Dark cloud cover", "bullish_harami": "Bullish harami",
    "bearish_harami": "Bearish harami", "tweezer_bottom": "Tweezer bottom",
    "tweezer_top": "Tweezer top", "morning_star": "Morning star", "evening_star": "Evening star",
    "three_white_soldiers": "Three white soldiers", "three_black_crows": "Three black crows",
}

_TREND_LOOKBACK = 10   # bars of context used to classify the preceding trend
_DOJI_BODY = 0.10      # body ≤ 10% of the candle's range → doji
_SMALL_BODY = 0.35     # body ≤ 35% of range → "small body" (hammer family)
_LONG_SHADOW = 2.0     # a shadow ≥ 2× the body → "long" shadow
_MARUBOZU_SHADOW = 0.08  # each shadow ≤ 8% of range → marubozu (near-shaven)


class _C:
    """One candle's derived measures (all floats, division-safe)."""
    __slots__ = ("o", "h", "l", "c", "rng", "body", "up", "lo", "bull", "bear", "mid")

    def __init__(self, bar: dict):
        self.o = float(bar.get("open"))
        self.h = float(bar.get("high"))
        self.l = float(bar.get("low"))
        self.c = float(bar.get("close"))
        self.rng = max(self.h - self.l, 1e-12)
        self.body = abs(self.c - self.o)
        self.up = self.h - max(self.o, self.c)     # upper shadow
        self.lo = min(self.o, self.c) - self.l     # lower shadow
        self.bull = self.c > self.o
        self.bear = self.c < self.o
        self.mid = (self.o + self.c) / 2

    @property
    def body_frac(self) -> float:
        return self.body / self.rng


def _trend(closes: list[float]) -> str:
    """Preceding-trend label from a close series (last vs its mean, small deadband)."""
    if len(closes) < 3:
        return "flat"
    mean = sum(closes) / len(closes)
    last = closes[-1]
    if last > mean * 1.001:
        return "up"
    if last < mean * 0.999:
        return "down"
    return "flat"


def _trend_ok(want: str | None, trend: str) -> bool:
    """A reversal pattern needs its priming trend; continuation/indecision need none.
    'flat' is treated as permissive (context is weak, not contradictory)."""
    if want is None:
        return True
    return trend in (want, "flat")


# --- single-candle shapes --------------------------------------------------- #
def _is_marubozu(c: _C) -> bool:
    return c.up <= _MARUBOZU_SHADOW * c.rng and c.lo <= _MARUBOZU_SHADOW * c.rng and c.body_frac >= 0.8


# --- detection over the most recent bar(s) ---------------------------------- #
def _detect_at(cs: list[_C], trend: str) -> list[str]:
    """Return the pattern keys firing on the LAST candle of `cs` (context = `trend`)."""
    out: list[str] = []
    a = cs[-1]                                   # the signal candle
    b = cs[-2] if len(cs) >= 2 else None         # prior
    c3 = cs[-3] if len(cs) >= 3 else None         # two-prior (three-candle patterns)

    # single-candle body-shape families are mutually exclusive by body size: a near-zero
    # body is a doji; a small body with one long shadow is the hammer family; a shaven
    # full body is a marubozu.
    bf = a.body_frac
    if bf <= _DOJI_BODY:
        if a.up <= a.rng * 0.1 and a.lo >= a.rng * 0.6:
            out.append("dragonfly_doji")
        elif a.lo <= a.rng * 0.1 and a.up >= a.rng * 0.6:
            out.append("gravestone_doji")
        else:
            out.append("doji")
    elif bf <= _SMALL_BODY:
        long_lo = a.lo >= _LONG_SHADOW * a.body and a.lo >= 0.5 * a.rng and a.up <= 0.15 * a.rng
        long_up = a.up >= _LONG_SHADOW * a.body and a.up >= 0.5 * a.rng and a.lo <= 0.15 * a.rng
        if long_lo:                              # long lower shadow → hammer / hanging man
            out.append("hanging_man" if trend == "up" else "hammer")
        elif long_up:                            # long upper shadow → shooting star / inv. hammer
            out.append("shooting_star" if trend == "up" else "inverted_hammer")
    elif _is_marubozu(a):
        out.append("marubozu_bull" if a.bull else "marubozu_bear")

    # two-candle
    if b is not None:
        # engulfing: current real body fully engulfs the prior real body, opposite colour
        if (a.bull and b.bear and a.c >= b.o and a.o <= b.c and a.body > b.body):
            out.append("bullish_engulfing")
        if (a.bear and b.bull and a.o >= b.c and a.c <= b.o and a.body > b.body):
            out.append("bearish_engulfing")
        # piercing / dark cloud: open beyond prior, close back past the prior midpoint
        if (a.bull and b.bear and a.o < b.l and b.mid < a.c < b.o):
            out.append("piercing_line")
        if (a.bear and b.bull and a.o > b.h and b.o < a.c < b.mid):
            out.append("dark_cloud_cover")
        # harami: small current body inside the prior (large) body, opposite colour
        if (b.body_frac >= 0.5 and a.body < b.body * 0.6
                and max(a.o, a.c) <= max(b.o, b.c) and min(a.o, a.c) >= min(b.o, b.c)):
            if a.bull and b.bear:
                out.append("bullish_harami")
            elif a.bear and b.bull:
                out.append("bearish_harami")
        # tweezers: matching extreme two bars running, opposite colour
        tol = 0.0015 * a.c
        if abs(a.l - b.l) <= tol and a.bull and b.bear:
            out.append("tweezer_bottom")
        if abs(a.h - b.h) <= tol and a.bear and b.bull:
            out.append("tweezer_top")

    # three-candle
    if b is not None and c3 is not None:
        # morning/evening star: big body, small "star" body gapping away, big opposite body
        star_small = b.body_frac <= _SMALL_BODY
        if (c3.bear and star_small and a.bull and a.c > c3.mid
                and c3.body_frac >= 0.5 and a.body_frac >= 0.5):
            out.append("morning_star")
        if (c3.bull and star_small and a.bear and a.c < c3.mid
                and c3.body_frac >= 0.5 and a.body_frac >= 0.5):
            out.append("evening_star")
        # three soldiers / crows: three same-colour bodies, each opening within the prior
        if (c3.bull and b.bull and a.bull and b.c > c3.c and a.c > b.c
                and b.o > c3.o and a.o > b.o and all(x.body_frac >= 0.5 for x in (c3, b, a))):
            out.append("three_white_soldiers")
        if (c3.bear and b.bear and a.bear and b.c < c3.c and a.c < b.c
                and b.o < c3.o and a.o < b.o and all(x.body_frac >= 0.5 for x in (c3, b, a))):
            out.append("three_black_crows")

    # Noise filter: when a directional multi-candle pattern fires, a single-candle
    # marubozu (continuation) or plain doji (indecision) on the same bar is just its
    # shape restated — drop it so the read stays clean.
    if any(PATTERNS.get(k, {}).get("n", 1) >= 2 for k in out):
        out = [k for k in out
               if not (PATTERNS.get(k, {}).get("n") == 1
                       and PATTERNS.get(k, {}).get("kind") in ("continuation", "indecision"))]
    return out


def detect(bars: list[dict]) -> list[dict]:
    """Detect candlestick patterns on the most recent completed bar of `bars`
    (ascending by date; caller sorts). Returns a list of hits, strongest-prior first:

        [{key, label, bias, kind, candles, prior, trend_context, trend_ok}]

    `trend_ok` flags whether the preceding trend matched the pattern's required context
    (a mismatch is still returned but marked, so the UI can dim an out-of-context signal
    rather than hide it). Empty list when nothing fires or history is too short."""
    rows = [b for b in bars if all(b.get(k) is not None for k in ("open", "high", "low", "close"))]
    if len(rows) < 3:
        return []
    cs = [_C(b) for b in rows]
    # Trend context = the run of closes BEFORE the signal candle.
    prior_closes = [c.c for c in cs[-(_TREND_LOOKBACK + 1):-1]]
    trend = _trend(prior_closes)

    hits: list[dict] = []
    for key in _detect_at(cs, trend):
        meta = PATTERNS.get(key, {})
        hits.append({
            "key": key,
            "label": _LABELS.get(key, key.replace("_", " ").title()),
            "bias": meta.get("bias", "neutral"),
            "kind": meta.get("kind", "reversal"),
            "candles": meta.get("n", 1),
            "prior": meta.get("prior"),
            "trend_context": trend,
            "trend_ok": _trend_ok(meta.get("trend"), trend),
        })
    # De-dupe (a doji variant + doji can co-fire) and sort by prior desc, in-context first.
    seen: set[str] = set()
    uniq = [h for h in hits if not (h["key"] in seen or seen.add(h["key"]))]
    uniq.sort(key=lambda h: (h["trend_ok"], h["prior"] or 0), reverse=True)
    return uniq
