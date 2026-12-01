"""English ordinal suffixes for the percentile readouts.

🔴 EVERY PERCENTILE IN THE PRODUCT WAS SUFFIXED `th` UNCONDITIONALLY (screenshot, 2026-08-19),
so a calm tape read **"2th pct of ~3y"** — and `1th` / `3th` in the frames before it. Cosmetic,
but it sits directly beside a number the customer is being asked to read as a precision claim,
which is the worst place to look careless.

⚠️ HARDCODED LITERALS LIKE `≥90th pct` ARE CORRECT ENGLISH AND ARE LEFT ALONE — 11th, 12th and
13th take `th` too, which is exactly the case a naive `n % 10` rule gets wrong.
"""

from __future__ import annotations


def ordinal_suffix(n: int) -> str:
    """`st`/`nd`/`rd`/`th` for an integer — 1st, 2nd, 3rd, 4th … 11th, 12th, 13th … 21st."""
    tens = abs(int(n)) % 100
    if 11 <= tens <= 13:
        return "th"
    return {1: "st", 2: "nd", 3: "rd"}.get(tens % 10, "th")


def ordinal(n: float) -> str:
    """Round to an integer and append its ordinal suffix ('2' → '2nd')."""
    i = round(n)
    return f"{i}{ordinal_suffix(i)}"
