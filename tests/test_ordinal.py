"""English ordinal suffixes — the '2th pct of ~3y' defect (screenshot, 2026-08-19)."""

from __future__ import annotations

import pytest

from services.ordinal import ordinal, ordinal_suffix


@pytest.mark.parametrize("n,expected", [
    (1, "1st"), (2, "2nd"), (3, "3rd"), (4, "4th"),
    # The teens are the case a naive `n % 10` rule gets wrong.
    (11, "11th"), (12, "12th"), (13, "13th"), (14, "14th"),
    (21, "21st"), (22, "22nd"), (23, "23rd"),
    (0, "0th"), (90, "90th"), (100, "100th"), (101, "101st"),
    (111, "111th"), (112, "112th"), (113, "113th"),
])
def test_ordinal(n, expected):
    assert ordinal(n) == expected


def test_ordinal_rounds_a_float():
    """Percentiles arrive as floats — they were formatted `:.0f`, so rounding is the behavior."""
    assert ordinal(1.4) == "1st"
    assert ordinal(2.6) == "3rd"


def test_suffix_matches_the_hardcoded_literals_left_in_place():
    """`≥90th pct` and `≤15th` are written out in services/gates.py and analysis.py prose and are
    CORRECT — this pins that the helper agrees, so nobody 'fixes' them later."""
    assert ordinal_suffix(90) == "th"
    assert ordinal_suffix(15) == "th"
    assert ordinal_suffix(85) == "th"
