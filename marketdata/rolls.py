"""The roll day and the roll window of a stored Databento `v.0` roll (MAR-302 design section 9a C1).

The roll day R is the CME day that starts at the event's `effective_at` (17:00 CT the evening before).
It is the UTC date of `effective_at` plus 12 hours.

The window is R and the `ARCHIVE_WINDOW_WEEKDAYS_BEFORE` weekdays before R. Owner decision 2026-11-29,
after a box measurement: on 20 NQ rolls, the TickStream tape moved to the new contract 2 to 4 weekdays
before R. In the window an archive bar is `undeclared` (`dataservices.roll_events.archive_contract`),
and the tape backtest skips the day (`tapebt.rolls.near_roll`). Both read the number and the formula
here, so each lives once. Pure: no store and no network.
"""
from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

__all__ = ["ARCHIVE_WINDOW_WEEKDAYS_BEFORE", "roll_day", "window_start"]

#: The weekdays before the roll day R that are in the roll window (owner 2026-11-29).
ARCHIVE_WINDOW_WEEKDAYS_BEFORE = 5


def roll_day(effective_at: str) -> date:
    """The roll day R of a `v.0` event with the UTC ISO text `effective_at`."""
    return (datetime.fromisoformat(effective_at) + timedelta(hours=12)).astimezone(UTC).date()


def window_start(r: date) -> date:
    """The first day of the roll window of `r`: `ARCHIVE_WINDOW_WEEKDAYS_BEFORE` weekdays before `r`."""
    d, n = r, 0
    while n < ARCHIVE_WINDOW_WEEKDAYS_BEFORE:
        d -= timedelta(days=1)
        n += d.weekday() < 5
    return d
