"""FOMC meeting dates from the Federal Reserve Board's own calendar page.

Source: `https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm`. It is the same host as
`providers/fed_h15` and the `fed-press` RSS feed. Public, no key (owner decision 2026-11-23, MAR-177).
No other current source serves future FOMC dates. FRED lists "FOMC Press Release" on every day.

Page shape (measured 2026-11-23, 166 359 bytes): one block for each year, headed
`<h4><a id="N">YYYY FOMC Meetings</a></h4>`. Each meeting has a `fomc-meeting__month` cell
("January", or "Apr/May" when the meeting spans two months) and a `fomc-meeting__date` cell
("27-28", "17-18*", "30-1", "22 (notation vote)"). A "*" marks a meeting with a Summary of Economic
Projections. The page says: "Each meeting date is tentative until confirmed at the meeting
immediately preceding it."

A cell in a form that this parser does not know raises `FedFomcError`. A changed page never
becomes a wrong date or a dropped meeting.
"""
from __future__ import annotations

import html
import re
from datetime import date
from typing import Any

URL = "https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm"
_TIMEOUT_S = 20.0

_YEAR_HEAD = re.compile(r'<h4><a id="\d+">\s*(\d{4}) FOMC Meetings\s*</a></h4>')
_MEETING = re.compile(
    r'fomc-meeting__month[^>]*>\s*<strong>([^<]+)</strong>.*?fomc-meeting__date[^>]*>([^<]+)<', re.S)
_DAYS = re.compile(r"^(\d{1,2})(?:-(\d{1,2}))?(\*)?\s*(?:\(([^)]+)\))?$")
_MONTH_NAMES = ("january", "february", "march", "april", "may", "june", "july", "august", "september",
                "october", "november", "december")
#: A full month name or its three-letter form ("Apr/May"). Nothing else is a month.
_MONTHS = {**{m: i for i, m in enumerate(_MONTH_NAMES, start=1)},
           **{m[:3]: i for i, m in enumerate(_MONTH_NAMES, start=1)}}


class FedFomcError(RuntimeError):
    """The calendar page failed or did not parse. Short and sanitized."""

    def __init__(self, message: str, *, status: int | None = None, transport: str | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.transport = transport


def _download() -> str:
    import httpx  # noqa: PLC0415 — lazy: only needed at fetch time

    try:
        resp = httpx.get(URL, timeout=_TIMEOUT_S, follow_redirects=True)
        resp.raise_for_status()
    except httpx.HTTPStatusError as exc:
        raise FedFomcError(f"FOMC calendar: HTTP {exc.response.status_code}",
                           status=exc.response.status_code) from None
    except httpx.HTTPError as exc:
        raise FedFomcError(f"FOMC calendar: {type(exc).__name__}", transport=type(exc).__name__) from None
    return resp.text


def _month(name: str) -> int:
    number = _MONTHS.get(name.strip().lower())
    if number is None:
        raise FedFomcError(f"FOMC calendar: unknown month {name.strip()[:20]!r}")
    return number


def _meeting(year: int, month_cell: str, date_cell: str) -> dict[str, Any]:
    """One meeting row. The second day of a "30-1" meeting is in the second month of "Apr/May"."""
    month_text = html.unescape(month_cell).strip()
    days_text = " ".join(html.unescape(date_cell).split())
    found = _DAYS.match(days_text)
    if not found:
        raise FedFomcError(f"FOMC calendar: unknown date form {days_text[:30]!r}")
    first_day, last_day, star, note = found.groups()
    months = [_month(m) for m in month_text.split("/")]
    if len(months) > 2 or (len(months) == 2 and not last_day):
        raise FedFomcError(f"FOMC calendar: unknown month form {month_text[:20]!r}")
    try:
        start = date(year, months[0], int(first_day))
        end = date(year, months[-1], int(last_day or first_day))
    except ValueError:
        raise FedFomcError(f"FOMC calendar: no such date {month_text[:20]!r} {days_text[:30]!r}") from None
    if end < start:
        raise FedFomcError(f"FOMC calendar: the meeting ends before it starts ({days_text[:30]!r})")
    return {"start": start.isoformat(), "end": end.isoformat(), "projections": bool(star),
            "note": note.strip() if note else None}


def parse(text: str) -> list[dict[str, Any]]:
    """Every meeting on the page, oldest first: `{start, end, projections, note}`.

    `start` and `end` are `YYYY-MM-DD`. `end` is the day of the statement. `projections` is True
    only where the page marks the meeting with "*". `note` is the page's text in parentheses, for
    example "notation vote", or None."""
    parts = _YEAR_HEAD.split(text or "")
    out: list[dict[str, Any]] = []
    for i in range(1, len(parts), 2):
        year = int(parts[i])
        block = parts[i + 1]
        cells = _MEETING.findall(block)
        if not cells:
            raise FedFomcError(f"FOMC calendar: the {year} block has no meeting row")
        # A cell in another shape does not match `_MEETING`. The counts then differ, and the read
        # refuses. A meeting is never dropped or joined to the date of the next row.
        if not block.count("fomc-meeting__month") == block.count("fomc-meeting__date") == len(cells):
            raise FedFomcError(f"FOMC calendar: a {year} meeting row has an unknown shape")
        out.extend(_meeting(year, month, days) for month, days in cells)
    if not out:
        raise FedFomcError("FOMC calendar: no year block on the page")
    return sorted(out, key=lambda m: m["start"])


def meetings() -> list[dict[str, Any]]:
    """Every FOMC meeting that the Board's calendar page lists."""
    return parse(_download())
