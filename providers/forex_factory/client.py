"""The Forex Factory economic calendar of the current week, from its public JSON file.

Source: `https://nfs.faireconomy.media/ff_calendar_thisweek.json`. Public, no key (owner decision
2026-11-23, MAR-177). The file of the next week answered HTTP 404 (measured 2026-11-23).

File shape (measured 2026-11-23, 75 rows, 10 192 bytes, `application/json`): a JSON list of objects
with the keys `title`, `country`, `date`, `impact`, `forecast` and `previous`. `country` is a
currency code ("USD", "EUR"), not a country. `date` is ISO 8601 with a UTC offset
("2026-11-23T08:30:00-05:00"). `impact` is "Low", "Medium", "High" or "Holiday". An absent
`forecast` or `previous` is "". The file has no `actual` field.

Poll rule: at most one request in `_MIN_POLL_S` (30 minutes, the rate limit from the 2026-11-13
research, not measured here). In that time a read returns the last answer, or raises the last
error again. A failed request also waits the full interval, so a refusal is not asked again soon.

A body that is HTML, or a row in a form that this parser does not know, raises `ForexFactoryError`.
A changed file never becomes a wrong date or an empty calendar.

`week_answer` also gives the decoded file as received and our UTC receipt time. The calendar writes
them to the point-in-time store `source_answers` (MAR-177, `docs/news-fundamentals-redesign.md`
section 4.3: the `forecast` field is the consensus that the macro-surprise input needs).
"""
from __future__ import annotations

import copy
import json
import threading
import time
from datetime import UTC, datetime
from typing import Any

URL = "https://nfs.faireconomy.media/ff_calendar_thisweek.json"
_TIMEOUT_S = 20.0
#: Our own User-Agent, as `providers/bis/client.py` sends. This value answered HTTP 200 (measured
#: 2026-11-23).
_UA = "market-terminal/1.0"
_MIN_POLL_S = 30 * 60

#: The impact levels of the file that are a rating. "Holiday" is a day off, not a rating.
RATED_IMPACTS = ("Low", "Medium", "High")
HOLIDAY_IMPACT = "Holiday"


class ForexFactoryError(RuntimeError):
    """The calendar file failed or did not parse. Short and sanitized."""

    def __init__(self, message: str, *, status: int | None = None, transport: str | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.transport = transport


#: The last request: its monotonic time, and its answer or its error. One process serves the app
#: (`Dockerfile`: `--workers 1`), so this holds the poll rule for every caller.
_POLL: dict[str, Any] = {"at": None, "answer": None, "error": None}
_POLL_LOCK = threading.Lock()


def _download() -> tuple[str, str]:
    """The response body and its content type."""
    import httpx  # noqa: PLC0415 — lazy: only needed at fetch time

    try:
        resp = httpx.get(URL, timeout=_TIMEOUT_S, follow_redirects=True,
                         headers={"Accept": "application/json", "User-Agent": _UA})
        resp.raise_for_status()
    except httpx.HTTPStatusError as exc:
        raise ForexFactoryError(f"Forex Factory calendar: HTTP {exc.response.status_code}",
                                status=exc.response.status_code) from None
    except httpx.HTTPError as exc:
        raise ForexFactoryError(f"Forex Factory calendar: {type(exc).__name__}",
                                transport=type(exc).__name__) from None
    return resp.text, resp.headers.get("content-type", "")


def _text(row: dict, key: str) -> str | None:
    value = row.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise ForexFactoryError(f"Forex Factory calendar: {key} is not text")
    return value.strip() or None


def _row(row: Any) -> dict[str, Any]:
    if not isinstance(row, dict):
        raise ForexFactoryError("Forex Factory calendar: a row is not an object")
    title, currency, stamp, impact = (_text(row, k) for k in ("title", "country", "date", "impact"))
    if not title or not currency or not stamp or not impact:
        raise ForexFactoryError("Forex Factory calendar: a row has no title, currency, date or impact")
    try:
        when = datetime.fromisoformat(stamp)
    except ValueError:
        raise ForexFactoryError(f"Forex Factory calendar: unknown date form {stamp[:30]!r}") from None
    if when.tzinfo is None:
        raise ForexFactoryError(f"Forex Factory calendar: a date has no UTC offset {stamp[:30]!r}")
    return {"date": when.isoformat(), "event": title, "currency": currency.upper(), "impact": impact,
            "forecast": _text(row, "forecast"), "previous": _text(row, "previous")}


def _decode(text: str, content_type: str) -> list[Any]:
    """The decoded file, as received: a non-empty JSON list. Raises on any other body."""
    body = (text or "").lstrip()
    if "html" in (content_type or "").lower() or body.startswith("<"):
        raise ForexFactoryError("Forex Factory calendar: the answer is an HTML page, not the calendar file")
    try:
        payload = json.loads(body)
    except ValueError:
        raise ForexFactoryError("Forex Factory calendar: the answer is not JSON") from None
    if not isinstance(payload, list):
        raise ForexFactoryError("Forex Factory calendar: the answer is not a list of rows")
    if not payload:
        raise ForexFactoryError("Forex Factory calendar: the week file has no rows")
    return payload


def _rows(payload: list[Any]) -> list[dict[str, Any]]:
    rows = [_row(r) for r in payload]
    return sorted(rows, key=lambda r: datetime.fromisoformat(r["date"]))


def parse(text: str, content_type: str = "application/json") -> list[dict[str, Any]]:
    """Every row of the file, oldest first: `{date, event, currency, impact, forecast, previous}`.

    `date` is the file's own time with its UTC offset. An absent `forecast` or `previous` is None,
    never "" and never 0."""
    return _rows(_decode(text, content_type))


def week_answer() -> dict[str, Any]:
    """The current week file: `{rows, payload, received_at}`. At most one request in `_MIN_POLL_S`.

    `rows` are the parsed rows (`parse`). `payload` is the decoded file, as received. `received_at`
    is our UTC clock when the answer arrived, in ISO seconds. Inside the poll interval the same
    answer comes back with the same `received_at`. A body that does not parse raises, so a failed
    read has no answer.

    The lock is held during the request (`_TIMEOUT_S`, 20 s). So a second caller waits for that
    answer and does not send a second request."""
    with _POLL_LOCK:
        at = _POLL["at"]
        if at is not None and time.monotonic() - at < _MIN_POLL_S:
            if _POLL["error"] is not None:
                raise _POLL["error"]
            return copy.deepcopy(_POLL["answer"])
        _POLL["at"] = time.monotonic()
        try:
            text, content_type = _download()
            received_at = datetime.now(UTC).isoformat(timespec="seconds")
            payload = _decode(text, content_type)
            answer = {"rows": _rows(payload), "payload": payload, "received_at": received_at}
        except Exception as exc:  # noqa: BLE001 — every failure waits the full interval
            _POLL["answer"], _POLL["error"] = None, exc
            raise
        _POLL["answer"], _POLL["error"] = answer, None
        return copy.deepcopy(answer)


def week() -> list[dict[str, Any]]:
    """The rows of the current week file (`week_answer`). At most one request in `_MIN_POLL_S`."""
    return week_answer()["rows"]
