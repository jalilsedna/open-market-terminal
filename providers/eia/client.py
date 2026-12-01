"""EIA Open Data API v2, over a client this repository owns (MAR-177 stage 3, owner decision 2026-11-25).

One documented request form (https://www.eia.gov/opendata/documentation.php, read 2026-11-25):
`https://api.eia.gov/v2/<route>/data/` with the key as the `api_key` query parameter ("Note that our
API Key must always appear in the URL"), `frequency`, `data[0]=value`, `facets[series][]=<id>`,
`start`, `sort[0][column]=period`, `sort[0][direction]=asc` and `length` (at most 5,000 rows in JSON).
The rows are under `response.data`. Values are strings (API v2.1.6).

Errors are typed and sanitized: `EiaDisabled` (no key, the `*Disabled` convention `degrade.reason`
maps) and `EiaError` with the HTTP `status` or the `transport` failure. The key travels only in the
query string and is never echoed.

Not verified in the documentation: the route `petroleum/stoc/wstk` and the series `WCESTUS1`. The
first box read with the key verifies them (MAR-177).
"""
from __future__ import annotations

from typing import Any

from config import get_settings

_BASE = "https://api.eia.gov/v2"
#: One weekly stocks read took 20.4 s on the box (2026-11-26, MAR-292).
_TIMEOUT_S = 45.0
_MAX_LENGTH = 5000


class EiaDisabled(RuntimeError):
    """No EIA key configured."""


class EiaError(RuntimeError):
    """An EIA request failed. The message never contains the key or the URL."""

    def __init__(self, message: str, *, status: int | None = None, transport: str | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.transport = transport


def series_data(route: str, series_id: str, *, frequency: str = "weekly", start_date: str | None = None) -> list[dict]:
    """The vendor rows of one series on one route, oldest first, as EIA sends them."""
    import httpx  # noqa: PLC0415 — lazy: only needed at fetch time

    key = get_settings().eia_api_key
    if not key:
        raise EiaDisabled("EIA_API_KEY not set")
    params: dict[str, Any] = {"frequency": frequency, "data[0]": "value", "facets[series][]": series_id,
                              "sort[0][column]": "period", "sort[0][direction]": "asc", "length": _MAX_LENGTH}
    if start_date:
        params["start"] = start_date
    params["api_key"] = key
    path = route.strip("/")
    try:
        resp = httpx.get(f"{_BASE}/{path}/data/", params=params, timeout=_TIMEOUT_S)
        resp.raise_for_status()
        body = resp.json()
    except httpx.HTTPStatusError as exc:
        raise EiaError(f"{path}: HTTP {exc.response.status_code}", status=exc.response.status_code) from None
    except httpx.HTTPError as exc:
        raise EiaError(f"{path}: {type(exc).__name__}", transport=type(exc).__name__) from None
    except ValueError:
        raise EiaError(f"{path}: the body is not JSON") from None
    rows = ((body or {}).get("response") or {}).get("data") if isinstance(body, dict) else None
    if not isinstance(rows, list):
        raise EiaError(f"{path}: no response.data list")
    return rows


def values(rows: list[dict], series_id: str) -> list[dict]:
    """`{"date", <SERIES_ID>: float}` rows from the vendor rows of `series_id`. A row with no number
    is dropped, never read as zero."""
    out: list[dict] = []
    for row in rows:
        if not isinstance(row, dict) or row.get("series") not in (None, series_id):
            continue
        try:
            value = float(row.get("value"))
        except (TypeError, ValueError):
            continue
        out.append({"date": str(row.get("period") or "")[:10], series_id: value})
    return out
