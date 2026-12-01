"""BIS — the Bank for International Settlements' data API, dataset `WS_CBPOL` (central bank policy
rates), over a client this repository owns. Keyless.

Owner decision 2026-11-13 (MAR-177 stage 2a-bis): BIS serves all five legs of the rate-differential
factor. FRED is the named fallback for USD, EUR and GBP (`services/rate_differential.py`).

Measured on stats.bis.org on 2026-11-13 (MAR-177 comment 19:55Z):

* `GET /api/v1/data/WS_CBPOL/D.<CC>/all?format=csv&detail=dataonly&startPeriod=YYYY-MM-DD` answers
  HTTP 200 with the columns `FREQ,REF_AREA,TIME_PERIOD,OBS_VALUE`, with and without a User-Agent.
* One country per request: `D.JP+D.GB` returned one country only. This client sends one area.
* An unknown area (`D.ZZ`) answers HTTP 404.
* Without `detail=dataonly` the CSV carries 15 columns, including the `COMPILATION` text.
* Area codes: USD `US`, EUR `XM`, GBP `GB`, JPY `JP`, AUD `AU`. Daily rows are released around
  mid-week, so the newest row can be up to about nine days old.
* `format=csv` without `lastNObservations` once returned an empty body for JP. An empty body is
  returned as no rows, never as an error, and the caller decides what an empty leg means.

Contract of `policy_rate`: rows `{"date": "YYYY-MM-DD", "rate": float}`, oldest first, one row per
date, a row whose `REF_AREA` is not the requested area dropped. Errors are typed: `BisError` with
the HTTP `status` or the `transport` failure. The message never carries the URL.
"""
from __future__ import annotations

import csv
import io

_BASE = "https://stats.bis.org/api/v1/data/WS_CBPOL"
_TIMEOUT_S = 15.0
#: Our own User-Agent, as `providers/tickstream/transport.py` sends (a vendor edge blocked the
#: default one there, MAR-172).
_UA = "market-terminal/1.0"
_COLUMNS = ("REF_AREA", "TIME_PERIOD", "OBS_VALUE")


class BisError(RuntimeError):
    """A BIS request failed. The message never contains the URL."""

    def __init__(self, message: str, *, status: int | None = None, transport: str | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.transport = transport


def _get_csv(ref_area: str, start_date: str | None) -> str:
    import httpx  # noqa: PLC0415 — lazy: only needed at fetch time

    params = {"format": "csv", "detail": "dataonly"}
    if start_date:
        params["startPeriod"] = start_date
    try:
        resp = httpx.get(f"{_BASE}/D.{ref_area}/all", params=params, timeout=_TIMEOUT_S,
                         headers={"Accept": "text/csv", "User-Agent": _UA})
        resp.raise_for_status()
    except httpx.HTTPStatusError as exc:
        raise BisError(f"WS_CBPOL D.{ref_area}: HTTP {exc.response.status_code}",
                       status=exc.response.status_code) from None
    except httpx.HTTPError as exc:
        raise BisError(f"WS_CBPOL D.{ref_area}: {type(exc).__name__}", transport=type(exc).__name__) from None
    return resp.text


def _num(raw: object) -> float | None:
    try:
        value = float(str(raw).strip())
    except (TypeError, ValueError):
        return None
    return value if value == value and value not in (float("inf"), float("-inf")) else None


def parse_csv(text: str, ref_area: str) -> list[dict]:
    """The `dataonly` CSV as `{"date", "rate"}` rows, oldest first, one row per date. Rows of another
    area, a malformed date or a non-numeric value are dropped. An empty body is no rows. A body with
    rows but without the expected columns raises `BisError`."""
    body = (text or "").strip()
    if not body:
        return []
    reader = csv.DictReader(io.StringIO(body))
    fields = set(reader.fieldnames or ())
    if not fields.issuperset(_COLUMNS):
        raise BisError(f"WS_CBPOL D.{ref_area}: unexpected CSV columns")
    by_date: dict[str, float] = {}
    for row in reader:
        if str(row.get("REF_AREA") or "").strip() != ref_area:
            continue
        day = str(row.get("TIME_PERIOD") or "").strip()[:10]
        value = _num(row.get("OBS_VALUE"))
        if len(day) == 10 and day[4] == "-" and day[7] == "-" and value is not None:
            by_date[day] = value
    return [{"date": day, "rate": by_date[day]} for day in sorted(by_date)]


def policy_rate(ref_area: str, *, start_date: str | None = None) -> list[dict]:
    """The daily policy rate of one BIS reference area (`US`, `XM`, `GB`, `JP`, `AU`), percent, as
    `{"date", "rate"}` rows oldest first. `start_date` (YYYY-MM-DD) bounds the fetch. See the module
    docstring for the contract."""
    area = (ref_area or "").strip().upper()
    if len(area) != 2 or not area.isalpha():
        raise BisError(f"WS_CBPOL: {area!r} is not a reference area")
    return parse_csv(_get_csv(area, start_date), area)
