"""US Treasury constant-maturity yields — the Federal Reserve's H.15 release, read from the Board's own
Data Download Program, over a client this repository owns.

Replaces OpenBB's `fixedincome.government.yield_curve(provider="federal_reserve")`
(`docs/openbb-removal.md` §C.6). It is the SAME official source that route read — the Board's
public Data Download Program CSV for the H.15 nominal constant-maturity package — so what changes is
who owns the request, the parsing and the failure modes, not the data. Public-domain official
statistics; no key.

Contract (captured from the route it replaces, pinned in `tests/test_fred_fed_calendar_direct.py`):
the LATEST date carrying any value, one row per maturity in the fixed order
`month_1 … year_30`, each `{"date": "YYYY-MM-DD", "maturity": "year_10", "maturity_years": 10.0,
"rate": 0.0449}` — `rate` as a DECIMAL (the H.15 percent ÷ 100), `None` where H.15 prints `ND` (no
data). A row with no value is kept, not dropped: the consumer (`services/macro._rates_panel`) filters
on `rate`. The request URL is the documented export for that package (`rel=H15`, `layout=seriescolumn`,
`label=include`), whose CSV carries five label rows before the `Time Period` header.
"""
from __future__ import annotations

import csv
import io
from typing import Any

URL = ("https://www.federalreserve.gov/datadownload/Output.aspx?rel=H15&series=bf17364827e38702b42a58cf8eaa3f78"
       "&lastobs=&from=&to=&filetype=csv&label=include&layout=seriescolumn&type=package")
_TIMEOUT_S = 20.0

#: H.15 nominal constant maturities, in the package's column order.
MATURITIES: tuple[str, ...] = ("month_1", "month_3", "month_6", "year_1", "year_2", "year_3", "year_5",
                               "year_7", "year_10", "year_20", "year_30")
_NO_DATA = {"ND", "", "NA", "N/A"}


class FedH15Error(RuntimeError):
    """The H.15 download failed or did not parse. Short and sanitized."""

    def __init__(self, message: str, *, status: int | None = None, transport: str | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.transport = transport


def maturity_years(maturity: str) -> float | None:
    """`month_3` → 0.25, `year_10` → 10.0."""
    unit, _, n = maturity.partition("_")
    if not n.isdigit() or unit not in ("month", "year"):
        return None
    return int(n) * (12 if unit == "year" else 1) / 12


def _download() -> str:
    import httpx  # noqa: PLC0415 — lazy: only needed at fetch time

    try:
        resp = httpx.get(URL, timeout=_TIMEOUT_S, follow_redirects=True)
        resp.raise_for_status()
    except httpx.HTTPStatusError as exc:
        raise FedH15Error(f"H.15 download: HTTP {exc.response.status_code}",
                          status=exc.response.status_code) from None
    except httpx.HTTPError as exc:
        raise FedH15Error(f"H.15 download: {type(exc).__name__}", transport=type(exc).__name__) from None
    return resp.text


def parse(text: str) -> list[dict[str, Any]]:
    """The latest non-empty date of an H.15 package CSV, as maturity rows (see module docstring)."""
    rows = list(csv.reader(io.StringIO(text or "")))
    header_at = next((i for i, r in enumerate(rows) if r and r[0].strip().lower() == "time period"), None)
    if header_at is None:
        raise FedH15Error("H.15 download: no 'Time Period' header row")
    width = 1 + len(MATURITIES)
    latest: tuple[str, list[str]] | None = None
    for r in rows[header_at + 1:]:
        if len(r) < width or len(r[0].strip()) < 10:
            continue
        values = [v.strip() for v in r[1:width]]
        if all(v in _NO_DATA for v in values):
            continue
        day = r[0].strip()[:10]
        if latest is None or day > latest[0]:
            latest = (day, values)
    if latest is None:
        raise FedH15Error("H.15 download: no dated row carries a value")
    day, values = latest
    out = []
    for maturity, raw in zip(MATURITIES, values, strict=True):
        rate: float | None = None
        if raw not in _NO_DATA:
            try:
                rate = float(raw) / 100
            except ValueError:
                rate = None
        out.append({"date": day, "maturity": maturity, "maturity_years": maturity_years(maturity),
                    "rate": rate})
    return out


def yield_curve() -> list[dict[str, Any]]:
    """The latest H.15 nominal Treasury curve."""
    return parse(_download())
