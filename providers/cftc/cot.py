"""CFTC Commitments of Traders — the Commission's own public reporting API, over a client this
repository owns.

Replaces OpenBB's `cftc.cot` and `cftc.cot_search` (`docs/openbb-removal.md` §C.7). The source is the
CFTC Public Reporting Environment (`publicreporting.cftc.gov`, a Socrata SODA API — documented at
https://publicreporting.cftc.gov/stories/s/r4w3-av2u), the same one the OpenBB provider called:

* history — the **Legacy, futures-only** dataset (`6dca-aqww`), filtered to one contract market code,
  from 1995-01-01, ordered by report date ascending;
* search — the Legacy dataset grouped by contract (code, name, commodity, group, subgroup, units),
  restricted to contracts that reported in the last 52 weeks.

**Report semantics, preserved.** A row is dated by its REPORT date (`report_date_as_yyyy_mm_dd`, the
Tuesday the positions describe), never by when it was fetched; the CFTC publishes it the following
Friday. Nothing here synthesises a row for a week the Commission did not publish.

Contract (captured from the OpenBB route, pinned in `tests/test_cftc_cot_direct.py`): history rows
carry `date` plus the Legacy fields under the names `services/cot.summarize` reads —
`market_and_exchange_names`, `open_interest_all`, and `{non_commercial,commercial,non_reportable}_
positions_{long,short}_all` as integers; every other column is kept under its lower-cased CFTC name.
Search rows are `{code: "CFTC_<code>", name, commodity, category, subcategory, units}`, one per code.
`cot_history` accepts a code with or without the `CFTC_` prefix, as before; a free-text name is
REFUSED rather than wildcard-matched (no consumer passes one — `services/cot` resolves codes first).

An optional Socrata app token (`CFTC_APP_TOKEN`) raises the anonymous rate limit; it is sent only as
the `X-App-Token` header and never echoed.
"""
from __future__ import annotations

import os
from typing import Any

_BASE = "https://publicreporting.cftc.gov/resource"
LEGACY_FUTURES_ONLY = "6dca-aqww"
LEGACY_COMBINED = "jun7-fc8e"
_TIMEOUT_S = 30.0
_HISTORY_START = "1995-01-01"
_SEARCH_WEEKS = 52

#: CFTC column → the field name the product has always read (the OpenBB model's aliases).
_ALIASES = {
    "report_date_as_yyyy_mm_dd": "date",
    "noncomm_positions_long_all": "non_commercial_positions_long_all",
    "noncomm_positions_short_all": "non_commercial_positions_short_all",
    "comm_positions_long_all": "commercial_positions_long_all",
    "comm_positions_short_all": "commercial_positions_short_all",
    "nonrept_positions_long_all": "non_reportable_positions_long_all",
    "nonrept_positions_short_all": "non_reportable_positions_short_all",
}
_STRING_COLUMNS = frozenset({
    "market_and_exchange_names", "cftc_contract_market_code", "cftc_market_code", "cftc_region_code",
    "cftc_commodity_code", "cftc_contract_market_code_quotes", "cftc_market_code_quotes",
    "cftc_commodity_code_quotes", "cftc_subgroup_code", "commodity_group_name", "commodity",
    "commodity_name", "commodity_subgroup_name", "contract_units", "yyyy_report_week_ww", "id",
    "futonly_or_combined", "contract_market_name",
})


class CftcError(RuntimeError):
    """A CFTC request failed or was refused. Short and sanitized."""

    def __init__(self, message: str, *, status: int | None = None, transport: str | None = None,
                 kind: str | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.transport = transport
        self.kind = kind


def _get(dataset: str, params: dict[str, str]) -> list[dict]:
    import httpx  # noqa: PLC0415 — lazy: only needed at fetch time

    headers = {}
    token = os.environ.get("CFTC_APP_TOKEN")
    if token:
        headers["X-App-Token"] = token
    try:
        resp = httpx.get(f"{_BASE}/{dataset}.json", params=params, headers=headers, timeout=_TIMEOUT_S)
        resp.raise_for_status()
        payload = resp.json()
    except httpx.HTTPStatusError as exc:
        raise CftcError(f"cftc {dataset}: HTTP {exc.response.status_code}",
                        status=exc.response.status_code) from None
    except httpx.HTTPError as exc:
        raise CftcError(f"cftc {dataset}: {type(exc).__name__}", transport=type(exc).__name__) from None
    except ValueError:
        raise CftcError(f"cftc {dataset}: response was not JSON", kind="malformed") from None
    if not isinstance(payload, list):
        raise CftcError(f"cftc {dataset}: expected a list of rows", kind="malformed")
    return [r for r in payload if isinstance(r, dict)]


def _code(raw: str) -> str:
    code = (raw or "").strip().upper()
    if code.startswith("CFTC_"):
        code = code[5:]
    # Contract market codes are alphanumeric; a few historical ones carry `+` (e.g. `12460+`).
    if not code or not code[:3].isdigit() or not code.replace("+", "").isalnum():
        raise CftcError("a CFTC contract market code is required (e.g. 088691)", kind="refused")
    return code


def _row(raw: dict) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in raw.items():
        k = key.lower().replace("__", "_")
        if value is None or value == "":
            continue
        if k == "report_date_as_yyyy_mm_dd":
            out["date"] = str(value).split("T")[0]
            continue
        name = _ALIASES.get(k, k)
        if k in _STRING_COLUMNS:
            v = str(value)
            out[name] = v.strip("()") if k == "contract_units" else v
        elif k.startswith("pct_"):
            try:
                out[name] = float(value) / 100
            except (TypeError, ValueError):
                out[name] = value
        elif k.startswith("conc_"):
            try:
                out[name] = float(value)
            except (TypeError, ValueError):
                out[name] = value
        else:
            try:
                out[name] = int(value)
            except (TypeError, ValueError):
                out[name] = value
    return out


def cot_history(code: str, *, futures_only: bool = True) -> list[dict]:
    """Every weekly Legacy report for one contract market, oldest → newest (see module docstring)."""
    market = _code(code)
    dataset = LEGACY_FUTURES_ONLY if futures_only else LEGACY_COMBINED
    rows = _get(dataset, {
        "$where": f"report_date_as_yyyy_mm_dd >= '{_HISTORY_START}' AND cftc_contract_market_code = '{market}'",
        "$order": "report_date_as_yyyy_mm_dd ASC",
        "$limit": "1000000",
    })
    out = [r for r in (_row(x) for x in rows) if r.get("date")]
    out.sort(key=lambda r: r["date"])
    return out


def cot_search(query: str, *, today: str | None = None) -> list[dict]:
    """Contracts whose code, name, commodity, group or subgroup contains `query`, reported within the
    last 52 weeks; one row per code, `code` prefixed `CFTC_` as the OpenBB route returned it."""
    from datetime import date, timedelta  # noqa: PLC0415

    term = (query or "").strip().replace("'", "''").upper()
    if not term:
        raise CftcError("a search term is required", kind="refused")
    cutoff = ((date.fromisoformat(today) if today else date.today()) - timedelta(weeks=_SEARCH_WEEKS)).isoformat()
    cols = ("cftc_contract_market_code,contract_market_name,commodity_name,commodity_group_name,"
            "commodity_subgroup_name,contract_units")
    like = " OR ".join(f"upper({c}) like '%{term}%'" for c in cols.split(","))
    rows = _get(LEGACY_FUTURES_ONLY, {
        "$select": cols, "$group": cols, "$limit": "50000",
        "$order": "commodity_group_name,commodity_subgroup_name,contract_market_name",
        "$where": f"report_date_as_yyyy_mm_dd > '{cutoff}' AND ({like})",
    })
    out, seen = [], set()
    for r in rows:
        code = str(r.get("cftc_contract_market_code") or "").strip()
        if not code or code in seen:
            continue
        seen.add(code)
        out.append({
            "code": f"CFTC_{code}",
            "name": r.get("contract_market_name"),
            "commodity": r.get("commodity_name"),
            "category": r.get("commodity_group_name"),
            "subcategory": r.get("commodity_subgroup_name"),
            "units": str(r.get("contract_units") or "").strip("()") or None,
        })
    return out
