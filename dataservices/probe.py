"""Provider capability probe (SPEC.md §5 step 2, §6) — what each data route ACTUALLY returns.

Calls every provider route the product reads, for real symbols, and records success/failure, provider,
row count, columns and date span. Re-run it after any provider, plan or dependency change: it is the
box-side measurement the offline tests cannot be.

🔑 **It probes the clients this repository owns** (`docs/openbb-removal.md` §D.5 step 6). It used to call
OpenBB routes directly (`obb.cftc.*`, `obb.economy.*`, `obb.fixedincome.*`) — routes the product no
longer reads, so a green probe would have described nothing that serves a user. The VX futures curve is
probed on the route `vx_curve_source` CONFIGURES (`term_structure.vx_curve_route`) — the `cboe` default,
still OpenBB-backed pending a permitted source (§E.6), or Databento `XCBF.PITCH` settlements. The label
names which, so a green line can never describe a route the product is not reading.

**The Databento VX route is billed per pull (two per read), so it is SKIPPED unless `--include-billable` is
passed** — a diagnostic must not spend by default. Price it first with `scripts/vx_databento_preflight.py`.

Read-only and fault-tolerant: one route failing never aborts the run. Needs keys + network (box only).

Usage:
    python -m dataservices.probe
    python -m dataservices.probe --include-billable     # also probe billable routes (Databento VX)
"""

from __future__ import annotations

import json
import sys
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

from marketdata.instrument_templates import INSTRUMENT_TEMPLATES

# Where the machine-readable probe report is written. `cache/data/` is already
# gitignored (SPEC.md §6), so the report never lands in version control.
REPORT_PATH = Path("cache/data/probe_report.json")


@dataclass
class ProbeResult:
    """What one endpoint call actually returned."""

    label: str
    need: str  # which SPEC §3 need this covers
    ok: bool = False
    provider: str | None = None
    rows: int = 0
    columns: list[str] = field(default_factory=list)
    latest: str | None = None  # most recent date seen in the data
    earliest: str | None = None
    error: str | None = None
    skipped: bool = False  # deliberately not called (a billable route without --include-billable)

    def summary_line(self) -> str:
        if self.skipped:
            return f"  [SKIP] {self.label:<34} {self.error}"
        if not self.ok:
            return f"  [FAIL] {self.label:<34} {self.error}"
        span = ""
        if self.earliest and self.latest:
            span = f"  {self.earliest}→{self.latest}"
        elif self.latest:
            span = f"  latest {self.latest}"
        cols = ", ".join(self.columns[:6])
        if len(self.columns) > 6:
            cols += ", …"
        return (
            f"  [ OK ] {self.label:<34} provider={self.provider or '?':<16}"
            f" rows={self.rows:<5}{span}\n"
            f"         cols: {cols}"
        )


def _describe(obj: Any) -> tuple[str | None, int, list[str], str | None, str | None]:
    """Pull (provider, rows, columns, earliest, latest) out of a route's answer.

    The owned clients answer with a list of row dicts, or an envelope dict: `{ok: False, reason}` is a
    refusal and RAISES (so it is recorded as a failure with its reason), and `{chain: [...]}` /
    `{events: [...]}` carry the rows. Anything else degrades to "no rows" — never a crash.
    """
    provider = None
    results: Any = obj
    if isinstance(obj, dict):
        if obj.get("ok") is False:
            raise RuntimeError(f"{obj.get('kind') or 'refused'}: {obj.get('reason') or 'no reason given'}")
        provider = obj.get("provider")
        results = next((obj[k] for k in ("chain", "events", "rows", "results") if isinstance(obj.get(k), list)),
                       [obj])

    records = [_to_dict(r) for r in results] if isinstance(results, list) else [_to_dict(results)]
    rows = len(records)
    columns = [str(c) for c in records[0].keys()] if records else []
    if provider is None and records:
        provider = records[0].get("_provider") or records[0].get("source_provider")

    earliest, latest = _date_span(records)
    return provider, rows, columns, earliest, latest


def _to_dict(item: Any) -> dict:
    """Best-effort conversion of a pydantic result row to a plain dict."""
    for attr in ("model_dump", "dict"):
        fn = getattr(item, attr, None)
        if callable(fn):
            try:
                return fn()
            except Exception:  # noqa: BLE001
                pass
    return dict(item) if isinstance(item, dict) else {"value": item}


def _date_span(records: list[dict]) -> tuple[str | None, str | None]:
    """Find the earliest/latest date-like value across records, if any."""
    dates: list[date] = []
    for rec in records:
        for key in ("date", "Date", "datetime", "timestamp"):
            val = rec.get(key) if isinstance(rec, dict) else None
            if val is None:
                continue
            if isinstance(val, (datetime, date)):
                dates.append(val.date() if isinstance(val, datetime) else val)
            else:
                try:
                    dates.append(datetime.fromisoformat(str(val)[:10]).date())
                except ValueError:
                    pass
            break
    if not dates:
        return None, None
    return min(dates).isoformat(), max(dates).isoformat()


class ProbeSkipped(Exception):
    """Raised by a probe call that was deliberately not made; recorded as SKIP, never as a failure."""


def _skip(reason: str) -> Callable[[], Any]:
    def call() -> Any:
        raise ProbeSkipped(reason)
    return call


def _run(results: list[ProbeResult], label: str, need: str, call: Callable[[], Any]) -> None:
    """Execute one probe call and append a recorded result."""
    res = ProbeResult(label=label, need=need)
    try:
        obj = call()
        provider, rows, columns, earliest, latest = _describe(obj)
        res.ok = rows > 0 or provider is not None
        res.provider = provider
        res.rows = rows
        res.columns = columns
        res.earliest = earliest
        res.latest = latest
        if rows == 0:
            res.error = "no rows returned"
            res.ok = False
    except ProbeSkipped as skip:
        res.skipped = True
        res.error = str(skip)
    except Exception as exc:  # noqa: BLE001 — record, never abort the run
        res.error = f"{type(exc).__name__}: {exc}".replace("\n", " ")[:200]
    results.append(res)
    print(res.summary_line())


def build_probes(include_billable: bool = False) -> list[tuple[str, str, Callable[[], Any]]]:
    """The (label, need, call) specs to probe — one per route the product reads. A billable route is a
    SKIP spec unless `include_billable`."""
    from datetime import timedelta

    from dataservices import cot, macro, market, term_structure

    probes: list[tuple[str, str, Callable[[], Any]]] = []
    recent = (date.today() - timedelta(days=120)).isoformat()
    last_week = (date.today() - timedelta(days=5)).isoformat()

    # --- Futures EOD — the stored daily series ---
    for _code, inst in INSTRUMENT_TEMPLATES.items():
        probes.append((f"market.futures_history {inst.futures_symbol}", "futures price (EOD)",
                       lambda s=inst.futures_symbol: market.futures_history(s)))

    # --- Equity / ETF / index proxy — dataservices/price_history.py (Twelve Data) ---
    probes.append(("market.equity_history AAPL", "equity history", lambda: market.equity_history("AAPL")))
    probes.append(("market.equity_intraday SPY 5m", "equity intraday (Twelve Data)",
                   lambda: market.equity_intraday("SPY", interval="5m", start_date=last_week)))
    for sym in ("QQQ", "DIA"):
        probes.append((f"market.proxy_history {sym}", "index ETF proxy", lambda s=sym: market.proxy_history(s)))

    # --- Macro — FX, FRED, the Fed's H.15, the FRED calendar ---
    for pair in ("EURUSD", "GBPUSD"):
        probes.append((f"macro.fx_history {pair}", "FX spot", lambda p=pair: macro.fx_history(p)))
    probes.append(("market.etf_history SPY", "index ETF (macro panel)", lambda: market.etf_history("SPY")))
    for sid in ("DGS10", "DTWEXBGS"):
        probes.append((f"macro.fred_series {sid}", "FRED series",
                       lambda s=sid: macro.fred_series(s, start_date=recent)))
    probes.append(("macro.yield_curve (H.15)", "yield curve", macro.yield_curve))
    probes.append(("macro.economic_calendar 7d", "economic calendar", lambda: macro.economic_calendar(7)))
    probes.append(("macro.fomc_meetings (Fed page)", "FOMC meeting dates", macro.fomc_meetings))
    probes.append(("macro.forex_factory_week", "Forex Factory week calendar", macro.forex_factory_week))

    # --- COT — CFTC Public Reporting API ---
    probes.append(("cot.cot_search 'gold'", "COT search", lambda: cot.cot_search("gold")))
    probes.append(("cot.cot_history 088691", "COT positioning", lambda: cot.cot_history("088691")))

    # News: no provider — nothing to probe.

    # Options: no provider — nothing to probe.

    # --- VX futures curve — the CONFIGURED route (`vx_curve_source`), §E.6 ---
    try:
        vx_symbol, vx_provider = term_structure.vx_curve_route()
    except term_structure.VxCurveSourceInvalid as exc:
        # A misconfigured source is a probe FINDING, not a probe crash: the whole point of this run is
        # to tell the operator which routes are real, and "the setting names no route" is the answer.
        return [*probes, ("term_structure.futures_curve (configured: INVALID)", "VIX futures curve",
                          _skip(f"vx_curve_source is {exc.value!r} — expected one of "
                                f"{', '.join(term_structure.VX_SOURCES)}; no source is read"))]
    if vx_provider == "none":
        # Declared unavailable (§E.6c). A probe must report the CONFIGURED route, and the configured
        # route is "no source" — probing `cboe` anyway would print a green line for a route the product
        # does not read, which is the exact defect this probe was rewritten to stop.
        probes.append((f"term_structure.futures_curve {vx_symbol} (configured: none — explicitly unavailable)",
                       "VIX futures curve",
                       _skip("`vx_curve_source=none` — the VIX curve is declared unavailable; "
                             "no source is read and the regime casts no VIX vote")))
    elif vx_provider == "databento":
        label = f"term_structure.futures_curve {vx_symbol} (configured: databento XCBF.PITCH settlements)"
        call = (lambda: term_structure.futures_curve(vx_symbol, provider="databento")) if include_billable else \
            _skip("billable (2 Databento pulls) — price it with `python -m scripts.vx_databento_preflight`, "
                  "then pass --include-billable")
        probes.append((label, "VIX futures curve", call))
    else:
        probes.append((f"term_structure.futures_curve {vx_symbol} "
                       "(configured: cboe delayed 4 PM levels, owned adapter)", "VIX futures curve",
                       lambda: term_structure.futures_curve(vx_symbol, provider="cboe")))
    return probes


def main(argv: list[str] | None = None) -> None:
    include_billable = "--include-billable" in (sys.argv[1:] if argv is None else argv)
    print("Templates:", ", ".join(INSTRUMENT_TEMPLATES))
    print("Probing every provider route the product reads (read-only)…\n")

    results: list[ProbeResult] = []
    for label, need, call in build_probes(include_billable=include_billable):
        _run(results, label, need, call)

    ok = sum(1 for r in results if r.ok)
    skipped = sum(1 for r in results if r.skipped)
    print(f"\nSummary: {ok}/{len(results) - skipped} endpoints returned data; {skipped} skipped (billable).")
    failed = [r.label for r in results if not r.ok and not r.skipped]
    if failed:
        print("Needs attention:", ", ".join(failed))

    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(
        json.dumps(
            {
                "generated_at": datetime.now().isoformat(timespec="seconds"),
                "results": [asdict(r) for r in results],
            },
            indent=2,
            default=str,
        ),
        encoding="utf-8",
    )
    print(f"Wrote machine-readable report → {REPORT_PATH}")


if __name__ == "__main__":
    main()
