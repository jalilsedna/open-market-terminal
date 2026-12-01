"""The VX (Cboe VIX futures) curve from CFE's own daily settlements, via Databento `XCBF.PITCH`.

🔑 **WHY THIS EXISTS** (`docs/openbb-removal.md` §E.6). The VIX curve that `analysis.regime()` votes on
is OpenBB's `cboe` route, which builds it from Cboe's delayed EQUITY-quote endpoints — the source class
§E.6 forbids adopting, and the last OpenBB runtime route. This module is the permitted replacement:
the exchange's own data, licensed through a vendor the product already holds a client for.

**What it reads — every claim here is sourced, and the sources are named:**

* Dataset `XCBF.PITCH` — Databento's capture of the primary CFE Multicast PITCH feed (Databento
  catalogue and announcement, 2026-04-15; VX schemas listed: `definition`, `statistics`, `ohlcv-1d`, …;
  history from 2018-11-04).
* `definition` records: `raw_symbol`, `instrument_class` (`F` = future, `S` = futures spread), and
  `expiration` — "the last eligible trade time … Some publishers only provide date-level granularity"
  (`databento-dbn==0.63.0`, `InstrumentDefMsg.expiration`).
* `statistics` records with `stat_type == SETTLEMENT_PRICE` (3): "`ts_ref` will indicate the trading
  date of the settlement price"; `update_action` `DELETE` (2) removes a statistic (`databento-dbn==0.63.0`,
  values read from the installed enums). CFE's PITCH Settlement message (0xB9) carries a trade date and an
  `Issue` of `i`/`I` (indicative), `S` (approved) or `R` (re-issued) (Cboe CFE Multicast PITCH spec,
  "Settlement Message Fields").
* ⚠️ **NOT ESTABLISHED:** how Databento encodes CFE's `Issue` in `stat_flags`. The raw flags are carried
  on every point and never interpreted; the LAST settlement record per contract and trading date wins.

**Semantic change, stated rather than hidden.** The OpenBB `cboe` route priced the curve from delayed
last-trade QUOTES. This route prices it from the exchange's daily SETTLEMENT prices: one coherent
end-of-day snapshot per trading date, not an intraday level. Contango/backwardation is read the same way
(front vs deepest monthly), but the numbers are different numbers.

**Contract selection.** Standard monthly VX futures only — `instrument_class == "F"` and a raw symbol
`VX/<month code><year digit>` (e.g. `VX/U6`, the form Databento's VX catalogue lists). Weeklies, spreads,
VXM and anything else are excluded, matching the monthly curve the `cboe` route returned. A contract is on
the curve for a trading date only if it had not expired by that date and has a settlement FOR that date.

**Negatives are typed, never faked** (`VxCurveUnavailable.kind`): `not_configured` (no key) ·
`not_permitted` (the operator has not selected this source) · `budget` (the Databento credit guard refused)
· `entitlement` · `rate_limited` · `timeout` · `provider_error` · `malformed` · `empty` (no settlements in the
window) · `incomplete` (fewer than a front AND a second month on one trading date) · `stale` (the newest
complete trading date is too old for the requested date). There is no fallback to spot VIX, an ETF, a
continuous series, or another price type.

**Cost and permission.** Two Databento pulls per uncached read (`request_plan`: definitions + statistics over
an 11-day window), each counted by the existing credit guard (`providers/databento/client._guard`; add `VX` to the
symbol allowlist if one is set). The guard COUNTS pulls; it is not a money cap. The record volume and the cost
are **UNMEASURED**: the `statistics` schema for CFE also carries price limits, open interest and end-of-day
summary fields (Databento venue docs, "Statistics normalization"), so it is not "a few records per contract".
Price the exact requests with `python -m scripts.vx_databento_preflight` (metadata only; Databento documents
metadata as free) before any retrieval. **No request has been made from this repository to establish
entitlement, cost or the settlement flag encoding.** Displaying or redistributing CFE-derived data to paying
customers is governed by venue licensing (Databento passes CFE's fees through; see docs/openbb-removal.md
§E.6a), separately from Databento's usage charges — this module does not settle that question.
"""
from __future__ import annotations

import math
import re
from datetime import UTC, date, datetime, timedelta
from typing import Any

DATASET = "XCBF.PITCH"
PARENT_SYMBOL = "VX.FUT"
ROUTE = f"databento {DATASET} statistics SETTLEMENT_PRICE + definition ({PARENT_SYMBOL}, stype_in=parent)"
PRICE_BASIS = "CFE daily settlement price"

SETTLEMENT_PRICE = 3        # databento_dbn.StatType.SETTLEMENT_PRICE (0.63.0)
UPDATE_DELETE = 2           # databento_dbn.StatUpdateAction.DELETE (0.63.0)
FUTURE_CLASS = "F"          # databento_dbn.InstrumentClass.FUTURE

#: Columns each schema must carry for `build_curve` to read it; anything less is `malformed`.
DEFINITION_FIELDS = ("instrument_id", "raw_symbol", "instrument_class", "expiration")
STATISTICS_FIELDS = ("instrument_id", "stat_type", "price", "ts_ref")

#: Calendar days searched back from the requested date for the latest complete settlement date.
WINDOW_DAYS = 10
#: The newest complete trading date may be at most this many calendar days before the requested date
#: (a long weekend plus a holiday); older is `stale`, not served.
STALE_AFTER_DAYS = 4

_MONTHLY = re.compile(r"^VX/[FGHJKMNQUVXZ]\d$")


class VxCurveUnavailable(RuntimeError):
    def __init__(self, kind: str, detail: str) -> None:
        super().__init__(f"{kind}: {detail}")
        self.kind = kind
        self.detail = detail


def _classify_provider_error(exc: BaseException) -> VxCurveUnavailable:
    """A Databento client failure → a typed refusal. Messages are Databento's own API messages, which do
    not carry the key; only a short class-based summary is kept anyway."""
    text = str(exc).lower()
    name = type(exc).__name__
    if "401" in text or "403" in text or "not authorized" in text or "entitle" in text or "license" in text:
        return VxCurveUnavailable("entitlement", f"Databento refused {DATASET} ({name})")
    if "429" in text or "rate limit" in text:
        return VxCurveUnavailable("rate_limited", f"Databento rate limit ({name})")
    if "timeout" in text or "timed out" in text:
        return VxCurveUnavailable("timeout", f"Databento did not answer in time ({name})")
    return VxCurveUnavailable("provider_error", f"Databento request failed ({name})")


def _day(value: Any) -> date | None:
    """A trading date from a datetime-like, a pandas Timestamp, an ISO string or epoch nanoseconds."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.astimezone(UTC).date() if value.tzinfo else value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if not math.isfinite(value) or value <= 0 or value >= 18446744073709551615:
            return None
        return datetime.fromtimestamp(value / 1e9, tz=UTC).date()
    to_py = getattr(value, "to_pydatetime", None)
    if callable(to_py):
        try:
            return _day(to_py())
        except (ValueError, OverflowError):
            return None
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None


def _records(store: Any, required: tuple[str, ...], schema: str) -> list[dict]:
    frame = store.to_df() if store is not None else None
    if frame is None or len(frame) == 0:
        return []
    frame = frame.reset_index()
    missing = [c for c in required if c not in frame.columns]
    if missing:
        raise VxCurveUnavailable("malformed", f"{schema} records lack {missing}")
    return frame.to_dict("records")


def contracts(definitions: list[dict], trading_day: date) -> dict[Any, dict]:
    """instrument_id → {symbol, expiration} for standard monthly VX futures not expired before `trading_day`."""
    out: dict[Any, dict] = {}
    for rec in definitions:
        symbol = str(rec.get("raw_symbol") or "").strip()
        klass = str(getattr(rec.get("instrument_class"), "value", rec.get("instrument_class")) or "")
        if klass != FUTURE_CLASS or not _MONTHLY.match(symbol):
            continue
        expiration = _day(rec.get("expiration"))
        if expiration is None or expiration < trading_day:
            continue
        out[rec.get("instrument_id")] = {"symbol": symbol, "expiration": expiration}
    return out


def settlements(statistics: list[dict]) -> dict[date, dict[Any, dict]]:
    """trading date → instrument_id → the LAST settlement record for it (deletes honoured)."""
    by_day: dict[date, dict[Any, dict]] = {}
    ordered = sorted(statistics, key=lambda r: (str(r.get("ts_recv") or ""), str(r.get("sequence") or "")))
    for rec in ordered:
        try:
            stat_type = int(rec.get("stat_type"))
        except (TypeError, ValueError):
            continue
        if stat_type != SETTLEMENT_PRICE:
            continue
        trading_day = _day(rec.get("ts_ref"))
        if trading_day is None:
            continue
        instrument = rec.get("instrument_id")
        if int(rec.get("update_action") or 1) == UPDATE_DELETE:
            by_day.get(trading_day, {}).pop(instrument, None)
            continue
        by_day.setdefault(trading_day, {})[instrument] = rec
    return by_day


def build_curve(definitions: list[dict], statistics: list[dict], requested: date) -> dict:
    """The curve for the newest trading date ≤ `requested` that has a front AND a second monthly settlement.

    Pure: no network. Raises `VxCurveUnavailable` (`empty`, `incomplete`, `stale`, `malformed`)."""
    by_day = settlements(statistics)
    candidates = sorted((d for d in by_day if d <= requested), reverse=True)
    if not candidates:
        raise VxCurveUnavailable("empty", f"no VX settlements on or before {requested.isoformat()}")
    skipped: list[str] = []
    for trading_day in candidates:
        live = contracts(definitions, trading_day)
        points = []
        for instrument, rec in by_day[trading_day].items():
            contract = live.get(instrument)
            if contract is None:
                continue
            price = rec.get("price")
            if not isinstance(price, (int, float)) or isinstance(price, bool) or not math.isfinite(price) or price <= 0:
                skipped.append(f"{contract['symbol']} {trading_day.isoformat()}: invalid settlement price")
                continue
            points.append({"expiration": contract["expiration"].isoformat(), "symbol": contract["symbol"],
                           "price": float(price), "trading_date": trading_day.isoformat(),
                           "stat_flags": int(rec.get("stat_flags") or 0)})
        points.sort(key=lambda p: p["expiration"])
        if len(points) < 2:
            skipped.append(f"{trading_day.isoformat()}: {len(points)} monthly settlement(s), need front and second")
            continue
        age = (requested - trading_day).days
        if age > STALE_AFTER_DAYS:
            raise VxCurveUnavailable("stale", f"newest complete VX settlement date is {trading_day.isoformat()}, "
                                              f"{age} days before {requested.isoformat()}")
        return {"trading_date": trading_day.isoformat(), "points": points, "skipped": skipped,
                "price_basis": PRICE_BASIS}
    raise VxCurveUnavailable("incomplete", "; ".join(skipped[:3]) or "no complete VX curve in the window")


def request_plan(requested: date) -> list[dict]:
    """The exact `timeseries.get_range` keyword sets one uncached read sends, in order.

    The ONE place these parameters are written: `fetch` sends them and `providers/databento/vx_preflight.py` prices
    them with Databento's free metadata endpoints, so an estimate can never describe a different request
    from the one the product makes. Whole UTC days — the granularity Databento documents its `definition`
    cost estimate as accurate for."""
    common = {"dataset": DATASET, "symbols": [PARENT_SYMBOL], "stype_in": "parent",
              "start": (requested - timedelta(days=WINDOW_DAYS)).isoformat(),
              "end": (requested + timedelta(days=1)).isoformat()}
    return [{**common, "schema": "definition"}, {**common, "schema": "statistics"}]


def fetch(requested: date | None = None) -> dict:
    """Fetch definitions + settlements for the window and build the curve. Network: two Databento pulls."""
    from config import get_settings  # noqa: PLC0415
    from providers.databento import client as databento  # noqa: PLC0415

    if not databento.enabled():
        raise VxCurveUnavailable("not_configured", "no Databento key is configured")
    day = requested or datetime.now(UTC).date()
    definition_request, statistics_request = request_plan(day)
    try:
        databento._guard(PARENT_SYMBOL)        # noqa: SLF001 — the shared credit guard, counted per pull
        databento._guard(PARENT_SYMBOL)        # noqa: SLF001
    except databento.CreditGuardError as exc:
        raise VxCurveUnavailable("budget", str(exc)) from None
    try:
        import databento as db  # noqa: PLC0415 — lazy: the app imports without the package

        client = db.Historical(get_settings().databento_api_key)
        definitions = _records(databento._get_range(client, **definition_request),  # noqa: SLF001
                               DEFINITION_FIELDS, "definition")
        statistics = _records(databento._get_range(client, **statistics_request),  # noqa: SLF001
                              STATISTICS_FIELDS, "statistics")
    except VxCurveUnavailable:
        raise
    except Exception as exc:  # noqa: BLE001 — every client failure is classified, never passed through
        raise _classify_provider_error(exc) from None
    curve = build_curve(definitions, statistics, day)
    return {**curve, "provider": "databento", "dataset": DATASET, "route": ROUTE,
            "fetched_at": datetime.now(UTC).replace(microsecond=0).isoformat()}
