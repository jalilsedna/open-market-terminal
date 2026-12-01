"""V1 — Macro Dashboard domain logic (SPEC.md §4 V1).

Composes the `dataservices.macro` data functions into the dashboard's panels and
computes derived metrics (% change over day/week/month, 2s10s spread, latest
tiles). Each panel is built independently and fault-tolerant: if a provider
fails or is unavailable, that panel returns `ok=False` with a reason and the
rest of the dashboard still renders (SPEC.md §6 — label availability explicitly,
never imply a tradeable signal).

Services never import OpenBB directly; they go through `dataservices/`.
"""

from __future__ import annotations

import logging
import math
import time
from collections.abc import Callable
from datetime import date, timedelta
from typing import Any

from cache import EMPTY_TTL_SECONDS
from cache.store import cached, get_or_set
from concurrency import parallel_map
from dataservices import macro
from services import degrade, source_answers

# Bounded lookback for the dashboard's FRED reads. OpenBB's fred provider returns the ENTIRE
# series with no start_date — a DAILY series is huge (DGS10 ≈ 16k rows / ~20s since 1962), and
# fetching that per cold verdict inside the dashboard is what stalled the scanner sweep. The
# tiles only need the latest value (CPI needs 12 months back for YoY) and the panels only need
# ~1-month changes, so a ~3-year window is ample and cuts a daily series ~20x → sub-second.
_FRED_LOOKBACK_DAYS = 1100


def _fred_start() -> str:
    """Recent start_date (YYYY-MM-DD) for the dashboard's bounded FRED reads."""
    return (date.today() - timedelta(days=_FRED_LOOKBACK_DAYS)).isoformat()

# The tracking ETFs of the index futures the user trades (SPEC §4 V1), each under its own name.
# MAR-119 (owner decision 2026-11-20): no row reads an ETF under an index name. No source serves a
# cash index since brief 76 R6, so these rows showed the ETF as `^GSPC`/`^NDX`/`^DJI` before.
INDEX_PROXIES = {
    "SPY": "S&P 500 ETF (SPY)",
    "QQQ": "Nasdaq-100 ETF (QQQ)",
    "DIA": "Dow Jones ETF (DIA)",
}

# FRED series shown as macro tiles: id -> (label, unit).
MACRO_TILES = {
    "UNRATE": ("Unemployment rate", "%"),
    "CPIAUCSL": ("CPI (headline, YoY)", "% YoY"),
    "DGS10": ("10Y Treasury yield", "%"),
    "FEDFUNDS": ("Fed funds rate", "%"),
    # MAR-177 task 4: the 10-year TIPS yield, a gold and silver driver. Context only: no factor reads it.
    "DFII10": ("10Y real yield (TIPS)", "%"),
}


def _pct(latest: float | None, prior: float | None) -> float | None:
    if latest is None or prior in (None, 0):
        return None
    try:
        pct = (float(latest) - float(prior)) / float(prior) * 100
        return round(pct, 2) if math.isfinite(pct) else None
    except (TypeError, ValueError, ZeroDivisionError):
        return None


def _nth_back(values: list[float], n: int) -> float | None:
    """Value n steps before the last, or None if the series is too short."""
    return values[-1 - n] if len(values) > n else None


def _finite(value: Any) -> bool:
    try:
        return math.isfinite(float(value))
    except (TypeError, ValueError):
        return False


def _series_change(records: list[dict], value_key: str) -> dict:
    """Latest value + day/week/month change for an ordered (oldest→newest) series."""
    points = [(r.get("date"), r.get(value_key)) for r in records if _finite(r.get(value_key))]
    if not points:
        raise ValueError("series has no usable values")
    values = [v for _, v in points]
    latest = values[-1]
    return {
        "as_of": str(points[-1][0])[:10],
        "value": round(float(latest), 4),
        "change_1d_pct": _pct(latest, _nth_back(values, 1)),
        "change_1w_pct": _pct(latest, _nth_back(values, 5)),
        "change_1m_pct": _pct(latest, _nth_back(values, 21)),
    }


def _fred_value_key(records: list[dict]) -> str:
    """The non-date column of a FRED series (named after the series id)."""
    for key in records[0]:
        if str(key).lower() not in ("date", "datetime", "index"):
            return key
    raise ValueError("no value column in FRED series")


def _panel(builder: Callable[[], dict], freshness: str) -> dict:
    """Run a panel builder, attaching freshness on success or a reason on failure."""
    try:
        data = builder()
        data.setdefault("ok", True)
        data["freshness"] = freshness
        return data
    except Exception as exc:  # noqa: BLE001 — one panel must not sink the dashboard
        return {"ok": False, "error": degrade.reason(exc)}


# --- Panel builders ----------------------------------------------------------

def _rates_panel() -> dict:
    # federal_reserve returns rates as decimals (0.0449 = 4.49%). Normalize to
    # percent so the curve matches the FRED-sourced yield tile, and so 2s10s is
    # a correct basis-point spread. Field names carry the unit to avoid ambiguity.
    curve = macro.yield_curve()
    points = [
        {
            "maturity": r.get("maturity"),
            "years": r.get("maturity_years"),
            "rate_pct": round(float(r["rate"]) * 100, 3),
        }
        for r in curve
        if r.get("rate") is not None
    ]
    by_years = {round(float(p["years"]), 2): p["rate_pct"] for p in points if p.get("years") is not None}

    def nearest(target: float) -> float | None:
        if not by_years:
            return None
        yr = min(by_years, key=lambda y: abs(y - target))
        return by_years[yr] if abs(yr - target) <= 0.5 else None

    two, ten = nearest(2.0), nearest(10.0)
    # Both are in percent; (ten - two) is in percentage points × 100 -> basis points.
    spread = round((ten - two) * 100, 1) if (two is not None and ten is not None) else None
    return {
        "curve": points,
        "two_year_pct": two,
        "ten_year_pct": ten,
        "spread_2s10s_bps": spread,
        "curve_date": str(curve[-1].get("date"))[:10] if curve else None,
    }


def _fx_change(pair: str) -> dict:
    rows = macro.fx_history(pair)
    return {**_series_change(rows, "close"), "provider": macro.served_provider(rows)}


def _dollar_fx_panel() -> dict:
    usd = macro.fred_series("DTWEXBGS", start_date=_fred_start())
    return {
        "dollar_index": {"series": "DTWEXBGS", **_series_change(usd, _fred_value_key(usd))},
        "eurusd": _fx_change("EURUSD"),
        "gbpusd": _fx_change("GBPUSD"),
    }


def _one_tile(series_id: str, label: str, unit: str) -> dict:
    """Build one macro tile from a bounded FRED read. Isolated so the tiles can be fetched
    concurrently (each is an independent network call) instead of serially."""
    try:
        records = macro.fred_series(series_id, start_date=_fred_start())
        key = _fred_value_key(records)
        values = [r.get(key) for r in records if r.get(key) is not None]
        latest = float(values[-1])
        # CPI as a level -> show year-over-year change instead of the index.
        if series_id == "CPIAUCSL":
            value = _pct(latest, _nth_back(values, 12))
        else:
            value = round(latest, 2)
        return {"label": label, "value": value, "unit": unit,
                "as_of": str(records[-1].get("date"))[:10]}
    except Exception as exc:  # noqa: BLE001 — skip a tile, keep the rest
        return {"label": label, "value": None, "unit": unit, "error": f"{type(exc).__name__}"}


def _macro_tiles_panel() -> dict:
    # Fetch the tiles CONCURRENTLY — each is an independent FRED call, so serial fetches
    # (previously up to 4 × the per-call timeout) needlessly stacked latency on the hot
    # verdict/regime path. Preserve MACRO_TILES order in the output.
    specs = [(sid, lab, unit) for sid, (lab, unit) in MACRO_TILES.items()]
    tiles = parallel_map(lambda s: _one_tile(*s), specs)
    return {"tiles": list(tiles)}


def _index_row(symbol: str, label: str) -> dict:
    """One index row: the tracking ETF's own series, in ETF price (USD), never index points.

    `served_symbol` / `substituted` / `units` stay on the row for the renderers. A stamped row
    (`market.substituted_symbol`) still says what served it.
    """
    from dataservices import market  # noqa: PLC0415

    rows = market.etf_history(symbol)
    served = market.substituted_symbol(rows)
    return {
        "label": label,
        **_series_change(rows, "close"),
        "requested_symbol": symbol,
        "served_symbol": served or symbol,
        "substituted": served is not None,
        "units": "ETF price (USD)",
        "provider": macro.served_provider(rows),
    }


def _indices_panel() -> dict:
    from services.degrade import reason  # noqa: PLC0415

    out = {}
    for symbol, label in INDEX_PROXIES.items():
        try:
            out[symbol] = _index_row(symbol, label)
        except Exception as exc:  # noqa: BLE001 — one index must not sink the panel
            out[symbol] = {"label": label, "ok": False, "requested_symbol": symbol,
                           "error": reason(exc, label=symbol)}
    return {"indices": out}


#: The calendar sources after Forex Factory, in label order. Each one is read on its own.
_CALENDAR_SOURCES: tuple[tuple[str, Callable[[int], list[dict]]], ...] = (
    ("fred", lambda days_ahead: macro.economic_calendar(days_ahead=days_ahead)),
    (macro.FOMC_PROVIDER, lambda days_ahead: macro.fomc_calendar(days_ahead)),
)

#: The keys of a calendar row that the panel serves.
_CALENDAR_KEYS = ("date", "event", "country", "currency", "importance", "importance_rated", "holiday",
                  "actual", "previous", "consensus", "forecast", "meeting_start", "tentative",
                  "source_provider")


def _calendar_panel(days_ahead: int = 7) -> dict:
    """Forex Factory for the days of its week file, then FRED release dates and the Fed's FOMC rate
    decisions for the later days, soonest first (MAR-177, owner decision 2026-11-23).

    When Forex Factory answers, a FRED row on a day that its file covers is not served. A Fed FOMC
    row is always served: it is the Board's own date, and the file can lack a matching row. When
    Forex Factory fails, FRED and the Fed serve every day. One source failing does not hide the
    others. Its short reason is in `unavailable`, by source name. When every source fails, the last
    error is raised, and the route degrades to `ok: false`. Each row names its source."""
    events: list[dict] = []
    served: list[str] = []
    unavailable: dict[str, str] = {}
    last_error: Exception | None = None
    covered: tuple[str, str] | None = None
    try:
        week = macro.forex_factory_calendar(days_ahead)
    except Exception as exc:  # noqa: BLE001 — one source must not sink the calendar
        last_error = exc
        unavailable[macro.FOREX_FACTORY_PROVIDER] = degrade.reason(exc, label=macro.FOREX_FACTORY_PROVIDER)
    else:
        _store_forex_factory_week(week)
        served.append(macro.FOREX_FACTORY_PROVIDER)
        events.extend(week["events"])
        covered = (week["first_day"], week["last_day"])
    for name, read in _CALENDAR_SOURCES:
        try:
            rows = read(days_ahead)
        except Exception as exc:  # noqa: BLE001 — one source must not sink the calendar
            last_error = exc
            unavailable[name] = degrade.reason(exc, label=name)
            continue
        served.append(name)
        if covered is not None and name == "fred":
            rows = [r for r in rows if not covered[0] <= str(r.get("date") or "")[:10] <= covered[1]]
        events.extend(rows)
    if not served and last_error is not None:
        raise last_error
    trimmed = [{k: ev.get(k) for k in _CALENDAR_KEYS if k in ev} for ev in macro.soonest_first(events)]
    providers = sorted({ev["source_provider"] for ev in trimmed if ev.get("source_provider")})
    return {"events": trimmed, "count": len(trimmed), "provider": ", ".join(providers) or None,
            "unavailable": unavailable}


#: The point-in-time store key of a Forex Factory week file. The file covers many currencies, so
#: the instrument is `*` (`docs/news-fundamentals-redesign.md` section 4.1).
FOREX_FACTORY_STORE = (macro.FOREX_FACTORY_PROVIDER, "calendar_week", "*")


def _store_forex_factory_week(week: dict) -> None:
    """Write the whole Forex Factory week file to `source_answers`, as received (MAR-177). Its
    `forecast` field is the consensus that the macro-surprise input needs, and the vendor keeps no
    history of it. One receipt is one row: the client answers the same receipt for 30 minutes, and
    the store does not write the same `received_at` again. A store failure never breaks the panel."""
    if week.get("received_at") is None:
        return
    source, kind, instrument = FOREX_FACTORY_STORE
    source_answers.record(source, kind, instrument, week.get("payload"), received_at=week["received_at"],
                          request={"endpoint": "ff_calendar_thisweek.json"})


#: How often the pre-cache stores the Forex Factory week file (MAR-177, owner decision 2026-11-24).
CALENDAR_STORE_EVERY_S = 6 * 3600

#: Monotonic time of the last stored read. `None` means no read has succeeded in this process.
_CALENDAR_STORE_STATE: dict[str, float | None] = {"at": None}

_log = logging.getLogger("macro")


def store_calendar_week() -> bool:
    """Read the Forex Factory week file and store it, at most once in 6 hours (MAR-177).

    The pre-cache calls this on every cycle. Inside 6 hours of the last stored read it does
    nothing. The Forex Factory client still requests its file at most once in 30 minutes. A failed
    read writes nothing, is logged and is read again on the next cycle. It never raises. Returns
    True only when this call read the file."""
    last = _CALENDAR_STORE_STATE["at"]
    if last is not None and time.monotonic() - last < CALENDAR_STORE_EVERY_S:
        return False
    try:
        week = macro.forex_factory_calendar(7)
    except Exception as exc:  # noqa: BLE001 — a failed read must not break the pre-cache
        _log.warning("calendar store: Forex Factory read failed: %s",
                     degrade.reason(exc, label=macro.FOREX_FACTORY_PROVIDER))
        return False
    _store_forex_factory_week(week)
    _CALENDAR_STORE_STATE["at"] = time.monotonic()
    return True


#: US commercial crude oil stocks excluding the SPR, weekly, thousand barrels: the EIA series
#: `WCESTUS1` on the route `petroleum/stoc/wstk`. The free CL input of MAR-177 stage 3 (owner
#: decisions 2026-11-25). FRED does not serve it (HTTP 400, measured 2026-11-25), so it reads EIA.
#: Record only: nothing votes on it yet.
CRUDE_STOCKS_ROUTE = "petroleum/stoc/wstk"
CRUDE_STOCKS_SERIES = "WCESTUS1"
CRUDE_STOCKS_STORE = ("eia", "crude_stocks", "CL")
CRUDE_STOCKS_STORE_EVERY_S = 6 * 3600
#: The recent window of each read. EIA publishes one week at a time, so 120 days holds the
#: newest week and any revision of the weeks before it.
CRUDE_STOCKS_WINDOW_DAYS = 120
_CRUDE_STOCKS_STORE_STATE: dict[str, float | None] = {"at": None}


def store_crude_stocks() -> bool:
    """Read the EIA crude stocks series and store the vendor rows in `source_answers`, at most once in
    6 hours (MAR-177 stage 3, record only).

    The receipt time is the time of this call. The read can come from the macro cache, so the
    answer may be older than its receipt time. That only delays it, so a backtest sees no future.
    EIA gives the week, not the release time (Wednesday 10:30 New York, holiday weeks later), so
    `published_at` is None. A failed read writes
    nothing, is logged and is read again on the next cycle. It never raises. Returns True only when
    this call stored an answer."""
    last = _CRUDE_STOCKS_STORE_STATE["at"]
    if last is not None and time.monotonic() - last < CRUDE_STOCKS_STORE_EVERY_S:
        return False
    start = (date.today() - timedelta(days=CRUDE_STOCKS_WINDOW_DAYS)).isoformat()
    try:
        rows = macro.eia_series(CRUDE_STOCKS_ROUTE, CRUDE_STOCKS_SERIES, start_date=start)
    except Exception as exc:  # noqa: BLE001 — a failed read must not break the pre-cache
        _log.warning("crude stocks store: EIA read failed: %s", degrade.reason(exc, label="eia"))
        return False
    source, kind, instrument = CRUDE_STOCKS_STORE
    source_answers.record(source, kind, instrument, rows,
                          request={"endpoint": f"v2/{CRUDE_STOCKS_ROUTE}/data", "series": CRUDE_STOCKS_SERIES,
                                   "frequency": "weekly", "start": start})
    _CRUDE_STOCKS_STORE_STATE["at"] = time.monotonic()
    return True


def calendar(days_ahead: int = 7) -> dict:
    """Upcoming Forex Factory events, FRED release dates and FOMC rate decisions, trimmed. They back
    the dashboard tile and `GET /macro/calendar`. Only a Forex Factory row has a time of day and an
    impact rating. Cached on the `calendar` TTL (6h), so a dashboard refresh does not call a source
    again. An answer with an unavailable source is kept for minutes only, so the failed source is
    read again soon. The Forex Factory client still requests its file at most once in 30 minutes."""
    return get_or_set("calendar", "macro_calendar", days_ahead, lambda: _calendar_panel(days_ahead),
                      cache_empty_for=EMPTY_TTL_SECONDS, empty_when=_calendar_source_failed)


def _calendar_source_failed(panel: dict) -> bool:
    return bool((panel or {}).get("unavailable"))


def _some_panel_failed(dashboard: dict) -> bool:
    """A dashboard with a failed panel is memoized for minutes, not hours, so it is retried soon. A
    calendar panel with an unavailable source counts as failed."""
    return (any(not (p or {}).get("ok") for p in dashboard.values())
            or _calendar_source_failed(dashboard.get("calendar") or {}))


def served_providers(dashboard: dict) -> list[str]:
    """The providers that SERVED a built dashboard, panel by panel — for the envelope's label, never a
    configured or retired one (`docs/defects.md` §7 item 76). Rates come only from the Fed's H.15
    (`macro.yield_curve`) and the dollar index and tiles only from FRED (`macro.fred_series`), so a
    panel that answered names them; the FX, index and calendar rows name their own stamp. A failed
    panel, a failed tile or index row, and an unstamped row name nothing."""
    names: set[str] = set()
    rates = dashboard.get("rates") or {}
    if rates.get("ok") and rates.get("curve"):
        names.add("federal_reserve")
    fx = dashboard.get("dollar_fx") or {}
    if fx.get("ok"):
        names.add("fred")
        names.update(p for k in ("eurusd", "gbpusd") if (p := (fx.get(k) or {}).get("provider")))
    tiles = dashboard.get("macro_tiles") or {}
    if tiles.get("ok") and any(t.get("value") is not None and not t.get("error")
                               for t in tiles.get("tiles") or []):
        names.add("fred")
    indices = dashboard.get("indices") or {}
    if indices.get("ok"):
        names.update(p for row in (indices.get("indices") or {}).values()
                     if (row or {}).get("ok") is not False and (p := (row or {}).get("provider")))
    calendar = dashboard.get("calendar") or {}
    if calendar.get("ok") and calendar.get("provider"):
        names.update(calendar["provider"].split(", "))
    return sorted(names)


def every_panel_failed(dashboard: dict) -> bool:
    """No panel came back: a metered caller is refunded (`app.quota.metered_call`'s `_failed`)."""
    return bool(dashboard) and not any((p or {}).get("ok") for p in dashboard.values())


# Memoized so `GET /macro/dashboard` can charge `provider.heavy` only when it recomputes (brief 09,
# owner decision 2026-10-14). `calendar` (6 h) is the shortest TTL among its inputs: the calendar
# panel, the same TTL `calendar()` above uses; the rate, FX, FRED and index fetchers hold 24 h.
@cached("calendar", cache_empty_for=EMPTY_TTL_SECONDS, empty_when=_some_panel_failed)
def build_dashboard() -> dict:
    """Assemble the full V1 macro dashboard (all panels, each fault-tolerant).

    The five panels are built concurrently — each makes its own independent,
    network-bound provider calls.
    """
    specs = [
        ("rates", _rates_panel, "daily (latest session)"),
        ("dollar_fx", _dollar_fx_panel, "EOD / daily"),
        ("macro_tiles", _macro_tiles_panel, "FRED release cadence"),
        ("indices", _indices_panel, "EOD (daily)"),
        ("calendar", _calendar_panel, "upcoming 7 days"),
    ]
    built = parallel_map(lambda s: (s[0], _panel(s[1], s[2])), specs)
    return dict(built)
