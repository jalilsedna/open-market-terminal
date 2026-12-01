"""V5 — Futures Term Structure domain logic (SPEC.md §4 V5).

Reads forward curves and classifies them: contango (back > front → carry cost,
storage) vs backwardation (back < front → tight supply / convenience yield),
with the front/back spread and slope. Covers GC + energy (roll context) and the
VIX curve as a fear gauge — where VIX *backwardation* signals stress and
contango signals calm.

GC/SI/CL/NG read the stored Databento daily curve (`futures_curve_daily`, MAR-256). It is a
daily close with its own date, never a live price. Owner decision 2026-11-22: it is context only,
and the verdict does not read it (`vote_curve`). VIX uses CBOE and works on the free stack. Each
classified VIX curve is also snapshotted once a UTC day into the `snapshots` table, so a
contango↔backwardation *trajectory* accrues over time (the "curve-history seed"). A stored curve is
not snapshotted: the store keeps its own dated history.

Services never import OpenBB directly — they call `dataservices/`.
"""

from __future__ import annotations

import logging
from typing import Any

from app import db
from cache import EMPTY_TTL_SECONDS, store
from cache.store import cached
from dataservices import term_structure as ts
from services import degrade
from services.degrade import UserFacingError

log = logging.getLogger("term_structure")

# code -> (display name, curve symbol, provider). GC/SI/CL/NG = the stored Databento daily curve
# (MAR-256); VIX via cboe. Symbol is the futures root for stored curves, VX_EOD for cboe.
CURVE_SPECS: dict[str, tuple[str, str, str]] = {
    "GC": ("Gold (GC)", "GC", "databento_stored"),
    "SI": ("Silver (SI)", "SI", "databento_stored"),
    "CL": ("WTI Crude (CL)", "CL", "databento_stored"),
    "NG": ("Natural Gas (NG)", "NG", "databento_stored"),
    "VIX": ("VIX (fear gauge)", "VX_EOD", "cboe"),
}

_HISTORY_PREFIX = "term_structure:"
#: Routes that serve a stored, dated curve. Owner decision 2026-11-22 (MAR-256): context only. The
#: MAR-171 point-in-time scorecard measured no edge for the vote, so the verdict never reads these.
CONTEXT_ONLY_PROVIDERS = frozenset({"databento_stored"})
CONTEXT_ONLY_NOTE = ("The stored daily curve is context only. It casts no term_structure vote "
                     "(owner decision 2026-11-22, MAR-256: no edge was measured, MAR-171).")
_STORED_NOTE = ("Stored daily curve, dated by trading_date. It is not live. A new day comes only "
                "from an operator import.")
_TREND_POINTS = 12  # how many recent daily snapshots to attach as the UI trajectory


class CurveUnavailable(RuntimeError):
    """Raised for curves with no configured data source (router → clean note)."""


class UnknownCurve(UserFacingError):
    """The code names no curve in `CURVE_SPECS` — the ONE refusal the router answers with a 404.

    A known curve that is short of data ("fewer than 2 expirations") is a degraded read, not this:
    a 404 there reads as "route not registered" in `deploy/verify.sh` (docs/handoff.md §7 item 18).
    Still a `UserFacingError` (so a `ValueError`), so every existing caller keeps catching it."""


_NO_DATABENTO_VX_NOTE = (
    "VIX curve source is Databento XCBF.PITCH (Settings → Market data), but no DATABENTO_API_KEY "
    "is set — the curve is unavailable rather than served from another source."
)

# `vx_curve_source=none`. This is a DECLARED state, not a failure: the operator has said there is no
# permitted, affordable VX source (docs/openbb-removal.md §E.6c). It must read as a deliberate absence,
# because the alternative a user reaches for is a substitute instrument — spot VIX or an ETF — and §E.6
# forbids that: a curve's content is the relationship BETWEEN expiries, which a single level cannot carry.
_VX_SOURCE_NONE_NOTE = (
    "VIX curve source is set to `none` (Settings → Market data) — the curve is explicitly unavailable. "
    "No other source is substituted, and the regime read casts no VIX-curve vote."
)

# An unrecognised `vx_curve_source`. The note names the offending value AND the accepted ones, because
# the operator's next action is to fix the setting and a reason they cannot act on is half a message.
_VX_SOURCE_INVALID_NOTE = (
    "VIX curve source setting is invalid: {value!r} (Settings → Market data). Expected one of {known}. "
    "No source is read and the regime casts no VIX-curve vote until this is corrected — an unrecognised "
    "value is never resolved to a default, because that would read one source while you configured another."
)


def _spec(key: str) -> tuple[str, str, str]:
    """`CURVE_SPECS[key]` with the VIX source resolved from `vx_curve_source` at call time. The default
    stays the `cboe` route; `databento` is an explicit operator choice (docs/openbb-removal.md §E.6)."""
    name, symbol, provider = CURVE_SPECS[key]
    if key == "VIX":
        symbol, provider = ts.vx_curve_route()
    return name, symbol, provider


def _unavailable_reason(key: str) -> str | None:
    """Why a curve can't be built right now, or None if it can. The stored commodity curves need no
    key: an empty store is a degraded read, not this. VIX on the `databento` source needs a Databento
    key; VIX on `none` is unavailable by the operator's own declaration and is checked FIRST, because
    no key can make it available.

    An INVALID `vx_curve_source` is reported here as its own explicit reason rather than raising into
    a view: the hard rule is that a read degrades with a stated cause and never crashes a surface, and
    a misconfiguration the operator can fix is exactly the kind of cause worth stating. What it must
    never do is quietly resolve to some source — see `ts.VxCurveSourceInvalid`."""
    try:
        _name, _symbol, provider = _spec(key)
    except ts.VxCurveSourceInvalid as exc:
        return _VX_SOURCE_INVALID_NOTE.format(value=exc.value, known=", ".join(ts.VX_SOURCES))
    if provider == "none":
        return _VX_SOURCE_NONE_NOTE
    if provider == "databento":
        from dataservices import databento_reads as databento

        if not databento.enabled():
            return _NO_DATABENTO_VX_NOTE
    return None


def _num(value: Any) -> float | None:
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None


# Memoized so `GET /term-structure/{code}` can charge `provider.heavy` only when a curve is
# re-assembled (brief 09, owner decision 2026-10-14). The memo sits HERE, below every config read:
# its key is the RESOLVED source (`symbol`, `provider`), so a `vx_curve_source` switch or a new key
# from Settings is a different key, never a pinned old answer. `eod`, the TTL of
# `ts.futures_curve` underneath. A failure raises, which is never memoized.
@cached("eod")
def _classify(symbol: str, provider: str, *, is_vix: bool = False, date: str | None = None) -> dict:
    try:
        points_raw = ts.futures_curve(symbol, provider=provider, date=date)
    except ts.StoredCurveUnavailable as exc:
        # The message is built here from the root and the date. The store's own text goes to the log.
        log.info("term_structure: stored curve %s: %s", symbol, exc)
        raise UserFacingError(f"no curve stored for {symbol}"
                              + (f" on or before {date}" if date else "")) from None
    points = [
        {"expiration": str(p.get("expiration"))[:10], "price": _num(p.get("price"))}
        for p in points_raw
        if _num(p.get("price")) is not None
    ]
    points.sort(key=lambda p: p["expiration"])
    if len(points) < 2:
        raise UserFacingError("curve has fewer than 2 expirations")
    first = points_raw[0] if points_raw else {}

    front, back = points[0]["price"], points[-1]["price"]
    spread = round(back - front, 4)
    spread_pct = round((back - front) / front * 100, 2) if front else None
    structure = "contango" if back > front else "backwardation" if back < front else "flat"

    result = {
        "structure": structure,
        "front_expiration": points[0]["expiration"],
        "front_price": front,
        "back_expiration": points[-1]["expiration"],
        "back_price": back,
        "front_back_spread": spread,
        "front_back_spread_pct": spread_pct,
        "num_expirations": len(points),
        "curve": points,
    }
    # The Cboe and databento VX routes state what the numbers ARE (one trading date) and where they came
    # from. A route that carries no such field adds nothing here.
    for field in ("price_basis", "trading_date", "route", "fetched_at"):
        if first.get(field) is not None:
            result[field] = first[field]
    if provider in CONTEXT_ONLY_PROVIDERS:
        result.update(live=False, cadence="daily", context_only=True,
                      note=f"{_STORED_NOTE} {CONTEXT_ONLY_NOTE}")
    if is_vix:
        # VIX is inverted vs commodities: backwardation = front fear bid = stress.
        result["fear_signal"] = "stress / risk-off" if structure == "backwardation" else (
            "calm / risk-on" if structure == "contango" else "neutral")
    return result


def curve(code: str, date: str | None = None) -> dict:
    """Term-structure classification for one curve root (e.g. 'GC', 'VIX').

    Pass `date` (YYYY-MM-DD) for the curve as of a prior session. A stored curve gives the newest
    stored day not after `date`, named in `trading_date`. The verdict calls `vote_curve`, not this.
    """
    key = code.upper()
    if key not in CURVE_SPECS:
        raise UnknownCurve(f"unknown curve '{code}'; known: {', '.join(CURVE_SPECS)}")
    # Reason FIRST: `_unavailable_reason` is the one place that converts an invalid source setting into
    # a stated cause, and `_spec` would raise past it if it ran first.
    reason = _unavailable_reason(key)
    if reason:
        raise CurveUnavailable(reason)
    name, symbol, provider = _spec(key)
    return {"code": key, "name": name, "provider": provider, "as_of": date,
            **_classify(symbol, provider, is_vix=(key == "VIX"), date=date)}


def vote_curve(code: str) -> dict:
    """The curve that the verdict may read: `curve(code)`, but a context-only route raises
    `CurveUnavailable` with `CONTEXT_ONLY_NOTE` before the store is read (owner decision 2026-11-22,
    MAR-256). So the futures brief and the spot-metals section see no curve, as before the stored
    curve was connected, and no vote changes."""
    key = (code or "").upper()
    if key in CURVE_SPECS and not _unavailable_reason(key) and _spec(key)[2] in CONTEXT_ONLY_PROVIDERS:
        raise CurveUnavailable(CONTEXT_ONLY_NOTE)
    return curve(code)


def _records_snapshot(key: str) -> bool:
    """A stored curve keeps its own dated history, so it is never snapshotted under today's date."""
    return _spec(key)[2] not in CONTEXT_ONLY_PROVIDERS


def curve_would_fetch(code: str, date: str | None = None) -> bool:
    """Would `curve(code, date)` assemble a curve now, rather than re-read the `_classify` memo?

    False for an unknown or unavailable curve: `curve` raises before any provider is reached, so
    `GET /term-structure/{code}` charges nothing for it. The arguments mirror `curve`'s own call.
    """
    key = code.upper()
    if key not in CURVE_SPECS or _unavailable_reason(key):
        return False
    _name, symbol, provider = _spec(key)
    return store.will_compute(_classify, symbol, provider, is_vix=(key == "VIX"), date=date)


def routes() -> str:
    """Every curve's source as resolved right now: its unavailable reason, or `provider:symbol`.

    The memo key of the curve boards (`dashboard_for`, `analysis.term_structure_signal_for`). A
    Settings change to `vx_curve_source` or a provider key changes this string, so the next read is a
    fresh memo rather than the previous configuration's answer pinned for a day (brief 09 review).
    """
    out = {}
    for key in CURVE_SPECS:
        reason = _unavailable_reason(key)
        if reason:
            out[key] = reason
        else:
            _name, symbol, provider = _spec(key)
            out[key] = f"{provider}:{symbol}"
    return "; ".join(f"{k}={v}" for k, v in out.items())


def _point(cls: dict) -> dict:
    """The compact daily point stored from a classified curve (for the history seed)."""
    return {"structure": cls.get("structure"),
            "front_price": cls.get("front_price"),
            "back_price": cls.get("back_price"),
            "spread_pct": cls.get("front_back_spread_pct")}


def snapshot(code: str) -> dict:
    """Record today's classified curve for `code` into the history series (idempotent per
    UTC day). Skips unavailable curves. Returns `{recorded, point|reason}`."""
    key = (code or "").strip().upper()
    if key not in CURVE_SPECS:
        return {"recorded": False, "reason": f"unknown curve '{code}'"}
    if _unavailable_reason(key):
        return {"recorded": False, "reason": "curve unavailable"}
    if not _records_snapshot(key):
        return {"recorded": False, "reason": "stored curve: its history is the store itself"}
    try:
        cls = curve(key)
    except Exception as exc:  # noqa: BLE001 — a snapshot must never sink the caller
        return {"recorded": False, "reason": degrade.reason(exc)}
    recorded = db.record_snapshot_daily(_HISTORY_PREFIX + key, _point(cls))
    return {"recorded": recorded, "code": key, "point": _point(cls)}


def snapshot_all() -> dict:
    """Snapshot every available curve once a day — the pre-cache warmer entry point.
    Fault-tolerant; no-op for curves whose source isn't configured."""
    out: dict[str, dict] = {}
    for key in CURVE_SPECS:
        if _unavailable_reason(key) or not _records_snapshot(key):
            continue
        out[key] = snapshot(key)
    return out


def history(code: str, limit: int = 365) -> dict:
    """Ascending contango/backwardation trajectory for `code` — the accrued daily snapshots."""
    key = (code or "").strip().upper()
    if key not in CURVE_SPECS:
        return {"ok": False, "reason": f"unknown curve '{code}'"}
    rows = db.history(_HISTORY_PREFIX + key, limit=limit)
    series = [{"date": str(r["ts"])[:10], **(r["value"] or {})} for r in reversed(rows)]
    return {"ok": True, "code": key, "n": len(series), "series": series,
            "disclaimer": "Forward-accruing curve snapshots — a record of past structure "
                          "reads, not a forecast."}


def _trend(code: str) -> list[dict]:
    """The last few daily snapshots as a compact UI trajectory (cheap SQLite read)."""
    rows = db.history(_HISTORY_PREFIX + code, limit=_TREND_POINTS)
    return [{"date": str(r["ts"])[:10],
             "spread_pct": (r["value"] or {}).get("spread_pct"),
             "structure": (r["value"] or {}).get("structure")}
            for r in reversed(rows)]


def _some_curve_failed(cards: dict) -> bool:
    """A failed curve card pins the dashboard for minutes, not a day. An `unavailable` card (no data
    source configured) is `ok: True` and does not count: it cannot recover by retrying."""
    return any(not (c or {}).get("ok") for c in cards.values())


def every_curve_failed(cards: dict) -> bool:
    """No card carries a curve (each failed or is `unavailable`): a metered caller is refunded
    (`app.quota.metered_call`'s `_failed`)."""
    return bool(cards) and not any((c or {}).get("ok") and not (c or {}).get("unavailable")
                                   for c in cards.values())


def dashboard() -> dict:
    """Term structure across all tracked curves, under the curve routes configured right now."""
    return dashboard_for(routes())


# Memoized so `GET /term-structure` can charge `provider.heavy` only when it recomputes (brief 09,
# owner decision 2026-10-14). `eod`, the TTL of the curves it shows; the daily snapshot it records
# is idempotent per UTC day. `route_key` is the memo key only (see `routes()`).
@cached("eod", cache_empty_for=EMPTY_TTL_SECONDS, empty_when=_some_curve_failed)
def dashboard_for(route_key: str) -> dict:
    """Term structure across all tracked curves; fault-tolerant.

    Each available curve is snapshotted (idempotent per day, so viewing the tab also
    accrues history) and carries a compact `trend` of recent snapshots. Curves with no
    configured data source return a calm `unavailable` note rather than an error.
    """
    out: dict[str, dict] = {}
    for key, (name, _symbol, _provider) in CURVE_SPECS.items():
        reason = _unavailable_reason(key)
        if reason:
            out[key] = {"ok": True, "unavailable": True, "code": key,
                        "name": name, "note": reason}
            continue
        try:
            card = {"ok": True, **curve(key)}
            # Accrue + attach the trajectory (best-effort — never sink the card).
            try:
                if _records_snapshot(key):
                    db.record_snapshot_daily(_HISTORY_PREFIX + key, _point(card))
                    card["trend"] = _trend(key)
            except Exception:  # noqa: BLE001
                log.debug("term_structure: trend/snapshot skipped for %s", key)
            out[key] = card
        except Exception as exc:  # noqa: BLE001 — one curve must not sink the view
            out[key] = {"ok": False, "code": key, "name": name,
                        "error": degrade.reason(exc)}
    return out
