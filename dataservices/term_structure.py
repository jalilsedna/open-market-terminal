"""Cboe (+ optional Databento) data functions for V5 — Futures Term Structure.

Commodity curves (GC/SI/CL/NG) read the stored Databento daily curve (``databento_stored``, MAR-256).
VIX reads Cboe's 4 PM ET levels directly (``providers/cboe/vx.py``, brief 76
R-Q2 — the endpoints and field the OpenBB route it replaced read; the route key stays ``VX_EOD``).
"""

from __future__ import annotations

from cache.store import cached
from circuit import guarded
from dataservices.fetch import with_timeout
from providers.cboe import vx as cboe_vx

# Wall-clock bound for the cboe curve fetch (VIX). This read sits on the verdict
# HOT PATH (analysis.regime → term_structure.curve("VIX")), so a slow/wedged provider must
# degrade fast — regime just drops the VIX signal — not hang toward the 45s default and
# stall the sweep. The owned adapter's reads took 0.9–1.5 s, current and dated (measured
# 2026-10-28); this caps the degraded case well under that default.
_CBOE_FETCH_TIMEOUT = 15.0


class CurveSourceDisabled(RuntimeError):
    """The configured source for this curve is `none` — deliberately unavailable, never substituted."""


#: The only values `vx_curve_source` may hold. `cboe` is the default and stays the default: an UNSET
#: or empty setting is not an error, it is the untouched default (docs/openbb-removal.md §E.6c).
VX_SOURCES: tuple[str, ...] = ("cboe", "databento", "none")


class VxCurveSourceInvalid(ValueError):
    """`vx_curve_source` holds a value that is not one of the three known sources.

    🔴 **An unrecognised value is a CONFIGURATION ERROR, never a fallback.** An earlier version of this
    function silently read `cboe` for anything it did not recognise, which is the worst of the three
    possible behaviours: a typo in Settings would leave the operator believing one source was
    configured while another was being read, and no surface would say so. Falling back to the DEFAULT
    is wrong in the other direction now that `none` exists — `nome` would keep casting a VIX vote the
    operator meant to stop. So the value is either recognised, or it is an error that names itself
    wherever the curve is read.
    """

    def __init__(self, value: str) -> None:
        self.value = value
        super().__init__(f"unknown vx_curve_source {value!r}; expected one of {', '.join(VX_SOURCES)}")


def vx_curve_route() -> tuple[str, str]:
    """(symbol, provider) the VIX curve is read from, per the `vx_curve_source` setting, resolved at call time.

    The one place that setting is interpreted — the service and the capability probe both call it, so the
    probe measures the route the product is configured to read. Three recognised values: `databento`,
    `none`, and `cboe` — which an UNSET or empty setting also means, because leaving the setting alone
    is not a choice to be second-guessed. **Anything else raises `VxCurveSourceInvalid`**: an
    unrecognised value is a configuration error, never a silent fallback to any source
    (docs/openbb-removal.md §E.6, §E.6c).

    `none` is the third, explicit answer: no source is read at all and the curve is UNAVAILABLE with a
    stated reason (§E.6c). It exists because "we have no permitted, affordable VX source" had no way to
    be said except by editing code — and an unsayable state gets approximated by a substitute, which is
    exactly what §E.6 forbids."""
    from config import get_settings  # noqa: PLC0415

    raw = getattr(get_settings(), "vx_curve_source", "cboe")
    # Normalise BEFORE the emptiness test: `"   "` is truthy, so `raw or "cboe"` would keep it and a
    # whitespace-only setting would raise instead of meaning "untouched". And `None` is spelled out
    # rather than passed to `str()`, because `str(None)` is the literal `"none"` — which would select
    # the DISABLE source from an absent setting, the exact silent substitution this function forbids.
    source = ("" if raw is None else str(raw)).strip().lower() or "cboe"
    if source == "databento":
        return "VX", "databento"
    if source == "none":
        return "VX", "none"
    if source != "cboe":
        raise VxCurveSourceInvalid(str(raw)[:40])
    return "VX_EOD", "cboe"


class StoredCurveUnavailable(RuntimeError):
    """The stored daily curve has no day for this root. The message is built here from the root, the
    date and an error type name only. An empty store is an expected state and not a provider fault, so
    it does not count toward the breaker. A later import is then read at once."""

    counts_toward_breaker = False


#: The label of the stored daily curve (MAR-256). It is a daily close, never a live price.
STORED_PRICE_BASIS = "daily close of the last trade (Databento GLBX.MDP3 ohlcv-1d)"
STORED_ROUTE = "stored daily curve (futures_curve_daily)"


def stored_curve(root: str, date: str | None = None) -> list[dict]:
    """The per-expiry points of `root` from the stored Databento daily curve (MAR-256, owner decision
    2026-11-22: context only, no vote). The newest stored day, or the newest day not after `date`.

    Each point carries the curve day as `trading_date`. Nothing refreshes the store on a timer: a new day
    comes only from an operator import (`scripts/databento_futures_import.py`). So the date tells how old
    the curve is. Raises `StoredCurveUnavailable` when no day is stored."""
    from dataservices import databento_futures as dbf

    got = dbf.read_curve_day(root, date)
    if not got.get("ok"):
        raise StoredCurveUnavailable(got.get("reason") or f"no curve stored for {root}")
    return [{"expiration": r["expiry"], "price": r["close"], "contract": r["contract"],
             "price_basis": STORED_PRICE_BASIS, "trading_date": got["day"], "route": STORED_ROUTE}
            for r in got["rows"]]


@cached("eod")
@guarded()
def futures_curve(symbol: str, *, provider: str, date: str | None = None) -> list[dict]:
    """Forward price curve across expirations for a futures root.

    VIX: Cboe's 4 PM ET levels (``VX_EOD``), or Databento's CFE settlements. GC/SI/CL/NG
    (``databento_stored``): the stored Databento daily curve (MAR-256). For a prior session, pass
    ``date`` (YYYY-MM-DD). The cboe, databento and databento_stored routes take it.
    """
    if provider == "cboe":
        # Raises `cboe_vx.CboeVxUnavailable` with a typed `kind`; there is no fallback to another source.
        if date:
            from datetime import date as _date

            return with_timeout(cboe_vx.curve_on, _date.fromisoformat(date), label="cboe.vx",
                                timeout=_CBOE_FETCH_TIMEOUT)
        return with_timeout(cboe_vx.current_curve, label="cboe.vx", timeout=_CBOE_FETCH_TIMEOUT)

    if provider == "databento":
        # VX only: CFE daily settlements from Databento XCBF.PITCH (providers/databento/vx_curve.py). Raises
        # `vx_curve.VxCurveUnavailable` with a typed `kind`; there is no fallback to another source.
        from datetime import date as _date

        from providers.databento import vx_curve
        built = vx_curve.fetch(_date.fromisoformat(date) if date else None)
        return [{**p, "price_basis": built["price_basis"], "route": built["route"],
                 "fetched_at": built["fetched_at"]} for p in built["points"]]

    if provider == "databento_stored":
        return stored_curve(symbol, date)

    if provider == "none":
        # `vx_curve_source=none` — the operator has declared the VIX curve unavailable. The service
        # refuses BEFORE reaching here (`services/term_structure._unavailable_reason`); this is the
        # backstop for a direct caller, and it must never fall through to another source.
        raise CurveSourceDisabled(
            "VIX curve source is set to `none` — the curve is explicitly unavailable and no other "
            "source is substituted (docs/openbb-removal.md §E.6c)."
        )

    raise ValueError(f"unsupported term-structure provider {provider!r}")
