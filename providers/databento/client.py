"""Databento provider client — read-only order-flow data (Phase 1).

The single integration point for Databento: historical **trades** (price · size ·
aggressor side) for CME Globex futures order flow — including the FX futures
(6E EUR, 6B GBP, 6J JPY, 6A AUD, 6C CAD, 6S CHF) — and US equities. These feed the
pure `orderflow/` compute (CVD, volume profile, footprint).

Lazy import + degrades cleanly without the key or the `databento` package (mirrors
the other adapters in `providers/`). Read-only data data only — no order/execution surface.
"""

from __future__ import annotations

import re
from datetime import date as _date

from config import get_settings

# CME Globex MDP 3.0 = the futures order-flow dataset; DBEQ.BASIC = a free US-equities
# consolidated dataset (good enough for trades/CVD on stocks without a paid plan).
_FUTURES_DATASET = "GLBX.MDP3"
_EQUITY_DATASET = "DBEQ.BASIC"

# Databento 422s when the request runs past available data — two shapes, both meaning
# "cap `end` to X and retry":
#   • `dataset_unavailable_range` (non-realtime license embargo):
#       "...Try again with an end time before 2026-06-22T21:20"
#   • `data_end_after_available_end` (asking past the latest data, e.g. intraday today):
#       "...has data available up to '2026-06-23 05:30:00+00:00'. The `end` in the query..."
# We parse whichever timestamp it reports and retry once with `end` capped to it.
_CAP_END_RES = (
    re.compile(r"end time before\s+([0-9T:\-]+)"),
    re.compile(r"available up to '([^']+)'"),
)


#: Databento sells CREDITS — every pull costs money, so a read through this provider is worth
#: metering per call. Part of the provider contract (`enabled()`/`trades()`), because whether a
#: pull costs anything is a fact about the PROVIDER and belongs beside it, not in a router.
PROVIDER_NAME = "databento"
PER_PULL_BILLED = True


def enabled() -> bool:
    """Whether a Databento key is configured."""
    return bool(get_settings().databento_api_key)


# --- L7 credit guard: cap daily pulls + optional symbol allowlist ----------------
_pull_counts: dict[str, int] = {}  # {YYYY-MM-DD: pulls today} — in-process counter


class CreditGuardError(RuntimeError):
    """Raised when a Databento fetch would breach the configured credit guard."""


def _root(dbsym: str) -> str:
    """Root/ticker for guard checks: '6E.c.0' → '6E', 'AAPL' → 'AAPL'."""
    return (dbsym or "").split(".")[0].upper()


def _guard(dbsym: str) -> None:
    """Enforce the credit guard before a billable fetch: deny symbols outside an
    allowlist (when set) and stop once the per-day pull cap is hit. Both are no-ops
    when unset (allowlist empty, cap 0). Counts one pull per allowed fetch."""
    s = get_settings()
    allow = (getattr(s, "databento_symbol_allowlist", None) or "").strip()
    if allow:
        allowed = {a.strip().upper() for a in allow.split(",") if a.strip()}
        if _root(dbsym) not in allowed:
            raise CreditGuardError(
                f"credit guard: {_root(dbsym)} not in the Databento symbol allowlist "
                f"({', '.join(sorted(allowed))}). Add it in Settings → Order flow.")
    try:
        cap = int(getattr(s, "databento_max_pulls_per_day", 0) or 0)
    except (TypeError, ValueError):
        cap = 0
    if cap > 0:
        today = _date.today().isoformat()
        used = _pull_counts.get(today, 0)
        if used >= cap:
            raise CreditGuardError(
                f"credit guard: daily Databento pull limit reached ({used}/{cap}). "
                f"Raise the cap in Settings → Order flow, or wait until tomorrow.")
        _pull_counts[today] = used + 1


def credit_guard(dbsym: str) -> None:
    """The credit guard every billable fetch here runs (`_guard`), public for the operator's VX preflight
    (`scripts/vx_databento_preflight.py`), which counts its pulls exactly as the product counts them.
    Raises `CreditGuardError`; counts one pull per allowed call."""
    _guard(dbsym)


def _get_range(client, **kw):
    """`client.timeseries.get_range(**kw)`, but if the request range runs past what the
    license allows (`dataset_unavailable_range`), retry once with `end` capped to the
    latest available time the error reports — so we return the *available* data instead
    of failing outright. Any other error propagates for the caller to degrade."""
    try:
        return client.timeseries.get_range(**kw)
    except Exception as exc:  # noqa: BLE001 — inspect the message, re-raise if not ours
        msg = str(exc)
        capped = next((m.group(1) for r in _CAP_END_RES if (m := r.search(msg))), None)
        if capped and kw.get("end"):
            # Databento reports the cap as `YYYY-MM-DD HH:MM:SS+00:00` (space-separated),
            # but get_range only accepts ISO8601 with a `T` separator — normalize before
            # the retry, else it 422s `data_invalid_datetime_string` on the space.
            capped = capped.strip().replace(" ", "T", 1)
            return client.timeseries.get_range(**{**kw, "end": capped})
        raise


def _resolve(symbol: str, asset: str | None) -> tuple[str, str, str]:
    """(databento_symbol, dataset, stype_in) for a terminal symbol/asset.

    Futures roots map to the **continuous front month** (`6E.c.0`) on GLBX.MDP3;
    equities use the raw ticker on the consolidated equities dataset."""
    sym = (symbol or "").strip().upper().replace("=F", "")
    if (asset or "").lower() == "futures":
        return f"{sym}.c.0", _FUTURES_DATASET, "continuous"
    return sym, _EQUITY_DATASET, "raw_symbol"


def trades(
    symbol: str,
    asset: str | None = None,
    *,
    day: str | None = None,
    start: str | None = None,
    end: str | None = None,
    limit: int = 200_000,
) -> list[dict]:
    """Historical trade prints for one symbol, normalized to
    `{ts (epoch s), price, size, side}` for `orderflow/`. Pass `day` (YYYY-MM-DD) for
    a full session, or an explicit `start`/`end`. Raises if the key/package is absent
    or the fetch fails — callers degrade."""
    if not enabled():
        raise RuntimeError("Databento not configured — set DATABENTO_API_KEY in Settings")

    import databento as db  # noqa: PLC0415 — lazy: keep the app importable without the package

    dbsym, dataset, stype = _resolve(symbol, asset)
    if day:
        start, end = f"{day}T00:00:00", f"{day}T23:59:59"
    if not start:
        raise ValueError("provide `day` or `start`")
    _guard(dbsym)

    client = db.Historical(get_settings().databento_api_key)
    store = _get_range(
        client, dataset=dataset, symbols=[dbsym], schema="trades",
        stype_in=stype, start=start, end=end, limit=limit,
    )
    df = store.to_df()  # price already scaled to float; index = ts_event (datetime)
    if df is None or df.empty:
        return []
    ts = (df.index.astype("int64") // 1_000_000_000).tolist()  # ns → epoch s
    prices = df["price"].astype(float).tolist()
    sizes = df["size"].astype(float).tolist()
    sides = df["side"].astype(str).tolist() if "side" in df.columns else ["N"] * len(prices)
    return [
        {"ts": t, "price": p, "size": s, "side": sd}
        for t, p, s, sd in zip(ts, prices, sizes, sides, strict=False)
    ]


def daily_bars(
    symbol: str,
    asset: str | None = None,
    *,
    start: str,
    end: str | None = None,
    limit: int = 5_000,
) -> list[dict]:
    """Daily OHLCV bars (`ohlcv-1d` schema) for one symbol, normalized to
    `{date (YYYY-MM-DD), open, high, low, close, volume}` ascending. Real futures
    prices (e.g. NQ continuous ≈ 24,000) — used where a cash-index/ETF-proxy
    path is unavailable or wrong-scale (notably NQ → QQQ). Low credit cost
    (one bar/day). Raises if the key/package is absent or the fetch fails — callers degrade."""
    if not enabled():
        raise RuntimeError("Databento not configured — set DATABENTO_API_KEY in Settings")

    import databento as db  # noqa: PLC0415 — lazy: keep the app importable without the package

    dbsym, dataset, stype = _resolve(symbol, asset)
    _guard(dbsym)
    client = db.Historical(get_settings().databento_api_key)
    store = _get_range(
        client, dataset=dataset, symbols=[dbsym], schema="ohlcv-1d",
        stype_in=stype, start=start, end=end, limit=limit,
    )
    df = store.to_df()  # OHLCV already scaled to float; index = ts_event (datetime)
    if df is None or df.empty:
        return []
    dates = [str(d)[:10] for d in df.index]
    out: list[dict] = []
    for i, d in enumerate(dates):
        row = df.iloc[i]
        out.append({
            "date": d,
            "open": float(row["open"]), "high": float(row["high"]),
            "low": float(row["low"]), "close": float(row["close"]),
            "volume": float(row["volume"]) if "volume" in df.columns else None,
        })
    out.sort(key=lambda r: r["date"])
    return out


def depth(
    symbol: str,
    asset: str | None = None,
    *,
    start: str,
    end: str,
    limit: int = 400_000,
    levels: int = 10,
    sample_seconds: int = 30,
) -> list[dict]:
    """**MBP-10** order-book snapshots (10-level resting bid/ask depth) for one symbol
    over a [start, end) window, normalized to `{ts, bids:[{price,size}], asks:[...]}`
    for the depth heatmap. MBP-10 is high-volume, so we **downsample** to the last book
    update per `sample_seconds` *before* parsing (keeps it credit/CPU-bounded). Raises if
    the key/package is absent or the fetch fails — callers degrade."""
    if not enabled():
        raise RuntimeError("Databento not configured — set DATABENTO_API_KEY in Settings")
    if not start or not end:
        raise ValueError("provide start and end")

    import databento as db  # noqa: PLC0415 — lazy: keep the app importable without the package
    import pandas as pd  # noqa: PLC0415

    dbsym, dataset, stype = _resolve(symbol, asset)
    _guard(dbsym)
    client = db.Historical(get_settings().databento_api_key)
    store = _get_range(
        client, dataset=dataset, symbols=[dbsym], schema="mbp-10",
        stype_in=stype, start=start, end=end, limit=limit,
    )
    df = store.to_df()
    if df is None or df.empty:
        return []

    secs = df.index.astype("int64") // 1_000_000_000           # ns → epoch s
    if sample_seconds and sample_seconds > 0:                    # thin to last-per-bucket
        bucket = secs // sample_seconds
        keep = ~pd.Series(bucket.to_numpy()).duplicated(keep="last").to_numpy()
        df, secs = df.iloc[keep], secs[keep]
    ts = secs.tolist()

    def _col(name: str):
        return df[name].astype(float).to_numpy() if name in df.columns else None

    bid_px = [_col(f"bid_px_{n:02d}") for n in range(levels)]
    bid_sz = [_col(f"bid_sz_{n:02d}") for n in range(levels)]
    ask_px = [_col(f"ask_px_{n:02d}") for n in range(levels)]
    ask_sz = [_col(f"ask_sz_{n:02d}") for n in range(levels)]

    out: list[dict] = []
    for i, t in enumerate(ts):
        bids, asks = [], []
        for n in range(levels):
            if bid_px[n] is not None and bid_sz[n] is not None:
                p, s = bid_px[n][i], bid_sz[n][i]
                if p == p and s and s > 0:                      # p==p drops NaN
                    bids.append({"price": float(p), "size": float(s)})
            if ask_px[n] is not None and ask_sz[n] is not None:
                p, s = ask_px[n][i], ask_sz[n][i]
                if p == p and s and s > 0:
                    asks.append({"price": float(p), "size": float(s)})
        if bids or asks:
            out.append({"ts": int(t), "bids": bids, "asks": asks})
    return out
