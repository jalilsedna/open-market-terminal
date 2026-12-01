"""The US equity/ETF symbol catalog (Registry autocomplete) — the data service in front of the Alpaca
asset catalog (`providers/alpaca/catalog.py`, brief 76 R5).

The adapter fetches and maps Alpaca's `/v2/assets`; this module owns what a data service owns (brief 76
R-Q1): the cache (`@cached("reference")`, the TTL category it always had — moved here unchanged from the
adapter, so its namespace is `dataservices.symbol_catalog._us_equity_catalog.*` and the first search
after the deploy refetches), the in-memory filter and ranking, and the credential probe `/doctor` shows.
Services and the operator's `scripts/probe_alpaca.py` call this module, never the adapter.
"""

from __future__ import annotations

from cache.store import cached
from providers.alpaca import catalog

#: The adapter's errors, the same class objects (a caller's `except` keeps matching).
AlpacaDisabled = catalog.AlpacaDisabled
AlpacaError = catalog.AlpacaError


def api_base() -> str:
    """The resolved Alpaca host the catalog is read from (the adapter's own resolution)."""
    return catalog.api_base()


@cached("reference")
def _us_equity_catalog(*, status: str = "active") -> list[dict]:
    """The full US equity catalog, cached for the `reference` TTL. The adapter raises on an empty or
    unexpected payload, so a failure is never memoized as `[]`."""
    return catalog.fetch_us_equity_catalog(status=status)


def probe() -> dict:
    """One-call credential check for `/doctor` and `scripts/probe_alpaca`: `{ok, detail}`.

    Exists because `Settings.alpaca_enabled` only sees that two strings are
    non-empty — a *rejected* key was indistinguishable from a working one on
    every surface, so the Registry silently served 31 curated symbols while
    claiming `provider: alpaca+catalog`.

    Uses `/v2/clock` (a few bytes, same auth, same host) rather than the ~35k-row
    asset catalog, so `/doctor` never pays for the full pull. Catalog state is
    reported from the cache when it happens to be warm — never fetched here.
    """
    if not catalog.enabled():
        return {"ok": False, "detail": "ALPACA_API_KEY / ALPACA_API_SECRET not set"}
    try:
        clock = catalog.clock()
    except Exception as exc:  # noqa: BLE001 — a probe reports the failure, never raises
        return {"ok": False, "detail": f"{exc}"[:200]}
    from cache.store import will_compute

    where = f"{catalog.api_base()} · market {'open' if clock.get('is_open') else 'closed'}"
    # Mirror `list_assets`' call shape exactly — a mismatched key would read as cold
    # and re-fetch 35k rows from inside a diagnostic.
    if will_compute(_us_equity_catalog, status="active"):
        return {"ok": True, "detail": f"{where} · catalog not yet fetched"}
    return {"ok": True, "detail": f"{where} · catalog {len(_us_equity_catalog(status='active'))} assets"}


def _rank(symbol: str, q: str) -> tuple[int, str]:
    """Autocomplete order: exact ticker, then ticker prefix, then anywhere in the
    ticker, then name-only matches. Catalog order is Alpaca's, which is arbitrary —
    ranking is what puts the symbol you typed at the top instead of wherever it
    happened to sit among the leveraged ETFs named after it."""
    s = symbol.upper()
    if s == q:
        return (0, s)
    if s.startswith(q):
        return (1, s)
    if q in s:
        return (2, s)
    return (3, s)


def list_assets(
    *,
    status: str = "active",
    asset_class: str | None = None,
    search: str | None = None,
    limit: int = 50,
    terminal_asset: str | None = None,
) -> list[dict]:
    """List tradable US equities/ETFs from Alpaca's asset catalog.

    `search`: case-insensitive substring filter on symbol or name.
    `terminal_asset`: keep only 'equity' / 'etf' / 'crypto'.

    🔴 **`terminal_asset` filters BEFORE `limit`, and that ordering is the point.**
    The caller used to truncate to `limit` and filter afterwards, so a request for
    8 equities spent its budget on rows that were then discarded: box-measured
    2026-08-16, `equity 'AAP'` returned **2 of 8** — and dropped `AAP` (Advance
    Auto Parts) entirely — because six AAPL-derivative ETFs matched first. A limit
    applied on the wrong side of a filter is a silently short result, not a
    performance detail.
    """
    if asset_class and asset_class != "us_equity":
        return []
    rows = _us_equity_catalog(status=status)
    q = (search or "").strip().upper()
    matches: list[dict] = []
    for row in rows:
        if terminal_asset and row["terminal_asset"] != terminal_asset:
            continue
        if q and q not in row["symbol"].upper() and q not in row["name"].upper():
            continue
        matches.append(row)
        # With no query there is nothing to rank on, so stop early rather than
        # sort the whole ~35k-row catalog to take the first N of it.
        if not q and len(matches) >= limit:
            break
    if q:
        matches.sort(key=lambda r: _rank(r["symbol"], q))
    return matches[:limit]
