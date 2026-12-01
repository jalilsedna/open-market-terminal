"""What the Alpaca paper key is ENTITLED to — one bounded read per capability (owner, 2026-10-28).

    python -m providers.alpaca.probe

BOX-ONLY (a keyless sandbox answers "not set" for every row — the harness, not a finding). Read-only:
GETs on the market-data host, at most one request per row, no order, no account mutation. Prints, per
capability, the HTTP outcome, how many rows came back, the newest timestamp and which FIELDS were present
— never a price, a headline, an account number or a key. Each row says which terminal gap it would fill
(`docs/openbb-removal.md` § R6) so the owner can see what is buildable on this plan before it is built.
"""

from __future__ import annotations

import sys
from datetime import UTC, datetime, timedelta

from providers.alpaca import marketdata as md

#: The USD coins the Coinbase Pro venue lacks (`docs/defects.md` §7 item 55). Kraken US is a
#: DIFFERENT venue: this only measures availability; using it is the owner's venue decision.
#: ETH, XRP and LTC were removed (owner decision 2026-11-16, MAR-216).
_MISSING_COINS = ("ADA/USD", "LINK/USD", "DOT/USD", "AVAX/USD", "BNB/USD")


def _probes(now: datetime) -> list[tuple[str, str, str, dict]]:
    """(capability, gap it fills, path, params). Built, not run — the test reads this list offline."""
    hist_end = (now - timedelta(minutes=20)).strftime("%Y-%m-%dT%H:%M:%SZ")   # outside Basic's 15-min SIP lock
    hist_start = (now - timedelta(days=5)).strftime("%Y-%m-%d")
    return [
        ("stock daily bars (IEX)", "equity daily cross-check", "/v2/stocks/bars",
         {"symbols": "SPY", "timeframe": "1Day", "limit": 5, "feed": "iex"}),
        ("stock 15-min bars (SIP, older than 15 min)", "equity intraday — ORB / VWAP-trend / opening range",
         "/v2/stocks/bars", {"symbols": "SPY", "timeframe": "15Min", "start": hist_start, "end": hist_end,
                             "limit": 50, "feed": "sip"}),
        ("stock latest quote (IEX)", "latest equity quote — entry plan, entry monitor", "/v2/stocks/quotes/latest",
         {"symbols": "SPY", "feed": "iex"}),
        ("news", "world + company news, news pulse", "/v1beta1/news", {"symbols": "AAPL", "limit": 5}),
        ("screener most-actives", "Movers, hit-list feed, ORB scan universe",
         "/v1beta1/screener/stocks/most-actives", {"top": 10}),
        ("screener movers", "Movers (gainers/losers)", "/v1beta1/screener/stocks/movers", {"top": 10}),
        ("crypto daily bars — Alpaca US", "crypto (a new venue)", "/v1beta3/crypto/us/bars",
         {"symbols": "BTC/USD", "timeframe": "1Day", "limit": 3}),
        ("crypto daily bars — Kraken US", "the 8 coins Coinbase Pro lacks (venue decision)",
         "/v1beta3/crypto/us-1/bars", {"symbols": ",".join(_MISSING_COINS), "timeframe": "1Day", "limit": 1}),
        ("crypto order book — Alpaca US", "crypto depth in USD", "/v1beta3/crypto/us/latest/orderbooks",
         {"symbols": "BTC/USD"}),
        ("options snapshots (indicative)", "options chain / IV / GEX", "/v1beta1/options/snapshots/SPY",
         {"feed": "indicative", "limit": 5}),
    ]


#: The container keys the probed endpoints answer with. A 200 carrying none of them is an unexpected
#: shape — reported as a FAILURE, never as an empty answer.
_CONTAINERS = ("bars", "quotes", "orderbooks", "snapshots", "news", "most_actives", "gainers", "losers")


def _shape(body: dict) -> tuple[int, str | None, list[str]] | None:
    """(rows, newest timestamp, field names) of any of the answer shapes above, or None when the answer
    carries none of them — content never leaves."""
    if not any(k in body for k in _CONTAINERS):
        return None
    rows: list[dict] = []
    for key in ("bars", "quotes", "orderbooks", "snapshots"):
        v = body.get(key)
        if isinstance(v, dict):
            for item in v.values():
                rows.extend(item if isinstance(item, list) else [item])
    for key in ("news", "most_actives", "gainers", "losers"):
        if isinstance(body.get(key), list):
            rows.extend(body[key])
    rows = [r for r in rows if isinstance(r, dict)]
    stamps = [str(r.get(k)) for r in rows for k in ("t", "created_at", "timestamp") if r.get(k)]
    fields = sorted({k for r in rows for k in r})
    return len(rows), (max(stamps) if stamps else body.get("last_updated")), fields[:12]


def _symbols_served(body: dict) -> list[str]:
    bars = body.get("bars")
    return sorted(s for s, v in bars.items() if v) if isinstance(bars, dict) else []


def main() -> int:
    if not md.configured():
        print("ALPACA_API_KEY / ALPACA_API_SECRET (the paper pair) not set — nothing to probe.")
        return 1
    if not md.paper_key():
        print("The configured Alpaca key is not a paper key (PK…) — market data never sends a live key.")
        return 1
    now = datetime.now(UTC)
    print(f"=== Alpaca market-data entitlement, {now:%Y-%m-%d %H:%M}Z, host {md.DATA_BASE} ===")
    ok = empty = failed = 0
    for capability, gap, path, params in _probes(now):
        body: dict = {}
        try:
            body = md.get(path, params)
            shape, why = _shape(body), "unexpected answer shape"
        except md.AlpacaDataError as exc:
            shape, why = None, str(exc)
        if shape is None:
            failed += 1
            print(f"[ FAIL] {capability:<44} {why}\n         would fill: {gap}")
            continue
        n, newest, fields = shape
        ok, empty = ok + bool(n), empty + (not n)
        extra = f" · served {_symbols_served(body)} of {len(_MISSING_COINS)}" if "us-1" in path else ""
        print(f"[{'  ok ' if n else ' EMPTY'}] {capability:<44} rows={n} newest={newest}{extra}\n"
              f"         fields={fields}\n         would fill: {gap}")
    print(f"\n{ok} ok · {empty} empty · {failed} failed. Run it during US market hours: outside them the stock"
          " intraday windows can be legitimately empty.")
    print("Documented by Alpaca, measured here: `ok` means THIS key got rows from THIS endpoint now — not that"
          " the data is suitable for a verdict (each capability gets its own acceptance).")
    return 2 if failed else (3 if empty else 0)


if __name__ == "__main__":
    sys.exit(main())
