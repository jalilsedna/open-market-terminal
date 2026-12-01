"""The US stock screener: the data service in front of Alpaca's screener endpoints (MAR-214).

It is the source of the whole-market movers (`services/movers.py`).
The adapter is `providers/alpaca/marketdata.py`. This module owns the cache and the shape check.

Vendor facts, quoted from Alpaca's reference (docs.alpaca.markets/reference/movers-1 and mostactives-1,
read 2026-11-23):
  * movers: "Returns the top market movers (gainers and losers) based on real time SIP data." Each row
    has `symbol`, `percent_change`, `change` and `price`. `top` is 1 to 50.
  * "For stocks, the endpoint resets at market open. Until then, it shows the previous market day's movers."
  * "The data is split-adjusted. Only tradable symbols in exchanges are included."
  * most-actives: rows have `symbol`, `volume` ("Cumulative volume for the current trading day") and
    `trade_count`. `top` is 1 to 100. Neither row carries the other's fields.
Measured on the box 2026-11-23: movers answered HTTP 200 with `gainers`, `last_updated`, `losers` and
`market_type`. The row fields and most-actives were not measured.
"""
from __future__ import annotations

from cache.store import cached
from providers.alpaca import marketdata

#: The adapter's error, the same class object (a caller's `except` keeps matching).
AlpacaDataError = marketdata.AlpacaDataError

PROVIDER = "alpaca"


def configured() -> bool:
    """Whether the Alpaca paper key pair is set. It does not prove that the key works."""
    return marketdata.configured()


def _number(v: object) -> bool:
    try:
        f = float(v)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return False
    return f == f and f not in (float("inf"), float("-inf"))


def _rows(body: dict, key: str, numeric: tuple[str, ...]) -> tuple[list[dict], int]:
    """The readable rows of one list, and the number of rows the vendor served.

    A readable row has a text `symbol` and a finite number in each `numeric` field. The row fields were
    not measured on the box. So when the vendor serves rows and none is readable, this raises: an
    unreadable answer must not look like an empty screen. An empty vendor list stays empty."""
    rows = body.get(key)
    if not isinstance(rows, list):
        raise AlpacaDataError(f"Alpaca screener answer has no `{key}` list", status=200)
    good = [r for r in rows if isinstance(r, dict) and isinstance(r.get("symbol"), str)
            and all(_number(r.get(f)) for f in numeric)]
    if rows and not good:
        raise AlpacaDataError(f"Alpaca screener `{key}` rows are not in the expected shape", status=200)
    return good, len(rows)


@cached("intraday")
def movers(top: int = 50) -> dict:
    """`{gainers, losers, served, last_updated}` from the Alpaca movers screen. Rows keep the vendor's
    field names. `served` counts the rows of each list before the shape check."""
    body = marketdata.screener_movers(max(1, min(int(top), 50)))
    gainers, n_g = _rows(body, "gainers", ("percent_change", "price"))
    losers, n_l = _rows(body, "losers", ("percent_change", "price"))
    return {"gainers": gainers, "losers": losers, "served": {"gainers": n_g, "losers": n_l},
            "last_updated": body.get("last_updated")}


@cached("intraday")
def most_actives(top: int = 50, by: str = "volume") -> dict:
    """`{most_actives, served, last_updated}` from the Alpaca most-actives screen."""
    body = marketdata.screener_most_actives(max(1, min(int(top), 100)), by)
    rows, n = _rows(body, "most_actives", ("volume",))
    return {"most_actives": rows, "served": {"most_actives": n}, "last_updated": body.get("last_updated")}
