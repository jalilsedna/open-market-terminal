"""Is a streamed reference price usable? One rule for Act Now and Entry (MAR-253).

`services/oanda_stream.py` and `services/stream.py` (Twelve Data) call `check` inside their
`_tick_freshness`. That classifier is the one rule for "is this quote live", and both
`services/actionability.py` (Act Now) and `services/live_price.live_tick` (Entry) read it. So an
unusable price can never read LIVE on one surface and not on the other.

An unusable observation is kept for context. Its freshness is `unknown`, with
`rejection = {code, reason}`. The codes are stable:

  * `retired_connection`: the quote came from an earlier stream connection. A reconnect, a restart
    or a disable retires every quote and every late callback of the old connection.
  * `price_nonfinite`: the vendor sent NaN or an infinite price.
  * `price_nonpositive`: the vendor sent a zero or a negative price.
  * `price_missing`: the vendor sent no price.
  * `quote_one_sided`: a two-sided quote has a bid or an ask, not both.
  * `quote_crossed`: the bid is above the ask.

Pure. No I/O.
"""
from __future__ import annotations

import math

REASONS = {
    "retired_connection": "the quote is from an earlier stream connection, not from the current one",
    "price_nonfinite": "the vendor sent a price that is not a finite number",
    "price_nonpositive": "the vendor sent a zero or negative price",
    "price_missing": "the vendor sent no price",
    "quote_one_sided": "the quote has only one side (a bid or an ask, not both)",
    "quote_crossed": "the bid is above the ask (a crossed quote)",
}


def problem(raw: object) -> str | None:
    """The code of one raw price that is present but unusable, else None (usable, or absent)."""
    if raw is None:
        return None
    if isinstance(raw, bool):
        return "price_nonfinite"
    try:
        value = float(raw)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return "price_nonfinite"
    if not math.isfinite(value):
        return "price_nonfinite"
    return "price_nonpositive" if value <= 0 else None


def finite_or_none(raw: object) -> float | None:
    """`raw` as a finite float, else None. A stored price is never NaN: the JSON response refuses it."""
    if raw is None or problem(raw) == "price_nonfinite":
        return None
    return float(raw)  # type: ignore[arg-type]


def rejection(code: str) -> dict:
    return {"code": code, "reason": REASONS[code]}


def check(*, price: object = None, bid: object = None, ask: object = None,
          two_sided: bool = False, problems: tuple[str | None, ...] = ()) -> dict | None:
    """`{code, reason}` when the quote is unusable, else None.

    `problems` are codes that the caller already found in the raw vendor values (a parser that
    drops a bad side reports it here). A two-sided quote checks `bid` and `ask`. A one-sided
    quote checks `price`. A finite positive price is the only usable price."""
    sides = (bid, ask) if two_sided else (price,)
    found = [c for c in (*problems, *(problem(v) for v in sides)) if c]
    for code in ("price_nonfinite", "price_nonpositive"):
        if code in found:
            return rejection(code)
    if two_sided:
        if bid is None and ask is None:
            return rejection("price_missing")
        if bid is None or ask is None:
            return rejection("quote_one_sided")
        if float(bid) > float(ask):  # type: ignore[arg-type]
            return rejection("quote_crossed")
        return None
    return rejection("price_missing") if price is None else None
