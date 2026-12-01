"""The actual futures price on the owner's watchlist and instrument rows.

`services/watchlist.py` adds this answer as `future_quote` beside `future`. `future` stays what it was: a
daily series, which for an index future is its tracking ETF, tagged `substituted_symbol`. This answer is
the root's own latest price, with its evidence. Nothing here is a daily close, a change or a signal.

A router asks for the quote with `want_quote=True`. A caller that does not ask (`None`: a warm, a job, the
MCP feed, a brief) gets no key at all and no provider read.

The sources, in order:
  1. The shared feed's book (`dataservices/futures_quote.py`), only when the quote is `live`.
  2. The official SDK (`dataservices/tickstream_quote.py`).
MAR-190 group 2 removed the switches `futures_live_quotes` and `futures_quote_source`. Their box values
were `on` and `tickstream`, so both sources are always the path.

A quote may be displayed. It is never permission to act: `actionable` is always False here, and no signal,
strategy or order path reads this module.
"""
from __future__ import annotations

import logging
from typing import Any

from dataservices import futures_identity, futures_quote, tickstream_quote
from marketdata.contract_identity import SelectionPolicy
from services.session_clock import market_status

_log = logging.getLogger(__name__)

#: What a latest quote does not provide. A surface reads this and does not derive a value.
NOT_PROVIDED = ("daily_close", "previous_close", "change_1d_pct", "open", "high", "low", "volume")
NOT_ACTIONABLE = ("a latest quote for display: it is not permission for a signal, a strategy or an order")
SERIES = "vendor_continuous_front"
SERIES_BASIS = ("a root is the vendor's front-month continuous series. It rolls with no adjustment, and an "
                "expiry cannot be addressed")
_CONSUMER = "instrument_quote"


def _root(symbol: str | None) -> str:
    raw = (symbol or "").strip().upper()
    return raw[:-2] if raw.endswith("=F") else raw


def _market_state() -> dict[str, Any]:
    status = market_status("futures")
    return {k: status.get(k) for k in ("open", "state", "note", "reopens_ct", "reopens_in_s", "as_of_ct",
                                       "holiday_aware")}


def _frame(root: str, symbol: str | None) -> dict[str, Any]:
    return {"root": root, "requested_symbol": symbol, "scope": "owner_private", "interval": "latest_snapshot",
            "series": SERIES, "series_basis": SERIES_BASIS, "not_provided": list(NOT_PROVIDED),
            "display_only": True, "actionable": False, "not_actionable_reason": NOT_ACTIONABLE}


def _facade_policy() -> dict[str, Any]:
    mode, note = futures_quote.mode()
    return {"setting": None, "mode": mode, "note": note,
            "serves": "the shared feed's book, only while it is live"}


def _admit(root: str, contract: str | None) -> bool:
    return futures_identity.admit(_CONSUMER, root, contract, SelectionPolicy.VENDOR_DECLARED_FRONT)


def _feed_answer(root: str, q: dict[str, Any]) -> dict[str, Any]:
    """The facade's quote in this answer's shape. Its fields keep their source and meaning."""
    from dataservices import tickstream_feed  # noqa: PLC0415

    event_s = q["event_ns"] // 1_000_000_000
    return {"ok": True, "source": q["source"], "source_path": "feed_book", "last": None,
            "top_of_book": {"bid": q["bid"], "ask": q["ask"], "vendor_ts_s": event_s,
                            "freshness": {**q["freshness"], "threshold_s": q["threshold_s"]}},
            "vendor_ts_s": event_s, "received_at_s": q["received_at_ns"] // 1_000_000_000,
            "contract": {"identity": q["identity"], "contract": q["contract"], "contract_since_s": None,
                         "admitted": True, "basis": "the shared feed's /symbols declaration"},
            "delay": {"class": q["delay_class"], "measured": True,
                      "basis": ("the feed measured this root's own book frames"
                                if root in tickstream_feed.PRIMARY_BOOK_ROOTS
                                else "the feed measured this root's own trades")},
            "root": root}


def row_quote(symbol: str | None, *, make_client: Any = None) -> dict[str, Any]:
    """The `future_quote` value for one futures row. Never raises."""
    root = _root(symbol)
    frame = _frame(root, symbol)
    try:
        market = _market_state()
        answer = {**frame, "market_state": market, "feed_policy": _facade_policy()}
        session_open = market.get("open")
        served = futures_quote.serve(_CONSUMER, root, session_open=session_open)
        if served is not None and _admit(root, served.get("contract")):
            return {**answer, **_feed_answer(root, served)}
        answer["source_policy"] = {"setting": None, "value": "tickstream"}
        got = tickstream_quote.snapshot(root, session_open=session_open,
                                        admit=lambda contract: _admit(root, contract), make_client=make_client)
        return {**answer, **got}
    except Exception as exc:  # noqa: BLE001 — a quote read must never sink the row; the type only
        _log.warning("futures-price: %s read failed (%s)", root, type(exc).__name__)
        return {**frame, "ok": False, "kind": "read_failed", "category": "provider_error",
                "reason": f"the quote read failed ({type(exc).__name__})"}
