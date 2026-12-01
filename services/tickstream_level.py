"""The live value of a TickStream ETF or index, classified (MAR-230, owner rule 2026-11-20).

TickStream serves SPY, QQQ, SPX and the other `tickstream_feed.LEVEL_SYMBOLS`, so their live value is
read from TickStream only. This module is that read: the newest level that the shared feed received
(`dataservices/tickstream_levels.py`), with the backend's own freshness. No other source is read here,
and no caller falls back to one: a level that is not live is no live price.

`quote(symbol)` has the shape of `services.stream.quote`: `{symbol, price, freshness}`, or None when
the feed does not run or no level arrived on this connection. LIVE needs every one of these, and each
failure says which:
  * a vendor second that is not ahead of our clock by more than `_FUTURE_SKEW_S`;
  * the connection that received the level is still open (else `stale`);
  * the newest `/v1/symbols` read lists the symbol and is at most `LISTING_MAX_AGE_S` old (else
    `unknown`). A failed read lists nothing;
  * the level's delay class is `realtime`: the account's declaration and this symbol's own frames
    (`tickstream_runtime.DelayEvidence`, else `unknown`);
  * the US cash session is open by `session_clock` (`etf` hours, no holiday calendar; else `closed`);
  * the vendor second is at most `LIVE_MAX_AGE_S` old (else `stale`).

The age is the vendor stamp's age (`age_basis` "provider_stamp"). The vendor publishes a level only on
change (`/docs/symbols`, read 2026-11-20), so a flat level goes `stale` after `LIVE_MAX_AGE_S`. That is
the fail-closed answer: an old stamp cannot show that the level is still current.
"""
from __future__ import annotations

import datetime as _dt
from typing import Any

from dataservices import tickstream_levels
from services.freshness import freshness_metadata
from services.user_text import price_time, user_text

PROVIDER = "tickstream"
#: The live window of the Twelve Data stream (`services/stream._LIVE_MAX_AGE_S`), reused: no new
#: threshold. `tests/test_tickstream_level.py` holds the two equal.
LIVE_MAX_AGE_S = 20.0
#: The same clock-lead tolerance as `services/stream._FUTURE_SKEW_S`.
_FUTURE_SKEW_S = 5.0
#: The oldest `/v1/symbols` read that can still list a level. It is the futures quote bound
#: (`futures_quote.RECONFIRM_MAX_AGE_S`), reused: no new threshold. `tests/test_tickstream_level.py`
#: holds the two equal. Only the listed modules import the facade, so the value is written here.
#: After failed reads, the listing ages out and the level goes `unknown`.
LISTING_MAX_AGE_S = 75
#: The market-hours class of every level symbol (`session_clock`: US cash session hours).
MARKET_CLASS = "etf"
_NS = 1_000_000_000


def is_level(symbol: str | None) -> bool:
    """Does TickStream serve `symbol` (any spelling: `SPY`, `^GSPC`) as a live level?"""
    return tickstream_levels.level_symbol(symbol) is not None


def enabled() -> bool:
    """Whether the shared feed runs and asks for level symbols."""
    return tickstream_levels.snapshot(None)["running"]


def streamed(symbol: str | None) -> bool:
    """Whether the running feed asks for this symbol's level."""
    return tickstream_levels.snapshot(symbol)["subscribed"]


def _iso(ts: float | None) -> str | None:
    if ts is None:
        return None
    return _dt.datetime.fromtimestamp(ts, tz=_dt.UTC).isoformat().replace("+00:00", "Z")


def _market(now: float) -> dict:
    from services import session_clock

    return session_clock.market_status(MARKET_CLASS, _dt.datetime.fromtimestamp(now, tz=_dt.UTC))


def freshness(snap: dict[str, Any], *, now: float) -> dict:
    """The backend-owned freshness of one level snapshot (module docstring). Pure but for the clock
    table. The extra keys match `services.stream._tick_freshness`, so a surface renders both alike."""
    level = snap.get("level") or {}
    ts = level.get("ts_s")
    received = level.get("received_at_ns")
    received_s = None if received is None else received / _NS
    market = _market(now)
    provider_age = None if ts is None else round(max(0.0, now - ts), 1)

    def out(state: str, reason: str, code: str, *, age: float | None = None) -> dict:
        meta = freshness_metadata(state=state, observed_at=_iso(ts) if age is not None else None,
                                  age_seconds=age, provider=PROVIDER,
                                  tradeability_verified=state == "live")
        meta.update({"received_at": _iso(received_s), "provider_age_seconds": provider_age,
                     "age_basis": "provider_stamp" if age is not None else None,
                     "market_state": market.get("state"), "reopens_ct": market.get("reopens_ct"),
                     "reason": reason, "holiday_aware": False,
                     "delay_class": level.get("delay_class"),
                     "user": user_text(code, quote_time=price_time(code, received_s, ts))})
        return meta

    if ts is None:
        return out("unknown", "no level received on this connection", "quote_none_received")
    if ts > now + _FUTURE_SKEW_S:
        return out("unknown", "the vendor second is ahead of the server clock — the level's age is "
                              "unverifiable", "quote_future_time")
    age = provider_age
    if not snap.get("connected") or level.get("generation") != snap.get("generation"):
        return out("stale", "the TickStream connection that sent this level has ended",
                   "quote_feed_down", age=age)
    if snap.get("listed") is not True:
        why = ("no readable /v1/symbols read: none yet, or the newest one failed"
               if snap.get("listed") is None
               else "the newest /v1/symbols read does not list this symbol")
        return out("unknown", why, "quote_listing_old", age=age)
    listed_at = snap.get("listed_observed_at_s")
    if listed_at is None or now - listed_at > LISTING_MAX_AGE_S:
        return out("unknown", f"the newest /v1/symbols read is older than {LISTING_MAX_AGE_S} s",
                   "quote_listing_old", age=age)
    if level.get("delay_class") != "realtime":
        return out("unknown", "the delay class is not measured realtime on this connection yet",
                   "quote_realtime_unconfirmed", age=age)
    if market.get("open") is None:
        return out("unknown", f"{market.get('note')} — a closed market cannot be told from a flat "
                              "level", "quote_hours_unknown", age=age)
    if market.get("open") is False:
        return out("closed", f"market closed ({market.get('note') or market.get('state')}) — last "
                              "level, not a live value (weekly hours; no holiday calendar)",
                   "quote_closed_print", age=age)
    if age > LIVE_MAX_AGE_S:
        return out("stale", f"market open but the level is {age:.0f}s old by the vendor's stamp "
                            "(the vendor publishes a level only on change)", "quote_old", age=age)
    return out("live", f"market open, the level is {age:.0f}s old by the vendor's stamp",
               "quote_live", age=age)


def quote(symbol: str | None, *, now: float | None = None) -> dict | None:
    """`{symbol, price, freshness}` for a level symbol, or None (not a level symbol, the feed does not
    run, or no level arrived on this connection). Pure in-memory read."""
    import time

    snap = tickstream_levels.snapshot(symbol)
    if snap["symbol"] is None or not snap["running"] or snap["level"] is None:
        return None
    now = time.time() if now is None else now
    return {"symbol": snap["symbol"], "price": float(snap["level"]["price"]),
            "freshness": freshness(snap, now=now)}


def live_tick(symbol: str | None) -> dict | None:
    """`{price, age_s, source}` when the level classifies LIVE, else None."""
    q = quote(symbol)
    if q is None or q["freshness"]["state"] != "live":
        return None
    return {"price": q["price"], "age_s": q["freshness"]["age_seconds"], "source": PROVIDER}
