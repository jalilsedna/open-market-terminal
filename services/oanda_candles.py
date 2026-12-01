"""Spot forex bars from OANDA v20 candles (MAR-176), in the shape of the TickStream bar read.

`bars(symbol, interval, hours)` asks the vendor for the midpoint candles of the last `hours` and
gives each bar a status: `closed` when the vendor marks it complete, else `forming`. Only `closed`
is `usable`. A candle without four prices or a start time is `invalid` and has no prices. This
module never fills a gap and never takes a bar from another source.
"""

from __future__ import annotations

import time
from typing import Any

from dataservices import oanda_candles as _oc

#: Same window cap as `services/tickstream_feed.MAX_BARS_HOURS`.
MAX_BARS_HOURS = 240
INTERVAL_S = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "4h": 14400, "1d": 86400}
RULE = ("closed = the vendor marks the candle complete (its end time is not in the future); "
        "forming = not complete, never usable; prices are OANDA midpoints")


def _bar(c: dict[str, Any], step: int) -> dict[str, Any]:
    start = c.get("time")
    prices = [c.get(k) for k in ("open", "high", "low", "close")]
    whole = isinstance(start, (int, float)) and all(p is not None for p in prices)
    status = ("closed" if c.get("complete") is True else "forming") if whole else "invalid"
    start_s = int(start) if isinstance(start, (int, float)) else None
    return {
        "start_s": start_s,
        "end_s": start_s + step if start_s is not None else None,
        "open": prices[0] if whole else None,
        "high": prices[1] if whole else None,
        "low": prices[2] if whole else None,
        "close": prices[3] if whole else None,
        "volume": str(c["volume"]) if whole and c.get("volume") is not None else None,
        "status": status,
        "reason": None if whole else "the vendor candle has no start time or misses a price",
        "usable": status == "closed",
        "source": _oc.PROVIDER,
    }


def bars(symbol: str, interval: str, hours: int = 24, *, now_s: int | None = None,
         transport: Any = None) -> dict[str, Any]:
    """The last `hours` of one pair's candles, each with its status; `{ok: False, reason}` when the
    read cannot run or an argument is outside its range."""
    now = int(time.time()) if now_s is None else now_s
    if isinstance(hours, bool) or not isinstance(hours, int) or not 1 <= hours <= MAX_BARS_HOURS:
        return {"ok": False, "reason": f"hours is 1..{MAX_BARS_HOURS}"}
    step = INTERVAL_S.get(interval)
    if step is None:
        return {"ok": False, "reason": "interval must be one of 1m, 5m, 15m, 30m, 1h, 4h, 1d"}
    # The window ends with the bar that holds `now`. `from_s` lies in the oldest bar, which the
    # vendor includes (`includeFirst=true`). When the cap cuts the window, it cuts the oldest bars.
    count = min(_oc.MAX_COUNT, -(-hours * 3600 // step) + 1)
    from_s = now - (count - 1) * step
    try:
        candles = _oc.fetch(symbol, interval, from_s, count, transport=transport)
    except ValueError:
        return {"ok": False, "reason": "symbol must be a six-letter spot pair, base then quote"}
    except _oc.OandaStreamUnavailable as exc:
        return {"ok": False, "reason": str(exc)}
    except _oc.OandaStreamHTTPError as exc:
        return {"ok": False, "reason": str(exc)}
    except _oc.OandaCandlesUnreadable:
        return {"ok": False, "reason": "the OANDA candles answer was not readable"}
    except Exception as exc:  # noqa: BLE001 - a transport failure degrades the read, never the surface
        return {"ok": False, "reason": f"OANDA candles read failed ({type(exc).__name__})"}
    out = [_bar(c, step) for c in candles]
    return {"ok": True, "symbol": symbol.strip().upper(), "interval": interval, "hours": hours,
            "now_s": now, "from_s": from_s, "bars": out, "usable": sum(1 for b in out if b["usable"]),
            "rest_only": 0, "provider": _oc.PROVIDER, "rule": RULE}
