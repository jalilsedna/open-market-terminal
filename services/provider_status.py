"""What the market-data providers whose keys live only in the server `.env` are used for — read-only.

Twelve Data, TickStream and OANDA are not Settings fields: their keys are read only by their adapters
(`providers/twelvedata/`, `providers/tickstream/transport.py`) and are provisioned in `.env` by
the operator. Without this block the Settings page showed neither, so it could not say what the
terminal gets from them. Each row states whether the key is configured, what this build uses the
provider for, which of those uses is switched on right now and why not, and what the provider does
NOT supply — so no row implies a capability the backend lacks.

Configuration only: nothing here calls a provider, reads a key (presence comes from
`config.configured_providers()` and the TickStream data service), shows one or carries TickStream
data. The consumer lists are the code's actual
callers, pinned by `tests/test_provider_status.py` and `tests/test_tickstream_nq_layering.py`.
"""
from __future__ import annotations

from typing import Any

from config import get_settings

ON, OFF, NOT_CONFIGURED = "on", "off", "not configured"
#: Switched on but delivering nothing: the stream worker is not connected (no SDK, no plan, an outage).
NOT_CONNECTED = "switched on, not connected"
#: Usable by the owner's hand only — configured, and running only while the owner runs it.
AVAILABLE = "available"

#: Code that reads the Twelve Data stream's tick store (`services/stream.py`) for a decision or a
#: display. The test scans the source for every caller, so a new one fails until it is named here.
STREAM_CONSUMERS = {
    "services/actionability.py": "the quote-freshness label on scanner, briefing and verdict rows",
    "services/live_price.py": "the live price of the entry plan (when a fresh tick exists, else the "
                              "delayed quote), the morning run and the VWAP-trend read",
}

#: Code that reads the OANDA stream's tick store (`services/oanda_stream.py`) for a decision or a
#: display (MAR-182 C1). The test scans the source the same way as for `STREAM_CONSUMERS`.
OANDA_CONSUMERS = {
    "services/actionability.py": "the live quote and the quote-freshness label on forex and "
                                 "metals rows (scanner, briefing and verdict)",
    "services/spot.py": "the spot gold and silver panel (confirmation context, MAR-227)",
    "services/live_price.py": "the live price of a forex or metals row in the entry plan, the "
                              "morning run and the VWAP-trend read (MAR-230)",
}


def _use(name: str, state: str, used_by: str, why: str = "") -> dict[str, Any]:
    out: dict[str, Any] = {"name": name, "state": state, "used_by": used_by}
    if why:
        out["why"] = why
    return out


def _twelvedata(s) -> dict[str, Any]:
    from services import stream  # noqa: PLC0415

    configured = s.configured_providers()["twelvedata"]
    no_key = "TWELVEDATA_API_KEY is not set"

    def gated(on: bool, why_off: str) -> tuple[str, str]:
        if not configured:
            return NOT_CONFIGURED, no_key
        return (ON, "") if on else (OFF, why_off)

    daily = gated(True, "")
    equity = gated(True, "")            # Twelve Data is the one daily equity provider since MAR-190
    streaming = gated(stream.enabled(), "the streaming switch (stream:enabled) is off")
    if streaming[0] == ON:
        # ON means ticks are arriving, not that the switch is on: the worker also needs the opt-in
        # SDK and a plan that allows the WebSocket, and says why when it is not connected.
        worker = stream.status() or {}
        if not worker.get("connected"):
            streaming = (NOT_CONNECTED, f"the stream worker is not connected: {worker.get('reason') or 'no reason given'}")
    readers = "verdict, setup, regime and chart readers; the nightly ingest"
    return {
        "provider": "Twelve Data",
        "key": "TWELVEDATA_API_KEY",
        "configured": configured,
        "uses": [
            _use("FX history of the pairs outside the nine OANDA pairs", daily[0], readers, daily[1]),
            _use("Crypto USD weekly and monthly bars (Coinbase Pro venue)", daily[0],
                 "weekly and monthly crypto readers; the crypto intraday ingest", daily[1]),
            _use("US equity and ETF daily history", equity[0], readers, equity[1]),
            _use("Streaming last price (WebSocket)", streaming[0],
                 "; ".join(STREAM_CONSUMERS.values()) + "; the Live-prices strip and live-majors board",
                 streaming[1]),
        ],
        "streamed_symbols": stream.symbols(),
        "limits": [
            "No bid/ask: a streamed quote carries a price and a minute-resolution provider time only.",
            "Intraday bars are not validated; coins the Coinbase Pro venue does not carry are unavailable.",
            "Crypto daily and intraday bars are not Twelve Data: they read Coinbase Exchange directly "
            "(MAR-215, MAR-227).",
            "The nine OANDA pairs (daily, intraday, 2h, weekly, monthly) are not Twelve Data: they "
            "read OANDA (MAR-219, MAR-224, MAR-227).",
            "Without a fresh streamed tick, the entry plan's price is the delayed quote, not Twelve Data.",
            "The TickStream ETFs and indices (SPY, QQQ, SPX and the others) are not on this stream: "
            "their live value reads TickStream only (MAR-230).",
        ],
    }


def _tickstream() -> dict[str, Any]:
    from dataservices import tickstream_feed  # noqa: PLC0415

    configured = tickstream_feed.configured()
    no_key = "" if configured else "TICKSTREAM_API_KEY is not set"
    return {
        "provider": "TickStream",
        "key": "TICKSTREAM_API_KEY",
        "configured": configured,
        "uses": [
            _use("Shared feed: trades and book for every root in tickstream_feed_roots",
                 AVAILABLE if configured else NOT_CONFIGURED,
                 "verified 1-minute bars (the entry plan), the futures quote, the order-flow tape, "
                 "NQ depth history",
                 "starts at boot when tickstream_feed_roots names roots; see GET /tickstream/feed/status"
                 if configured else no_key),
        ],
        "limits": [
            "The depth history and the recorded book are NQ only. Another root proves realtime from its "
            "own trades, and its book serves the live quote (MAR-292).",
            "A root whose /symbols row has no contractSince follows the two-read rule for its bars (MAR-225).",
            "Futures intraday bars reach the entry plan only. Futures daily history is Databento.",
        ],
    }


def _oanda(s) -> dict[str, Any]:
    from services import oanda_stream  # noqa: PLC0415

    configured = s.configured_providers()["oanda"]
    if not configured:
        state, why = NOT_CONFIGURED, "OANDA_API_TOKEN or OANDA_ACCOUNT_ID is not set"
    else:
        # ON means quotes are arriving: that needs the stream switch and a connection (MAR-219).
        worker = oanda_stream.status() or {}
        if not worker.get("enabled"):
            state, why = NOT_CONNECTED, "the OANDA stream switch (oanda_stream:enabled) is off"
        elif worker.get("connected"):
            state, why = ON, ""
        else:
            state, why = NOT_CONNECTED, ("the OANDA stream worker is not connected: "
                                         f"{worker.get('reason') or 'no reason given'}")
    pairs = oanda_stream.symbols()
    env = "live" if str(s.oanda_env or "").lower() == "live" else "practice"
    return {
        "provider": "OANDA",
        "key": "OANDA_API_TOKEN",
        "configured": configured,
        "uses": [
            _use("Live quote for forex actionability", state,
                 "; ".join(OANDA_CONSUMERS.values()), why),
        ],
        "streamed_symbols": pairs,
        "limits": [
            f"These pairs only: {', '.join(pairs)}. Another forex pair reads not streamed when "
            "OANDA is the selected source.",
            ("Live environment." if env == "live" else
             "Practice environment: equality of practice prices with live prices is not verified."),
            "The entry plan and the morning run read it for these rows. They do not read the "
            "Twelve Data stream for a forex or metals row (MAR-230).",
        ],
    }


def rows() -> list[dict[str, Any]]:
    """One row per `.env`-only market-data provider, in display order."""
    s = get_settings()
    return [_twelvedata(s), _tickstream(), _oanda(s)]
