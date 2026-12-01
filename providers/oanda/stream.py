"""OANDA v20 pricing stream — the connection half (hard rule 3; MAR-179).

This module owns everything the quote stream does that touches the vendor: the `oanda_api_token`,
`oanda_account_id` and `oanda_env` reads, the host choice, the chunked HTTP request and the frame
parser. The worker in `services/oanda_stream.py` keeps its state machine and never sees the token.

Vendor facts this module relies on (developer.oanda.com/rest-live-v20, read 2026-11-14):
  * `GET /v3/accounts/{accountID}/pricing/stream?instruments=...`: "chunked transfer encoding",
    "Each JSON object is serialized into a single line of text", ClientPrice `type` default `PRICE`,
    PricingHeartbeat `type` `HEARTBEAT`, "Heartbeats are sent every 5 seconds", "at most 4 prices
    per second" for each instrument. `snapshot` (default True) sends the last price on connect, so
    the first frame of a closed market is an old print.
  * ClientPrice: `instrument`, `time`, `tradeable` (boolean), `bids` / `asks` (PriceBucket arrays,
    "can be empty"), `closeoutBid` / `closeoutAsk`. `status` is deprecated and not read.
  * DateTime RFC3339 "YYYY-MM-DDTHH:MM:SS.nnnnnnnnnZ" (nine decimals). InstrumentName: base and
    quote "delimited by a _".
  * `Authorization: Bearer <token>`. Hosts: `https://stream-fxpractice.oanda.com` (practice),
    `https://stream-fxtrade.oanda.com` (live). "20 active streams" per IP, "no more than 2 new
    connections per second". 401: the token or the account id is invalid. 400: an invalid instrument.
Not verified: that practice prices equal live prices. The box measures receipt age after the deploy.

Contract with the worker: exceptions are NOT wrapped except the HTTP status. A transport failure
raises what httpx raised, so the worker's `"disconnected (<ExcName>); retrying"` reason names it.
"""

from __future__ import annotations

import datetime as _dt
import json
import math
from collections.abc import Callable, Iterator
from decimal import Decimal
from typing import Any

import httpx

from config import get_settings

#: Why a session cannot start. Shown verbatim on `/oanda/stream/status` — do not reword.
NO_TOKEN = "no OANDA_API_TOKEN"
NO_ACCOUNT = "no OANDA_ACCOUNT_ID"
BAD_ENV = "OANDA_ENV must be practice or live"

STREAM_HOSTS = {
    "practice": "https://stream-fxpractice.oanda.com",
    "live": "https://stream-fxtrade.oanda.com",
}
#: Four missed heartbeats (every 5 s) read as a dead stream.
READ_TIMEOUT_S = 20.0
CONNECT_TIMEOUT_S = 10.0
#: One PRICE line is a few hundred bytes. A longer line is not a frame this parser knows.
MAX_LINE_CHARS = 8192


class OandaStreamUnavailable(Exception):
    """The stream cannot run here; `str(exc)` is the operator-facing reason.

    Raised ONLY with `NO_TOKEN`, `NO_ACCOUNT` or `BAD_ENV`, never with another exception's text,
    which is why the worker may publish its message (`tests/test_error_exposure.py` CURATED).
    """


class OandaStreamHTTPError(RuntimeError):
    """The vendor refused the stream request. The text is "OANDA HTTP <status>" only: no URL, no token."""

    def __init__(self, status: int, request_id: str | None = None) -> None:
        super().__init__(f"OANDA HTTP {int(status)}")
        self.status = int(status)
        #: The vendor's `RequestID` header, for a support question (MAR-220). Not in the text.
        self.request_id = request_id


# --- symbols ----------------------------------------------------------------- #
def instrument_for(symbol: str) -> str:
    """Our six-letter pair ('GBPUSD', 'XAUUSD') as the vendor's InstrumentName ('GBP_USD')."""
    s = str(symbol or "").strip().upper().replace("/", "").replace("_", "")
    if len(s) != 6 or not s.isalpha():
        raise ValueError("a spot pair is six letters, base then quote")
    return f"{s[:3]}_{s[3:]}"


def symbol_for(instrument: str) -> str | None:
    """The vendor's InstrumentName ('GBP_USD') as our pair ('GBPUSD'), or None for another shape."""
    s = str(instrument or "").strip().upper()
    base, sep, quote = s.partition("_")
    if not sep or len(base) != 3 or len(quote) != 3 or not (base + quote).isalpha():
        return None
    return base + quote


# --- frames ------------------------------------------------------------------ #
def parse_time(raw: object) -> float | None:
    """A vendor DateTime (RFC3339 with up to nine decimals, or UNIX seconds as a string) as unix
    seconds, or None when it is not a real time. Python parses six decimals, so the fraction is cut."""
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip()
    if not text:
        return None
    try:
        value = float(text)
    except ValueError:
        pass
    else:
        return value if math.isfinite(value) and value > 0 else None
    if not text.endswith("Z"):
        return None
    body = text[:-1]
    head, dot, frac = body.partition(".")
    if dot:
        frac = (frac + "000000")[:6]
        if not frac.isdigit():
            return None
        body = f"{head}.{frac}"
    try:
        return _dt.datetime.fromisoformat(body).replace(tzinfo=_dt.UTC).timestamp()
    except ValueError:
        return None


def _price(raw: object) -> float | None:
    try:
        value = float(raw)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) and value > 0 else None


def _top(buckets: object) -> object:
    """The raw first PriceBucket price of `bids` or `asks`, else None. The vendor lists the top of
    book first. A first bucket that is not an object, or has no `price`, counts as an empty side."""
    if not isinstance(buckets, list) or not buckets or not isinstance(buckets[0], dict):
        return None
    return buckets[0].get("price")


def _raw_problem(raw: object) -> str | None:
    """`price_nonfinite` or `price_nonpositive` for a raw price that `_price` dropped, else None."""
    if raw is None:
        return None
    try:
        value = float(raw)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return "price_nonfinite"
    return "price_nonfinite" if not math.isfinite(value) else "price_nonpositive"


def _side(buckets: object, closeout: object, tradeable: object) -> tuple[float | None, str | None]:
    """One side as `(price, problem)` (MAR-259).

    A top-of-book price that is present but unusable refuses the side. The closeout price never
    replaces it. The closeout price fills an empty book side only when the vendor does not mark the
    price tradeable. Then the quote reads `delayed` or `unknown`, never `live`."""
    top = _top(buckets)
    if top is not None:
        price = _price(top)
        return price, (None if price is not None else _raw_problem(top))
    if tradeable is True or closeout is None:
        return None, None
    price = _price(closeout)
    return price, (None if price is not None else _raw_problem(closeout))


def parse_line(line: str | bytes) -> dict[str, Any] | None:
    """One stream line as a frame, or None when it is blank, too long or not a frame we read.

    PRICE -> `{type: "price", instrument, symbol, bid, ask, mid, time, tradeable}`. `bid` and `ask`
    are the top of book, or None. The closeout price fills an empty book side only when the price is
    not marked tradeable (MAR-259). `mid` is present only when both sides are. `time` is unix
    seconds or None. `price_problems` names why a side with a raw price was dropped
    (`price_nonfinite`, `price_nonpositive`), else it is empty.
    HEARTBEAT -> `{type: "heartbeat", time}`.
    """
    text = line.decode("utf-8", "replace") if isinstance(line, bytes) else str(line)
    text = text.strip()
    if not text or len(text) > MAX_LINE_CHARS:
        return None
    try:
        obj = json.loads(text)
    except ValueError:
        return None
    if not isinstance(obj, dict):
        return None
    kind = obj.get("type")
    if kind == "HEARTBEAT":
        return {"type": "heartbeat", "time": parse_time(obj.get("time"))}
    if kind != "PRICE":
        return None
    instrument = str(obj.get("instrument") or "")
    tradeable = obj.get("tradeable")
    bid, bid_problem = _side(obj.get("bids"), obj.get("closeoutBid"), tradeable)
    ask, ask_problem = _side(obj.get("asks"), obj.get("closeoutAsk"), tradeable)
    # The midpoint is computed in decimal from the shortest form of each side, so 1.09715 and 1.09719
    # give 1.09717, not the float sum 1.0971700000000002 (MAR-292).
    mid = (float((Decimal(repr(bid)) + Decimal(repr(ask))) / 2)
           if bid is not None and ask is not None else None)
    return {
        "type": "price",
        "instrument": instrument,
        "symbol": symbol_for(instrument),
        "bid": bid,
        "ask": ask,
        "mid": mid,
        "time": parse_time(obj.get("time")),
        "tradeable": tradeable if isinstance(tradeable, bool) else None,
        "price_problems": [c for c in (bid_problem, ask_problem) if c],
    }


# --- the connection ---------------------------------------------------------- #
class Session:
    """One open chunked response. `events()` yields parsed frames until the vendor closes the stream,
    the read times out (httpx raises) or `close()` is called."""

    def __init__(self, client: httpx.Client, response: httpx.Response) -> None:
        self._client = client
        self._response = response
        self._closed = False

    def events(self, on_raw: Callable[[int], None] | None = None,
               on_line: Callable[[str], None] | None = None) -> Iterator[dict[str, Any]]:
        """`on_raw(n)` gets the UTF-8 byte length of each received line, heartbeats and blank lines
        included, before it is parsed (MAR-304). `on_line(line)` gets the line text at the same
        point. A callback that raises ends the session, so a caller passes only safe ones."""
        try:
            for line in self._response.iter_lines():
                if self._closed:
                    return
                if on_raw is not None:
                    on_raw(len(line.encode("utf-8")))
                if on_line is not None:
                    on_line(line)
                frame = parse_line(line)
                if frame is not None:
                    yield frame
        finally:
            self.close()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            self._response.close()
        finally:
            self._client.close()


class Connector:
    """A configured stream: token, account and host, checked once per worker."""

    def __init__(self, token: str, account_id: str, host: str,
                 transport: httpx.BaseTransport | None = None) -> None:
        self._token = token
        self._account_id = account_id
        self._host = host.rstrip("/")
        self._transport = transport

    @property
    def host(self) -> str:
        return self._host

    def open(self, instruments: list[str]) -> Session:
        """Connect and return the open session. A status other than 200 raises
        `OandaStreamHTTPError`; a transport failure raises what httpx raised."""
        client = httpx.Client(
            timeout=httpx.Timeout(connect=CONNECT_TIMEOUT_S, read=READ_TIMEOUT_S,
                                  write=CONNECT_TIMEOUT_S, pool=CONNECT_TIMEOUT_S),
            headers={"Authorization": f"Bearer {self._token}",
                     "Accept-Datetime-Format": "RFC3339"},
            transport=self._transport,
        )
        url = f"{self._host}/v3/accounts/{self._account_id}/pricing/stream"
        try:
            request = client.build_request("GET", url, params={"instruments": ",".join(instruments)})
            response = client.send(request, stream=True)
        except Exception:
            client.close()
            raise
        if response.status_code != 200:
            status = response.status_code
            response.close()
            client.close()
            raise OandaStreamHTTPError(status)
        return Session(client, response)


def connector(transport: httpx.BaseTransport | None = None) -> Connector:
    """The configured connector, or `OandaStreamUnavailable` naming what is missing: the token first,
    then the account id, then the environment."""
    s = get_settings()
    token = (s.oanda_api_token or "").strip()
    if not token:
        raise OandaStreamUnavailable(NO_TOKEN)
    account = (s.oanda_account_id or "").strip()
    if not account:
        raise OandaStreamUnavailable(NO_ACCOUNT)
    host = STREAM_HOSTS.get(str(s.oanda_env or "").strip().lower())
    if host is None:
        raise OandaStreamUnavailable(BAD_ENV)
    return Connector(token, account, host, transport=transport)
