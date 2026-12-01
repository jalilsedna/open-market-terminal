"""The owner's latest TickStream quote for one futures root, through the official SDK.

`services/futures_price.py` is the one caller. The module holds no shared-cache entry: `cache/` is never used, so
no other reader can reach what it holds. It reads no setting that opens the path. The service does.

Vendor facts (`/docs/rest`, `/docs/symbols`, `/docs/limits`, `/docs/sdks`, read 2026-11-01):
  * `/quote` is "the latest trade and top-of-book for a symbol". `price_ts`, `quote_ts` and `ts` are Unix
    seconds. An index or ETF has no bid or ask. The body names the root and no contract.
  * `/symbols` says "Which contract a root is on right now". `contractSince` "is null for a root that
    has never rolled under the volume rule". The docs say "treat null as unverified rather than as
    never, and fail closed".
  * "stream what you need continuously over the WebSocket instead of polling /quote in a tight loop."
    So this module is a bounded page read: one request at a time, held for `QUOTE_TTL_S`.

🔑 What an answer means:
  * A latest quote is not a daily close, a previous close or a 1-day change. Nothing here computes one.
  * Contract identity is a separate fact, read from `/symbols`. A null epoch stays `unverified`, and it
    never gets a value. The `/quote` body does not name a contract, so the label is the declaration at
    the read. An event older than the declared epoch is the fault `event_before_contract_since`.
  * Freshness comes from `marketdata/event_freshness.py` with the owner's windows. The class is computed
    at each read from the vendor's event time, so a held answer ages. The REST path measures no delay,
    so a `realtime` declaration stays `entitlement_unknown` and the answer is never `live`.
  * A repeat of the same vendor stamps is reported in `repeat`. It is a reason only while the session is
    open: a closed session is expected to repeat, and it is not a broken feed.

Every failure is a typed `{ok: False, kind, category, reason}`. `category` keeps `no_data` apart from
`provider_error`. The reason is fixed text, never the vendor's message.

Layering: the standard library, `marketdata/`, `providers/` and `config`.
"""
from __future__ import annotations

import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from decimal import Decimal
from typing import Any

from dataservices.tickstream_runtime import declared_delay_class
from dataservices.tickstream_state import BOOK_LIVE_WINDOW_S, TRADE_STALE_AFTER_S
from marketdata import event_freshness
from providers.tickstream import frames, sdk_archive

#: A held quote answers this long. It bounds one root at 12 reads a minute however often a page opens.
QUOTE_TTL_S = 5
#: The shared feed runtime re-reads `/symbols` at this cadence too.
SYMBOLS_TTL_S = 30
#: A failed read is held this long, so a refused or absent source is not asked again on every page.
FAILURE_TTL_S = 30
#: Every read waits behind the one before it. Box-measured 2026-11-02: authenticated reads took up to
#: 7.82 s, while the network path took under 0.1 s. A failed `/quote` holds only its own root. A `/symbols`
#: network failure or an absent source refuses each root with no current answer, for `FAILURE_TTL_S`.
REQUEST_TIMEOUT_S = 10.0
#: The roots held in memory. The vendor documents 57 markets.
MAX_ROOTS = 64
_NS = 1_000_000_000
#: The vendor's "nothing for that symbol or window" codes: an empty answer, not a provider fault.
_NO_DATA_CODES = frozenset({"no_data", "unknown_symbol"})
_OFF_CODES = frozenset({"sdk_absent", "sdk_version_mismatch", "not_configured", "key_prefix_unknown"})

_lock = threading.Lock()                        # one SDK request at a time, in the whole process
_client: Any = None
_quotes: OrderedDict[str, dict[str, Any]] = OrderedDict()
_catalog: dict[str, Any] | None = None


def _failure(kind: str, category: str, reason: str, **extra: Any) -> dict[str, Any]:
    return {"ok": False, "kind": kind, "category": category, "reason": reason, **extra}


def _from_error(exc: sdk_archive.ArchiveError) -> dict[str, Any]:
    if exc.code in _NO_DATA_CODES:
        category = "no_data"
    elif exc.code in _OFF_CODES:
        category = "not_available"
    else:
        category = "provider_error"
    return _failure(exc.code, category, exc.reason, status=exc.status, requires=exc.requires)


def _sdk_client(make_client: Callable[[], Any] | None) -> Any:
    global _client
    if make_client is not None:
        return make_client()
    if _client is None:
        _client = sdk_archive.client(timeout_s=REQUEST_TIMEOUT_S)
    return _client


def _parse_catalog(body: object) -> dict[str, list[dict[str, Any]]]:
    rows = body.get("futures") if isinstance(body, dict) else body
    held: dict[str, list[dict[str, Any]]] = {}
    for raw in rows if isinstance(rows, list) else []:
        ref = frames.parse_symbol_ref(raw)
        if ref.get("kind") == "symbol_ref":
            held.setdefault(ref["symbol"], []).append(ref)
    return held


def _read_catalog(make_client: Callable[[], Any] | None, clock: Callable[[], float]) -> dict[str, Any]:
    """The newest `/symbols` read, held for `SYMBOLS_TTL_S`. The caller holds `_lock`. The clock is read
    again after the request, so a slow answer is held from when it arrived."""
    global _catalog
    if _catalog is not None and clock() < _catalog["expires_at"]:
        return _catalog
    try:
        body = sdk_archive.symbols(_sdk_client(make_client))
        now = clock()
        rows = _parse_catalog(body)
        answer: dict[str, Any] = {"ok": True, "rows": rows, "observed_at_s": int(now),
                                  "expires_at": now + SYMBOLS_TTL_S}
        if not rows:
            answer = {**_failure("symbols_unreadable", "provider_error", "the /symbols answer has no readable row"),
                      "expires_at": now + FAILURE_TTL_S}
    except sdk_archive.ArchiveError as exc:
        answer = {**_from_error(exc), "expires_at": clock() + FAILURE_TTL_S}
    _catalog = answer
    return answer


def _identity(root: str, catalog: dict[str, Any]) -> dict[str, Any]:
    """What `/symbols` says about `root`, apart from any price. Never fills a missing value."""
    if not catalog.get("ok"):
        return {"identity": "unknown", "contract": None, "contract_since_s": None, "observed_at_s": None,
                "subscribed": None, "streaming": None, "reason": f"the /symbols read failed ({catalog['kind']})"}
    refs = catalog["rows"].get(root) or []
    pairs = {(r["contract"], r["contract_since_s"]) for r in refs}
    base = {"observed_at_s": catalog["observed_at_s"]}
    if len(pairs) != 1:
        return {**base, "identity": "ambiguous", "contract": None, "contract_since_s": None,
                "subscribed": None, "streaming": None,
                "reason": f"{root} is listed more than once with different declarations"}
    ref = refs[0]
    declared = ref["identity"] == "declared"
    return {**base, "identity": ref["identity"], "contract": ref["contract"],
            "contract_since_s": ref["contract_since_s"], "subscribed": ref["subscribed"],
            "streaming": ref["streaming"],
            "reason": None if declared else ("contractSince is null: identity evidence is missing, "
                                             "and this is not proof about prints")}


def _read_quote(root: str, make_client: Callable[[], Any] | None, clock: Callable[[], float]) -> dict[str, Any]:
    """One provider read, and the repeat count against the read before it. The caller holds `_lock`. The
    clock is read after the request: a vendor stamp from during a slow read is not a future stamp."""
    try:
        body = sdk_archive.quote(_sdk_client(make_client), root)
    except sdk_archive.ArchiveError as exc:
        return {**_from_error(exc), "expires_at": clock() + FAILURE_TTL_S}
    except ValueError:
        return {**_failure("bad_root", "no_data", "this is not a documented futures root"),
                "expires_at": clock() + FAILURE_TTL_S}
    now = clock()
    parsed = frames.parse_quote(body, now_s=now)
    if parsed["kind"] != "quote":
        reason = "the /quote answer has no usable price or timestamp"
        return {**_failure("quote_unusable", "provider_error", reason, detail=parsed.get("reason")),
                "expires_at": now + FAILURE_TTL_S}
    if parsed["symbol"] != root:
        return {**_failure("wrong_root", "provider_error", "the /quote answer names a different root"),
                "expires_at": now + FAILURE_TTL_S}
    last = parsed["last"]
    stamps = (last["ts_s"] if last else None, parsed["quote_ts_s"])
    prior = _quotes.get(root)
    advancing, same = None, 0
    if prior is not None and prior.get("ok"):
        advancing = stamps != prior["stamps"]
        same = 0 if advancing else prior["same_stamp_reads"] + 1
    return {"ok": True, "parsed": parsed, "stamps": stamps, "advancing": advancing, "same_stamp_reads": same,
            "received_at_s": int(now), "expires_at": now + QUOTE_TTL_S}


def _text(value: Decimal | None) -> str | None:
    return None if value is None else format(value.normalize(), "f")


def _half(event_s: int | None, threshold_s: int, *, now: float, session_open: bool | None, declared: bool,
          delay_class: str | None, faults: list[str]) -> dict[str, Any]:
    fresh = event_freshness.classify(event_ns=None if event_s is None else event_s * _NS, now_ns=int(now * _NS),
                                     threshold_s=threshold_s, session_open=session_open, delay_class=delay_class,
                                     identity_declared=declared, faults=faults)
    return {**fresh.as_dict(), "threshold_s": threshold_s}


def _classify(root: str, held: dict[str, Any], identity: dict[str, Any], *, now: float,
              session_open: bool | None, admitted: bool) -> dict[str, Any]:
    q = held["parsed"]
    flags = set(q["flags"])
    declared = identity["identity"] == "declared" and admitted
    since = identity["contract_since_s"]
    faults = sorted(f for f in flags if f in ("future_ts", "crossed_or_locked"))
    delay_declared = declared_delay_class()
    delay_class = "delayed" if delay_declared == "delayed" else None
    shared = {"now": now, "session_open": session_open, "declared": declared, "delay_class": delay_class}

    def half(event_s: int, threshold_s: int, half_faults: list[str]) -> dict[str, Any]:
        if since is not None and event_s < since:
            half_faults = [*half_faults, "event_before_contract_since"]
        out = _half(event_s, threshold_s, faults=half_faults, **shared)
        if held["advancing"] is False and session_open is True:
            out["reasons"] = [*out["reasons"], "non_advancing_repeat"]
        return out

    last = None
    if q["last"] is not None:
        ts = q["last"]["ts_s"]
        last = {"price": _text(q["last"]["price"]), "vendor_ts_s": ts,
                "freshness": half(ts, TRADE_STALE_AFTER_S, [f for f in faults if f == "future_ts"])}
    book = None
    if q["bid"] is not None:
        ts = q["quote_ts_s"]
        book = {"bid": _text(q["bid"]), "ask": _text(q["ask"]), "vendor_ts_s": ts,
                "freshness": half(ts, BOOK_LIVE_WINDOW_S, faults)}
    return {"ok": True, "root": q["symbol"], "source": sdk_archive.SDK_DISTRIBUTION, "source_path": "sdk_rest_quote",
            "endpoint": sdk_archive.QUOTE_ENDPOINT, "last": last, "top_of_book": book, "vendor_ts_s": q["ts_s"],
            "received_at_s": held["received_at_s"], "evaluated_at_s": int(now), "flags": sorted(flags),
            "contract": {**identity, "admitted": admitted,
                         "basis": "the /symbols declaration at this read: the /quote answer names only the root"},
            "delay": {"class": delay_class, "declared": delay_declared, "measured": False,
                      "basis": "a REST quote carries no entitlement, and this path measures no delay"},
            "repeat": {"advancing": held["advancing"], "same_stamp_reads": held["same_stamp_reads"]}}


def snapshot(root: str, *, session_open: bool | None, admit: Callable[[str | None], bool],
             make_client: Callable[[], Any] | None = None, clock_s: Callable[[], float] = time.time) -> dict[str, Any]:
    """The latest quote for one root with its evidence, or a typed failure. Never raises.

    `session_open` is the caller's (this layer cannot read `services/session_clock`). `admit` asks brief
    65 S1's identity decision about the declared contract. A root `/symbols` does not list is refused
    before any `/quote` read: the vendor says an absent root "will not deliver ticks"."""
    with _lock:
        # Read after the lock wait: an earlier reader's slow request must not age this read's clock.
        held = _quotes.get(root)
        held_is_current = held is not None and clock_s() < held["expires_at"]
        catalog = _read_catalog(make_client, clock_s)
        if not held_is_current:
            if catalog.get("kind") == "network_error" or catalog.get("category") == "not_available":
                return {k: v for k, v in catalog.items() if k != "expires_at"}
            if catalog.get("ok") and root not in catalog["rows"]:
                return _failure("symbol_not_listed", "no_data", f"{root} is not listed by /symbols")
            held = _read_quote(root, make_client, clock_s)
            _quotes[root] = held
            _quotes.move_to_end(root)
            while len(_quotes) > MAX_ROOTS:
                _quotes.popitem(last=False)
    if not held.get("ok"):
        return {k: v for k, v in held.items() if k != "expires_at"}
    identity = _identity(root, catalog)
    admitted = admit(identity["contract"]) if identity["identity"] == "declared" else False
    return _classify(root, held, identity, now=clock_s(), session_open=session_open, admitted=admitted)


def reset() -> None:
    """Forget everything (tests)."""
    global _client, _catalog
    with _lock:
        _client, _catalog = None, None
        _quotes.clear()
