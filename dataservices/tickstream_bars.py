"""TickStream completed bars from VERIFIED trade coverage (brief 69 T4/T6) — default ON since MAR-158.

Why the earlier pieces never finalized a bar (the causes, read from the code 2026-10-29):
  * the live tape proves no continuity (no sequence numbers are documented), so a live candle stops
    at `ended_unproven` (`dataservices/tickstream_candles.py`);
  * every live record is newer than its `/symbols` read, so every candle carried
    `declaration_not_reconfirmed` and was unusable;
  * a REST `/ticks` span could close a candle, but nothing called REST — and REST alone is one source,
    not proof that the bar is complete (owner, 2026-10-29: do not assume REST history guarantees it).

What this module does instead — a bar is completed only where TWO receipts of the same prints agree:

🔑 A SPAN is `SPAN_S` (5 minutes) of vendor seconds, aligned to UTC, `[s, e)`. It is `verified` only
when ALL of these hold (each failure is named, never folded away):
  1. **Live coverage.** One connection generation received this root's frames before `s` and was
     still connected when the box clock passed `e + LIVE_SETTLE_S`; the root's delay class was
     `realtime` (its receipt lag bounded by the book window); and no loss event (a vendor warning such
     as `ticks_lagged`, an upstream feed change, a frame this consumer's queue dropped, a silence) was
     received between the generation start and that moment. A disconnect fails the span.
  2. **REST coverage.** REST `/ticks` from `s` returned a print at or after `e` (the vendor's store
     reaches past the end), every page parsed, no row was unreadable, no page went back across a
     second, the history was not clamped, and the page cap was not reached. A swap inside one second is
     kept and counted (owner decision 2026-10-30): the agreement below is per second, so it cannot
     change the result. A page marked `truncated: true` is
     followed by the next page whatever its length. A REST read that FAILED (transport error, timeout)
     is no evidence about the data: the span stays `pending` and is retried.
  3. **Agreement.** Per vendor second, the live prints and the REST rows are the same multiset of
     (price, size, side). Live seconds and REST microseconds are compared at the second, which is the
     live tape's resolution. Identical prints in one second are legitimate and counted, not merged.
     🔑 NOT verified: the ORDER of prints inside one second (live has whole seconds only, and the vendor
     documents no trade ID or sequence number). A bar's open and close inside a second follow REST's
     microsecond order; a tie at one microsecond follows REST page order.
  4. **Identity re-confirmed after the fact.** Every live print in the span is declared under ONE
     contract epoch, and a `/symbols` read observed at or after `e` declares the same contract and
     `contractSince`. A different declaration is a roll: the span fails.
     A root whose row has a null `contractSince` (GC, SI, HG, 6E, 6B) follows the two-read rule (owner
     decision 2026-11-19, MAR-225): a read at or before `s` and a read at or after `e` name the contract.
A span wholly outside every CME trading day (the daily halt, the weekend) is `outside_session`: it
holds no bar and breaks no coverage. A span whose conditions are not yet decidable (the clock has not
passed, REST has no print past the end yet — a quiet market, a halt, a weekend — or no `/symbols` read
after `e` yet) is `pending`, retried with spacing, and fails `pending_exhausted` after
`PENDING_MAX_S`. Spans of a root are decided IN ORDER: one pending span holds the ones after it.

🔑 Bars. A verified span's REST prints become 1-minute bars (OHLC, volume, trades, aggressor volumes)
stored with the span (SQLite, `marketdata/tickstream_bars.sqlite` beside the app DB — bars, not the raw
prints of a verified span). A span that fails on
a disagreement keeps its evidence (MAR-231): at most `DIFF_MAX` differing prints and the connection that
covered it. The live tape is in memory only, so without it the missed prints are lost at the next prune. Any interval is aggregated from
the stored 1-minute bars to `marketdata/candles.py`'s windows (UTC-aligned intraday, the CME trading
day for `1d`). A window's status, `marketdata/candles.py` vocabulary:
  forming          the clock has not passed the window end;
  lossy            a span inside it FAILED (named in `reason`);
  ended_unproven   a span inside it is pending or was never decided (before the feed started);
  roll_partial     its 1-minute bars name more than one contract;
  closed           every in-session span inside it is verified or repaired (below) — the only status a model may read.
  closed_rest_only every in-session span inside it is verified or REST-only (below), at least one REST-only;
                   not `usable`: only the futures entry plan reads it, by name, and labels it.
A span may also be `repaired` (MAR-297, source `databento-trades`): a failed, pending or REST-only span that
a Databento `trades` read replaced, with its bars. It is offline history like `rest_only`.
A `closed` window with no print has no bar (absent is not proven quiet, even inside verified coverage).
A `lossy` or `ended_unproven` window with no stored bar is listed with null values, never omitted.
Each row gives `repaired_s`, the seconds of the window that repaired spans cover, and `sources`, every source
the bar rests on: `databento-trades` joins the TickStream source when `repaired_s` is above 0. Each row gives `failed_s`, the seconds of the window that failed spans cover (their minutes are absent),
`failed_kinds` (`failure_kind`), and `contract_doubt`, true when one of those spans failed on an identity
reason (MAR-282).

🔑 REST-only spans (owner decision 2026-10-30, `backfill`): an in-session span the verifier has passed and
left MISSING (before the feed started, or a restart gap) may be filled from REST `/ticks` alone — status
`rest_only`, never `verified`. So may a span that FAILED with a reason in `REFILLABLE`: a live connection
gap (`CONNECTION_GAPS`; owner decision 2026-10-30, option A), or the old refusal of a REST swap inside one
second (`REST_ORDER_REFUSED`). Its reason keeps the first failure. It is never written over a verified or
outside-session span, or over any other failed span (a loss the vendor reported, a roll, a disagreement
between live and REST), and
never ahead of the verifier (only before the store's newest decided span end). REST must cover it (a print
at or after its end, every row readable, no swap across seconds, history not clamped) and hold at least one
print (an empty in-session span from REST alone is not proof of a quiet market); a swap inside one
second is kept in vendor order and counted in the span's reason. The contract is the vendor's one
`/symbols` declaration; a span before its `contractSince` is not filled. NOT cross-verified with the live
tape: the window status and the source name say so.

Not here: who reads the bars (each consumer adopts them behind its own switch). Layering: `dataservices/` → `providers/` (REST
`/ticks` through the fetch the runtime passes), `marketdata/`, `config` and the standard library.
"""
from __future__ import annotations

import contextlib
import json
import logging
import sqlite3
import threading
from collections import Counter
from collections.abc import Callable, Iterable, Iterator
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

from marketdata import candles as contract
from providers.tickstream import frames
from providers.tickstream.transport import TransportError

_log = logging.getLogger(__name__)

SPAN_S = 300
#: After a span's end, the receipt clock must pass this before the live side is judged: a `realtime`
#: root's receipt lag is bounded by the book window (`dataservices/tickstream_state.BOOK_LIVE_WINDOW_S`).
LIVE_SETTLE_S = 5
#: A pending span is retried after this, doubling up to RETRY_MAX_S.
RETRY_BASE_S = 30
RETRY_MAX_S = 600
#: How long a span may stay pending (a weekend plus a holiday) before it fails `pending_exhausted`.
PENDING_MAX_S = 4 * 86_400
#: REST pages read for one span before it is `incomplete` (a 5-minute span rarely needs more than one).
MAX_PAGES = 10
PAGE_LIMIT = 10_000
#: The verified span history kept per root in the store; older rows age out (bounded storage), pruned
#: at most every PRUNE_EVERY_S.
KEEP_DAYS = 120
PRUNE_EVERY_S = 3600
#: A span that fails on a disagreement keeps at most this many differing entries (MAR-231).
DIFF_MAX = 200

REPAIRED = "repaired"
#: A span where Databento shows no trade (MAR-292). It is decided and stores no 1-minute bar.
NO_TRADES = "no_trades"
NO_TRADES_REASON = "databento-trades: no trade in the span"
STATUSES = ("verified", "rest_only", "outside_session", "failed", "pending", REPAIRED, NO_TRADES)
#: The live-coverage failures that are a CONNECTION gap — the connection ended inside the span, no one
#: connection spanned it (a reconnect), or the reconnected root was not yet measured realtime — and not
#: a loss the vendor reported, a roll or a disagreement with REST. The live side holds no evidence
#: either way, so `backfill` may refill such a failed span from REST alone (owner decision 2026-10-30,
#: option A). `LiveView.coverage` (`dataservices/tickstream_runtime.py`) returns these exact strings.
LIVE_DISCONNECT = "the connection ended before the span was fully received (disconnect)"
LIVE_NO_SINGLE_CONNECTION = "no single connection covered the span"
LIVE_NOT_REALTIME = "the root was not measured realtime from the span start on this connection"
CONNECTION_GAPS = (LIVE_DISCONNECT, LIVE_NO_SINGLE_CONNECTION, LIVE_NOT_REALTIME)
#: Before 2026-10-30 the verifier refused a REST page with ANY swap, also one inside one second. A span
#: that failed only on that holds no evidence against the data, so `backfill` may refill it too. The
#: backfill reads REST again and still stops on a swap across seconds.
REST_ORDER_REFUSED = "rest: a /ticks page was out of ascending order"
REFILLABLE = (*CONNECTION_GAPS, REST_ORDER_REFUSED)
#: `backfill`: the vendor's `/ticks` retention, the page size and the page cap of one run.
BACKFILL_DAYS = 7
BACKFILL_PAGE_LIMIT = 100_000
BACKFILL_MAX_PAGES = 120
#: The source names a reader shows.
SOURCE_VERIFIED = "tickstream-verified"
SOURCE_REST_ONLY = "tickstream-rest-only"
SOURCE_REPAIRED = "databento-trades"
_US = 1_000_000
_NS = 1_000_000_000


def span_of(ts_s: int) -> int:
    return ts_s - ts_s % SPAN_S


def in_session(s: int, e: int) -> bool:
    """True when any second of `[s, e)` lies in a CME trading day (minute steps suffice: the
    session edges, 16:00 and 17:00 CT, fall on minute boundaries)."""
    return any(contract.cme_trading_day(t) is not None for t in range(s, e, 60))


# --- REST coverage -------------------------------------------------------------------------------- #

def read_rest_span(root: str, s: int, e: int, *, fetch: Callable[..., str],
                   limit: int = PAGE_LIMIT, max_pages: int = MAX_PAGES) -> dict[str, Any]:
    """REST `/ticks` rows of `root` in `[s, e)`, and whether REST COVERS the span (condition 2).
    `status`: `covered` | `pending` (no print past the end yet) | `unavailable` (the read itself failed —
    no evidence either way) | `incomplete` (the payload refuses coverage; a reason)."""
    held: list[dict] = []
    pages = 0

    def out(status: str, reason: str) -> dict[str, Any]:
        rows = sorted((r for r in held if s * _US <= r["ts_us"] < e * _US), key=lambda r: r["ts_us"])
        swaps = sum("out_of_order_in_second" in r["flags"] for r in rows)
        return {"status": status, "reason": reason, "rows": rows, "pages": pages, "swaps_in_second": swaps}

    start = s
    while pages < max_pages:
        try:
            body = fetch(root, start, limit=limit)
        except TransportError as exc:
            return out("unavailable", str(exc))
        except Exception as exc:  # noqa: BLE001 — anything else: its type only
            return out("unavailable", f"ticks read failed ({type(exc).__name__})")
        pages += 1
        try:
            page = frames.parse_ticks_page(json.loads(body))
        except (TypeError, ValueError):
            return out("incomplete", "a /ticks page was not JSON")
        if page["kind"] != "ticks_page":
            return out("incomplete", "a /ticks page had no tick list")
        if page["rejected"]:
            return out("incomplete", f"{page['rejected']} unreadable row(s)")
        if page["history_clamped"]:
            return out("incomplete", "the vendor clamped the history window")
        if "out_of_order_cross_second" in page["flags"]:
            return out("incomplete", "a /ticks page went back across a second")
        new = frames.merge_tick_pages(held, page["rows"])
        held.extend(new)
        if any(r["ts_us"] >= e * _US for r in page["rows"]):
            return out("covered", "a print at or after the span end was read")
        if page["truncated"] is False or (page["truncated"] is None and len(page["rows"]) < limit):
            return out("pending", "the vendor has no print past the span end yet")
        if not new or not page["rows"]:
            return out("incomplete", "a page added no new print (one second holds more than a page)")
        start = max(r["ts_us"] for r in held) // _US
    return out("incomplete", f"page cap ({max_pages}) reached before the span end")


#: The identity reasons of `identity_for_span`. A span that failed on one of them, or on the pending one
#: after `PENDING_MAX_S`, leaves the contract of its minutes in doubt (`contract_doubt`).
ID_NO_CONTRACT = "a live print has no declared contract"
ID_TWO_EPOCHS = "live prints of more than one contract epoch (a roll)"
ID_NOT_DECLARED = "the prints' declaration is not in the /symbols history"
ID_NONE_IN_FORCE = "no declaration in force at the span start"
ID_OBSERVED_LATE = "no /symbols read at or before the span start names the contract"
ID_ROLL = "another contract epoch took effect before the span end (a roll)"
ID_UNCONFIRMED = "no /symbols read at or after the span end confirms the declaration yet"
IDENTITY_FAILURES = (ID_NO_CONTRACT, ID_TWO_EPOCHS, ID_NOT_DECLARED, ID_NONE_IN_FORCE, ID_OBSERVED_LATE, ID_ROLL)
PENDING_EXHAUSTED = "pending_exhausted: "


def contract_doubt(reason: str | None) -> bool:
    """Whether a failed span's reason puts the contract of the span in doubt (an identity failure)."""
    r = reason or ""
    if r.startswith(PENDING_EXHAUSTED):
        r = r[len(PENDING_EXHAUSTED):]
    return r in IDENTITY_FAILURES or r == ID_UNCONFIRMED


def empty_failed(live_prints: int | None, rest_prints: int | None) -> bool:
    """Whether a failed span has no live print and no REST print. Only such a span may become `no_trades`.
    The store and the Databento span repair both use this rule, so they cannot differ."""
    return not live_prints and not rest_prints


def _has_bars(c: Any, root: str, start_s: int, end_s: int) -> bool:
    return c.execute("SELECT 1 FROM bars_1m WHERE root=? AND start_s >= ? AND start_s < ? LIMIT 1",
                     (root, start_s, end_s)).fetchone() is not None


#: The kind of a failed span, from its reason (MAR-282). `upstream_gap`: the vendor's feed frame (TickStream
#: support, 2026-11-23: an upstream session dropped, prints can be missing, and REST `/ticks` holds the same
#: prints, so it cannot fill the gap).
UPSTREAM_LOSS = "a loss event during the span (upstream_feed_changed)"
FAILURE_KINDS = ("upstream_gap", "connection_gap", "loss_event", "disagreement", "rest", "identity", "other")
#: The reason prefix of every vendor loss event (`upstream_feed_changed` and the others).
LOSS_EVENT_PREFIX = "a loss event during the span"
#: The note that a span refilled by the archive import carries, followed by the reason of the failed span
#: it replaced. A reader finds a refilled loss-event span by it (`tickstream_daily`, MAR-292).
REFILLED_NOTE = "; refilled a failed span: "


def archive_refillable(reason: str | None) -> bool:
    """Whether the archive import may replace a FAILED span with this reason (owner decisions 2026-11-26,
    MAR-292): a connection gap, a REST order refusal (`REFILLABLE`, as `backfill`), or a vendor loss event.
    A loss event keeps its cause in the refilled span's reason (`REFILLED_NOTE`): TickStream support
    (2026-11-23) says its missing prints are not in REST either, so the day is marked, never claimed whole.
    A disagreement between live and REST, a roll or an identity doubt is never refilled."""
    r = reason or ""
    if r.startswith(PENDING_EXHAUSTED):
        r = r[len(PENDING_EXHAUSTED):]
    return r in REFILLABLE or r.startswith(LOSS_EVENT_PREFIX)


def failure_kind(reason: str | None) -> str:
    """One of `FAILURE_KINDS` for a failed span's reason. The live coverage names only the first loss of a
    span, so a span with an earlier loss of another kind is not labelled `upstream_gap`."""
    r = reason or ""
    if r.startswith(PENDING_EXHAUSTED):
        r = r[len(PENDING_EXHAUSTED):]
    if contract_doubt(r):
        return "identity"
    if r == UPSTREAM_LOSS:
        return "upstream_gap"
    if r in CONNECTION_GAPS:
        return "connection_gap"
    if r.startswith("a loss event during the span"):
        return "loss_event"
    if r.startswith("live and REST disagree"):
        return "disagreement"
    if r.startswith("rest: "):
        return "rest"
    return "other"


# --- identity re-confirmed after the fact --------------------------------------------------------- #

def identity_for_span(table: dict[tuple[str, int], int], epochs: set[tuple[str | None, int | None]],
                      s: int, e: int, observed: frozenset[tuple[str, int]] = frozenset()) -> tuple[str, Any]:
    """Condition 4. `table`: every READABLE `/symbols` declaration seen for the root, as
    (contract, contractSince) → the newest second it was observed at. `epochs`: the (contract, since)
    the live prints of the span were tagged with at receipt. Returns ("ok", (contract, since)),
    ("pending", reason) or ("failed", reason).

    The span's epoch is confirmed when a read at or after `e` still declared it, or when a later epoch
    the vendor declared took effect at or after `e` (the old one held until then). Any other epoch that
    took effect before `e` and after the span's own is a roll the live tags may have missed: failed.

    `observed`: the keys whose `since` is the runtime's FIRST read of the contract, not a vendor date
    (the two-read rule, owner decision 2026-11-19, MAR-225). Such an epoch holds for a span only when a
    read at or before `s` and a read at or after `e` name the contract. A later observed epoch confirms
    nothing: the roll took place at an unknown second before its first read."""
    if any(c is None for c, _ in epochs):
        return "failed", ID_NO_CONTRACT
    if len(epochs) > 1:
        return "failed", ID_TWO_EPOCHS
    if epochs:
        epoch = next(iter(epochs))
        if epoch not in table:
            return "failed", ID_NOT_DECLARED
    else:
        in_force = [k for k in table if k[1] <= s]
        if not in_force:
            return "failed", ID_NONE_IN_FORCE
        epoch = max(in_force, key=lambda k: (k[1], table[k]))
    if epoch in observed and epoch[1] > s:
        return "failed", ID_OBSERVED_LATE
    others = [k for k in table if k != epoch]
    if any(epoch[1] < k[1] < e for k in others) or any(k[1] == epoch[1] for k in others):
        return "failed", ID_ROLL
    if table[epoch] >= e or any(k[1] >= e and k not in observed for k in others):
        return "ok", epoch
    return "pending", ID_UNCONFIRMED


# --- agreement ------------------------------------------------------------------------------------ #

def _key(price: Decimal, size: Decimal, side: str | None) -> tuple:
    return (price.normalize(), size.normalize(), side)


def _per_second(live: Iterable[dict[str, Any]],
                rest: Iterable[dict[str, Any]]) -> tuple[dict[int, Counter], dict[int, Counter]]:
    by_live: dict[int, Counter] = {}
    by_rest: dict[int, Counter] = {}
    for p in live:
        by_live.setdefault(p["ts_s"], Counter())[_key(p["price"], p["size"], p["side"])] += 1
    for r in rest:
        by_rest.setdefault(r["ts_us"] // _US, Counter())[_key(r["price"], r["size"], r["side"])] += 1
    return by_live, by_rest


def compare(live: Iterable[dict[str, Any]], rest: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """Per vendor second, the multiset of (price, size, side) on both sides (condition 3)."""
    by_live, by_rest = _per_second(live, rest)
    differ = sorted(sec for sec in set(by_live) | set(by_rest) if by_live.get(sec) != by_rest.get(sec))
    return {"agree": not differ, "seconds_differ": len(differ), "first_differ_s": differ[0] if differ else None,
            "live_prints": sum(sum(c.values()) for c in by_live.values()),
            "rest_prints": sum(sum(c.values()) for c in by_rest.values())}


def _plain(d: Decimal) -> str:
    return format(d, "f")


def differences(live: list[dict[str, Any]], rest: list[dict[str, Any]], *,
                limit: int = DIFF_MAX) -> dict[str, Any]:
    """The prints that one side has and the other side does not have, per vendor second (MAR-231).
    An entry gives the second, the side that has the extra prints, the (price, size, side) key and the
    count. It also gives the REST microsecond stamps of that key in that second. The vendor documents no
    trade ID, so the stamps do not tell which of several identical REST rows the live side did not get.
    At most `limit` entries are kept, in second order. `truncated` tells when more were found."""
    by_live, by_rest = _per_second(live, rest)
    stamps: dict[tuple, list[int]] = {}
    for r in rest:
        stamps.setdefault((r["ts_us"] // _US, _key(r["price"], r["size"], r["side"])), []).append(r["ts_us"])
    entries: list[dict[str, Any]] = []
    for sec in sorted(set(by_live) | set(by_rest)):
        lc, rc = by_live.get(sec, Counter()), by_rest.get(sec, Counter())
        for only_in, extra in (("rest", rc - lc), ("live", lc - rc)):
            for key in sorted(extra, key=lambda k: (k[0], k[1], k[2] or "")):
                price, size, side = key
                entries.append({"second": sec, "only_in": only_in, "price": _plain(price), "size": _plain(size),
                                "side": side, "count": extra[key], "rest_ts_us": sorted(stamps.get((sec, key), []))})
    return {"truncated": len(entries) > limit, "entries": entries[:limit]}


def minute_bars(rows: Iterable[dict[str, Any]], contract_code: str) -> list[dict[str, Any]]:
    """REST rows (ascending) → 1-minute bars: OHLC, volume, trades, buy/sell aggressor volume."""
    out: dict[int, dict[str, Any]] = {}
    for r in rows:
        start = (r["ts_us"] // _US) // 60 * 60
        b = out.get(start)
        price, size = r["price"], r["size"]
        if b is None:
            b = out[start] = {"start_s": start, "contract": contract_code, "open": price, "high": price,
                              "low": price, "close": price, "volume": Decimal(0), "trades": 0,
                              "buy_volume": Decimal(0), "sell_volume": Decimal(0)}
        b["high"], b["low"], b["close"] = max(b["high"], price), min(b["low"], price), price
        b["volume"] += size
        b["trades"] += 1
        if r.get("side") == "buy":
            b["buy_volume"] += size
        elif r.get("side") == "sell":
            b["sell_volume"] += size
    return [out[k] for k in sorted(out)]


# --- the store ------------------------------------------------------------------------------------ #

def default_path() -> Path:
    from config import get_settings
    return Path(get_settings().db_path).parent / "marketdata" / "tickstream_bars.sqlite"


class BarStore:
    """Spans and 1-minute bars per root. Thread-safe; one connection per call."""

    def __init__(self, path: Path | str) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        with self._connect() as c:
            c.executescript("""
                CREATE TABLE IF NOT EXISTS spans (
                    root TEXT NOT NULL, start_s INTEGER NOT NULL, end_s INTEGER NOT NULL,
                    status TEXT NOT NULL, reason TEXT, contract TEXT, contract_since_s INTEGER,
                    live_prints INTEGER, rest_prints INTEGER, decided_at_s INTEGER NOT NULL,
                    PRIMARY KEY (root, start_s));
                CREATE TABLE IF NOT EXISTS bars_1m (
                    root TEXT NOT NULL, start_s INTEGER NOT NULL, contract TEXT NOT NULL,
                    open TEXT NOT NULL, high TEXT NOT NULL, low TEXT NOT NULL, close TEXT NOT NULL,
                    volume TEXT NOT NULL, trades INTEGER NOT NULL,
                    buy_volume TEXT NOT NULL, sell_volume TEXT NOT NULL,
                    PRIMARY KEY (root, start_s));
                CREATE TABLE IF NOT EXISTS span_evidence (
                    root TEXT NOT NULL, start_s INTEGER NOT NULL, evidence TEXT NOT NULL,
                    PRIMARY KEY (root, start_s));
                CREATE TABLE IF NOT EXISTS roll_heads (
                    root TEXT NOT NULL, day TEXT NOT NULL, contract TEXT NOT NULL,
                    start_s INTEGER NOT NULL, end_s INTEGER NOT NULL, trades INTEGER NOT NULL,
                    source TEXT NOT NULL, recorded_at_s INTEGER NOT NULL,
                    PRIMARY KEY (root, day));
                CREATE TABLE IF NOT EXISTS roll_heads_1m (
                    root TEXT NOT NULL, start_s INTEGER NOT NULL, contract TEXT NOT NULL,
                    open TEXT NOT NULL, high TEXT NOT NULL, low TEXT NOT NULL, close TEXT NOT NULL,
                    volume TEXT NOT NULL, trades INTEGER NOT NULL,
                    buy_volume TEXT NOT NULL, sell_volume TEXT NOT NULL,
                    PRIMARY KEY (root, contract, start_s));
            """)

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.path, timeout=10)

    def record(self, root: str, span: dict[str, Any], bars: list[dict[str, Any]]) -> None:
        """One decided span (never `pending`) and its bars, in one transaction. A span is decided
        once: a repeated decision for the same start is ignored (idempotent, first wins)."""
        if span["status"] == "pending":
            raise ValueError("a pending span is not stored")
        with self._lock, self._connect() as c:
            self._insert(c, root, span, bars)

    def record_batch(self, root: str, items: list[tuple[dict[str, Any], list[dict[str, Any]]]]) -> int:
        """Several decided spans and their bars in ONE transaction (the archive import writes one
        session at a time). The same first-wins rule as `record`: a stored span and its bars are kept.
        Any failure rolls the whole batch back. Returns the number of spans inserted."""
        if any(span["status"] == "pending" for span, _ in items):
            raise ValueError("a pending span is not stored")
        with self._lock, self._connect() as c:
            return sum(self._insert(c, root, span, bars) for span, bars in items)

    @staticmethod
    def _insert(c: sqlite3.Connection, root: str, span: dict[str, Any], bars: list[dict[str, Any]]) -> int:
        cur = c.execute(
            "INSERT OR IGNORE INTO spans VALUES (?,?,?,?,?,?,?,?,?,?)",
            (root, span["start_s"], span["end_s"], span["status"], span.get("reason"),
             span.get("contract"), span.get("contract_since_s"), span.get("live_prints"),
             span.get("rest_prints"), span["decided_at_s"]))
        if cur.rowcount and span["status"] in ("verified", "rest_only", REPAIRED):
            c.executemany(
                "INSERT OR IGNORE INTO bars_1m VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                [(root, b["start_s"], b["contract"], str(b["open"]), str(b["high"]), str(b["low"]),
                  str(b["close"]), str(b["volume"]), b["trades"], str(b["buy_volume"]),
                  str(b["sell_volume"])) for b in bars])
        if cur.rowcount and span.get("evidence") is not None:
            c.execute("INSERT OR IGNORE INTO span_evidence VALUES (?,?,?)",
                      (root, span["start_s"], json.dumps(span["evidence"], sort_keys=True)))
        return cur.rowcount

    def evidence(self, root: str, start_s: int) -> dict[str, Any] | None:
        """The stored evidence of a span that failed on a disagreement (MAR-231), or None."""
        with self._connect() as c:
            row = c.execute("SELECT evidence FROM span_evidence WHERE root=? AND start_s=?",
                            (root, start_s)).fetchone()
        return json.loads(row[0]) if row else None

    def failed_refillable(self, root: str, start_s: int, end_s: int) -> dict[int, str]:
        """The FAILED spans in `[start_s, end_s)` that the archive import may refill (`archive_refillable`):
        start → reason."""
        with self._connect() as c:
            rows = c.execute("SELECT start_s, reason FROM spans WHERE root=? AND status='failed' AND end_s > ? "
                             "AND start_s < ?", (root, start_s, end_s)).fetchall()
        return {s: r for s, r in rows if archive_refillable(r)}

    def refill_batch(self, root: str, items: list[tuple[dict[str, Any], list[dict[str, Any]]]]) -> int:
        """The archive import's write (MAR-292): in ONE transaction, a span with no stored row is inserted
        as `record_batch` does, and a stored FAILED span whose reason is `archive_refillable` becomes the
        given `rest_only` span. Its reason keeps the old one after `REFILLED_NOTE`. Every other stored span
        and its bars stay as they are. Any failure rolls the whole batch back. Returns the spans written."""
        if any(span["status"] != "rest_only" for span, _ in items):
            raise ValueError("the archive import writes rest_only spans only")
        written = 0
        with self._lock, self._connect() as c:
            for span, bars in items:
                row = c.execute("SELECT status, reason FROM spans WHERE root=? AND start_s=?",
                                (root, span["start_s"])).fetchone()
                if row is None:
                    written += self._insert(c, root, span, bars)
                    continue
                status, old_reason = row
                if status != "failed" or not archive_refillable(old_reason):
                    continue
                c.execute(
                    "UPDATE spans SET status=?, reason=?, contract=?, contract_since_s=?, live_prints=?, "
                    "rest_prints=?, decided_at_s=? WHERE root=? AND start_s=? AND status='failed'",
                    (span["status"], f"{span.get('reason') or ''}{REFILLED_NOTE}{old_reason}", span.get("contract"),
                     span.get("contract_since_s"), span.get("live_prints"), span.get("rest_prints"),
                     span["decided_at_s"], root, span["start_s"]))
                c.executemany(
                    "INSERT OR IGNORE INTO bars_1m VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    [(root, b["start_s"], b["contract"], str(b["open"]), str(b["high"]), str(b["low"]),
                      str(b["close"]), str(b["volume"]), b["trades"], str(b["buy_volume"]),
                      str(b["sell_volume"])) for b in bars])
                written += 1
        return written

    def repair_batch(self, root: str, items: list[tuple[dict[str, Any], list[dict[str, Any]]]], *,
                     expected: dict[int, str | None]) -> dict[str, list[int]]:
        """The Databento span repair's write (MAR-297): in ONE transaction, each given `repaired` span replaces
        the stored row and the bars of its span. It writes only when the stored status equals
        `expected[start_s]` (the status the plan saw, None for no row, a missing key is a ValueError) and is `failed`, `pending`, `rest_only`
        or absent. Any other span stays as it is, and its `start_s` goes to `changed`. A verified,
        outside-session or repaired span is never written over. Any failure rolls the whole batch back.
        A `no_trades` item (MAR-292) has no bar. It writes over no row, a `pending` row or an empty `failed` row.
        An empty `failed` row has no live or REST prints and no stored bar in its span.
        Any other `failed` row and any `rest_only` span stay, because TickStream saw prints there.
        Returns the `start_s` values as `{"written": [...], "changed": [...]}`."""
        if any(span["status"] not in (REPAIRED, NO_TRADES) for span, _ in items):
            raise ValueError("the span repair writes repaired or no_trades spans only")
        if any(span["status"] == NO_TRADES and bars for span, bars in items):
            raise ValueError("a no_trades span stores no bar")
        for span, bars in items:
            start_s, end_s = span["start_s"], span["end_s"]
            if start_s % SPAN_S or end_s != start_s + SPAN_S:
                raise ValueError(f"span {start_s} is not one aligned {SPAN_S}s span")
            if start_s not in expected:
                raise ValueError(f"span {start_s} has no expected status")
            if any(not start_s <= b["start_s"] < end_s for b in bars):
                raise ValueError(f"a bar lies outside span {start_s}")
        out: dict[str, list[int]] = {"written": [], "changed": []}
        with self._lock, self._connect() as c:
            c.execute("BEGIN IMMEDIATE")      # hold the write lock from the first read
            for span, bars in items:
                start_s = span["start_s"]
                row = c.execute("SELECT status, live_prints, rest_prints, reason FROM spans WHERE root=? AND start_s=?",
                                (root, start_s)).fetchone()
                status = row[0] if row else None
                if span["status"] == NO_TRADES:
                    allowed = (None, "pending", "failed")
                else:
                    allowed = ("failed", "pending", "rest_only", None)
                failed_ok = (status != "failed" or span["status"] != NO_TRADES) or (
                    empty_failed(row[1], row[2]) and not contract_doubt(row[3])
                    and not _has_bars(c, root, start_s, span["end_s"]))
                if status != expected[start_s] or status not in allowed or not failed_ok:
                    out["changed"].append(start_s)
                    continue
                c.execute("DELETE FROM bars_1m WHERE root=? AND start_s >= ? AND start_s < ?",
                          (root, start_s, span["end_s"]))
                c.execute("DELETE FROM spans WHERE root=? AND start_s=?", (root, start_s))
                self._insert(c, root, span, bars)
                out["written"].append(start_s)
        return out

    def has_bars(self, root: str, start_s: int, end_s: int) -> bool:
        """Whether a bar is stored in `[start_s, end_s)`."""
        with self._connect() as c:
            return _has_bars(c, root, start_s, end_s)

    def record_roll_head(self, root: str, head: dict[str, Any], bars: list[dict[str, Any]]) -> bool:
        """The head of a roll day (MAR-297): the new contract's bars from the session start to the roll
        point. The row and its bars go in ONE transaction. A stored head is never replaced. That call returns False.
        A head with no trades, no bar, a bar outside `[start_s, end_s)` or a bar of another contract
        is a ValueError. Then nothing is written."""
        if head["trades"] <= 0:
            raise ValueError("a roll head with no trades is not stored")
        if not bars:
            raise ValueError("a roll head needs at least one bar")
        if any(not head["start_s"] <= b["start_s"] < head["end_s"] for b in bars):
            raise ValueError("a roll head bar lies outside the head")
        if any(b["contract"] != head["contract"] for b in bars):
            raise ValueError("a roll head bar names another contract")
        with self._lock, self._connect() as c:
            cur = c.execute(
                "INSERT OR IGNORE INTO roll_heads VALUES (?,?,?,?,?,?,?,?)",
                (root, head["day"], head["contract"], head["start_s"], head["end_s"], head["trades"],
                 SOURCE_REPAIRED, head["recorded_at_s"]))
            if cur.rowcount:
                c.executemany(
                    "INSERT INTO roll_heads_1m VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    [(root, b["start_s"], b["contract"], str(b["open"]), str(b["high"]), str(b["low"]),
                      str(b["close"]), str(b["volume"]), b["trades"], str(b["buy_volume"]),
                      str(b["sell_volume"])) for b in bars])
            return bool(cur.rowcount)

    def roll_head(self, root: str, day: str) -> dict[str, Any] | None:
        """The stored roll head of a day, or None. An old store without the table answers None."""
        try:
            with self._connect() as c:
                row = c.execute("SELECT day, contract, start_s, end_s, trades, source, recorded_at_s "
                                "FROM roll_heads WHERE root=? AND day=?", (root, day)).fetchone()
        except sqlite3.OperationalError as e:
            if "no such table" in str(e):
                return None
            raise
        keys = ("day", "contract", "start_s", "end_s", "trades", "source", "recorded_at_s")
        return dict(zip(keys, row, strict=True)) if row else None

    def roll_head_bars(self, root: str, contract: str, start_s: int, end_s: int) -> list[dict[str, Any]]:
        """The head bars of one contract in `[start_s, end_s)`, in the shape of `bars`. An old store
        without the table answers an empty list."""
        try:
            with self._connect() as c:
                rows = c.execute("SELECT start_s, contract, open, high, low, close, volume, trades, buy_volume, "
                                 "sell_volume FROM roll_heads_1m WHERE root=? AND contract=? AND start_s >= ? "
                                 "AND start_s < ? ORDER BY start_s", (root, contract, start_s, end_s)).fetchall()
        except sqlite3.OperationalError as e:
            if "no such table" in str(e):
                return []
            raise
        keys = ("start_s", "contract", "open", "high", "low", "close", "volume", "trades", "buy_volume",
                "sell_volume")
        out = []
        for r in rows:
            d = dict(zip(keys, r, strict=True))
            for k in ("open", "high", "low", "close", "volume", "buy_volume", "sell_volume"):
                d[k] = Decimal(d[k])
            out.append(d)
        return out

    def refill(self, root: str, span: dict[str, Any], bars: list[dict[str, Any]]) -> bool:
        """Replace a FAILED span whose reason is in `REFILLABLE` with a `rest_only` span and its bars, in
        one transaction (`backfill`). Any other stored span stays as it is: False."""
        if span["status"] != "rest_only":
            raise ValueError("only a rest_only span refills a failed span")
        with self._lock, self._connect() as c:
            cur = c.execute(
                "UPDATE spans SET status=?, reason=?, contract=?, contract_since_s=?, live_prints=?, "
                "rest_prints=?, decided_at_s=? WHERE root=? AND start_s=? AND status='failed' AND reason IN "
                f"({','.join('?' * len(REFILLABLE))})",
                (span["status"], span.get("reason"), span.get("contract"), span.get("contract_since_s"),
                 span.get("live_prints"), span.get("rest_prints"), span["decided_at_s"], root,
                 span["start_s"], *REFILLABLE))
            if cur.rowcount:
                c.executemany(
                    "INSERT OR IGNORE INTO bars_1m VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    [(root, b["start_s"], b["contract"], str(b["open"]), str(b["high"]), str(b["low"]),
                      str(b["close"]), str(b["volume"]), b["trades"], str(b["buy_volume"]),
                      str(b["sell_volume"])) for b in bars])
            return bool(cur.rowcount)

    def last_span_end(self, root: str) -> int | None:
        with self._connect() as c:
            row = c.execute("SELECT MAX(end_s) FROM spans WHERE root=?", (root,)).fetchone()
        return row[0] if row and row[0] is not None else None

    def last_live_span_end(self, root: str) -> int | None:
        """The newest end of a span the LIVE verifier decided (any status but `rest_only`, `repaired` or
        `no_trades`). Those three come from an offline read and own no time. So an offline decision never moves
        the live frontier."""
        with self._connect() as c:
            row = c.execute("SELECT MAX(end_s) FROM spans WHERE root=? AND status NOT IN ('rest_only', 'repaired', "
                            "'no_trades')", (root,)).fetchone()
        return row[0] if row and row[0] is not None else None

    def newest_identity(self, root: str) -> tuple[str, int | None] | None:
        """The (contract, contract_since_s) of the newest verified or REST-only span that names a
        contract, or None."""
        with self._connect() as c:
            row = c.execute("SELECT contract, contract_since_s FROM spans WHERE root=? AND contract IS NOT NULL "
                            "AND status IN ('verified', 'rest_only') ORDER BY end_s DESC LIMIT 1",
                            (root,)).fetchone()
        return (row[0], row[1]) if row else None

    def declared_runs(self, root: str) -> list[dict[str, Any]]:
        """Each (contract, contract_since_s) that the live verifier confirmed on a `verified` span, with the
        newest end of such a span. A verified span needs a `/symbols` read after its end that names the
        same declaration (module docstring, condition 4). The archive import reads this (MAR-232)."""
        with self._connect() as c:
            rows = c.execute("SELECT contract, contract_since_s, MAX(end_s) FROM spans WHERE root=? AND "
                             "status='verified' AND contract IS NOT NULL AND contract_since_s IS NOT NULL "
                             "GROUP BY contract, contract_since_s ORDER BY contract_since_s", (root,)).fetchall()
        return [{"contract": r[0], "contract_since_s": r[1], "confirmed_through_s": r[2]} for r in rows]

    def spans(self, root: str, start_s: int, end_s: int) -> list[dict[str, Any]]:
        with self._connect() as c:
            rows = c.execute("SELECT start_s, end_s, status, reason, contract FROM spans WHERE root=? "
                             "AND end_s > ? AND start_s < ? ORDER BY start_s", (root, start_s, end_s)).fetchall()
        return [dict(zip(("start_s", "end_s", "status", "reason", "contract"), r, strict=True)) for r in rows]

    def bars(self, root: str, start_s: int, end_s: int) -> list[dict[str, Any]]:
        with self._connect() as c:
            rows = c.execute("SELECT start_s, contract, open, high, low, close, volume, trades, buy_volume, "
                             "sell_volume FROM bars_1m WHERE root=? AND start_s >= ? AND start_s < ? "
                             "ORDER BY start_s", (root, start_s, end_s)).fetchall()
        keys = ("start_s", "contract", "open", "high", "low", "close", "volume", "trades", "buy_volume",
                "sell_volume")
        out = []
        for r in rows:
            d = dict(zip(keys, r, strict=True))
            for k in ("open", "high", "low", "close", "volume", "buy_volume", "sell_volume"):
                d[k] = Decimal(d[k])
            out.append(d)
        return out

    def counts(self, root: str) -> dict[str, int]:
        with self._connect() as c:
            rows = c.execute("SELECT status, COUNT(*) FROM spans WHERE root=? GROUP BY status", (root,)).fetchall()
        return dict(rows)

    def prune(self, before_s: int) -> None:
        """Drop the live verifier's spans and bars older than `before_s` (KEEP_DAYS of them). A `rest_only`
        span is the archive import's or the backfill's whole-day history (MAR-118): it and its bars stay,
        whatever their age. A `repaired` span (MAR-297) and a `no_trades` span (MAR-292) stay the same way. The
        operator bounds that history by what the import is asked for."""
        with self._lock, self._connect() as c:
            c.execute("DELETE FROM spans WHERE end_s <= ? AND status NOT IN ('rest_only', 'repaired', 'no_trades')",
                      (before_s,))
            c.execute(
                "DELETE FROM bars_1m WHERE start_s < ? AND NOT EXISTS (SELECT 1 FROM spans s WHERE "
                "s.root = bars_1m.root AND s.status IN ('rest_only', 'repaired') AND s.start_s <= bars_1m.start_s "
                "AND bars_1m.start_s < s.end_s)", (before_s,))
            c.execute("DELETE FROM span_evidence WHERE NOT EXISTS (SELECT 1 FROM spans s WHERE "
                      "s.root = span_evidence.root AND s.start_s = span_evidence.start_s)")


class _Held:
    """The one connection of a `read_snapshot`: a `with` block neither commits nor closes it."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn

    def __enter__(self) -> sqlite3.Connection:
        return self.conn

    def __exit__(self, *exc: object) -> bool:
        return False


@contextlib.contextmanager
def read_snapshot(path: Path | str) -> Iterator[BarStore | None]:
    """A READ-ONLY view of an EXISTING store for the owner research snapshot (Gate A).

    Every read of the view runs inside ONE SQLite read transaction, so the spans and bars it returns
    are one consistent state while the verifier writes. It never creates the file, a directory or a
    table: an absent file yields None. Its write methods fail (the connection is `mode=ro`)."""
    p = Path(path)
    if not p.is_file():
        yield None
        return
    conn = sqlite3.connect(f"{p.resolve().as_uri()}?mode=ro", uri=True, timeout=10,
                           isolation_level=None)
    try:
        conn.execute("BEGIN")
        store = BarStore.__new__(BarStore)
        store.path, store._lock = p, threading.Lock()
        store._connect = lambda: _Held(conn)   # type: ignore[method-assign]
        yield store
    finally:
        conn.close()


# --- the verifier (driven by the feed runtime) ---------------------------------------------------- #

class Verifier:
    """Decides each root's spans in order. `live` is the runtime's view (see `LiveView` in
    `dataservices/tickstream_runtime.py`): coverage facts, the live prints of a span, and the
    `/symbols` declarations. Everything that reaches the store went through `decide`."""

    def __init__(self, roots: list[str], store: BarStore, *, fetch: Callable[..., str]) -> None:
        self.roots = list(roots)
        self.store = store
        self.fetch = fetch
        self.next_s: dict[str, int | None] = {r: None for r in roots}
        self.retry_at_s: dict[str, int] = {r: 0 for r in roots}
        self.attempts: dict[str, int] = {r: 0 for r in roots}
        self.pending: dict[str, dict[str, Any] | None] = {r: None for r in roots}
        self.decided: dict[str, Counter] = {r: Counter() for r in roots}
        self.rest_reads = 0
        self.store_failures = 0
        self.pruned_at_s = 0

    def step(self, live: Any, now_s: int) -> None:
        for root in self.roots:
            for _ in range(12):                          # bounded work per root per step
                if not self._one(root, live, now_s):
                    break
        if now_s - self.pruned_at_s >= PRUNE_EVERY_S:    # bounded storage: KEEP_DAYS of spans and bars
            self.pruned_at_s = now_s
            try:
                self.store.prune(now_s - KEEP_DAYS * 86_400)
            except Exception as exc:  # noqa: BLE001 — retried at the next prune time
                self.store_failures += 1
                _log.warning("tickstream bars: prune failed (%s)", type(exc).__name__)

    def _backoff(self, root: str, now_s: int) -> None:
        self.attempts[root] += 1
        self.retry_at_s[root] = now_s + min(RETRY_MAX_S, RETRY_BASE_S * 2 ** min(self.attempts[root] - 1, 10))

    def _one(self, root: str, live: Any, now_s: int) -> bool:
        """Decide the root's next span if it can; True when one was decided (another may follow)."""
        if now_s < self.retry_at_s[root]:
            return False
        s = self.next_s[root]
        if s is None:
            first = live.coverage_start_s(root)
            if first is None:
                return False
            try:
                stored = self.store.last_span_end(root)
            except Exception as exc:  # noqa: BLE001 — a store fault backs off; it never re-reads REST at once
                self.store_failures += 1
                _log.warning("tickstream bars: store read failed (%s)", type(exc).__name__)
                self._backoff(root, now_s)
                return False
            s = max(span_of(first) + SPAN_S, stored or 0)
            self.next_s[root] = s
        e = s + SPAN_S
        if now_s < e + LIVE_SETTLE_S:                    # not ended yet: wait, no attempt counted
            self.retry_at_s[root] = e + LIVE_SETTLE_S
            return False
        span = self.decide(root, s, e, live, now_s)
        if span["status"] == "pending":
            self.pending[root] = span
            self._backoff(root, now_s)
            if now_s - e <= PENDING_MAX_S:
                return False
            span = {**span, "status": "failed", "reason": f"{PENDING_EXHAUSTED}{span['reason']}"}
        try:
            self.store.record(root, span, span.pop("bars", []))
        except Exception as exc:  # noqa: BLE001 — a store fault backs off; it never re-reads REST at once
            self.store_failures += 1
            _log.warning("tickstream bars: store write failed (%s)", type(exc).__name__)
            self._backoff(root, now_s)
            return False
        self.decided[root][span["status"]] += 1
        self.pending[root], self.attempts[root], self.retry_at_s[root] = None, 0, 0
        self.next_s[root] = e
        return True

    def decide(self, root: str, s: int, e: int, live: Any, now_s: int) -> dict[str, Any]:
        base = {"start_s": s, "end_s": e, "decided_at_s": now_s}
        if now_s < e + LIVE_SETTLE_S:
            return {**base, "status": "pending", "reason": "the span has not ended (plus the live settle time)"}
        if not in_session(s, e):
            return {**base, "status": "outside_session", "reason": "no CME trading-day second in the span"}
        cov = live.coverage(root, s, e)
        if cov is not None:
            return {**base, "status": "pending" if cov == "pending" else "failed",
                    "reason": "live coverage not yet decidable" if cov == "pending" else cov}
        prints = live.prints(root, s, e)
        verdict, detail = identity_for_span(live.declaration_table(root),
                                            {(p["contract"], p["contract_since_s"]) for p in prints}, s, e,
                                            live.observed_since(root))
        if verdict != "ok":
            return {**base, "status": verdict, "reason": detail}
        epoch = detail
        self.rest_reads += 1
        rest = read_rest_span(root, s, e, fetch=self.fetch)
        if rest["status"] != "covered":
            return {**base, "status": "pending" if rest["status"] in ("pending", "unavailable") else "failed",
                    "reason": f"rest: {rest['reason']}"}
        agreement = compare(prints, rest["rows"])
        out = {**base, "contract": epoch[0], "contract_since_s": epoch[1],
               "live_prints": agreement["live_prints"], "rest_prints": agreement["rest_prints"]}
        if not agreement["agree"]:
            # MAR-231: the live tape is in memory only. Keep which prints differ and the connection.
            evidence = {"connection": live.connection(root), **differences(prints, rest["rows"])}
            return {**out, "status": "failed", "evidence": evidence,
                    "reason": (f"live and REST disagree in {agreement['seconds_differ']} second(s), first at "
                               f"{agreement['first_differ_s']} ({agreement['live_prints']} live vs "
                               f"{agreement['rest_prints']} REST prints)")}
        reason = "live and REST agree; identity re-confirmed after the end"
        if rest["swaps_in_second"]:
            reason += (f"; {rest['swaps_in_second']} REST "
                       f"{'print is' if rest['swaps_in_second'] == 1 else 'prints are'} out of order in one second")
        return {**out, "status": "verified", "reason": reason,
                "bars": minute_bars(rest["rows"], epoch[0])}

    def status(self) -> dict[str, Any]:
        return {"span_s": SPAN_S, "rest_reads": self.rest_reads, "store_failures": self.store_failures,
                "roots": {r: {"next_span_start_s": self.next_s[r], "pending": self.pending[r],
                              "attempts": self.attempts[r], "decided_this_run": dict(self.decided[r]),
                              "stored": self.store.counts(r)} for r in self.roots}}


# --- the reader ----------------------------------------------------------------------------------- #

def trading_day_window(day: date) -> tuple[int, int] | None:
    """CME trading day `day` as a half-open UTC window (`marketdata.candles.cme_day_window`): 17:00 CT
    the evening before to 16:00 CT, which is 18:00 to 17:00 New York. None for a weekend day."""
    return contract.cme_day_window(day)


def interval_seconds(interval: str) -> int | None:
    """The length in seconds of one intraday bar interval, or None for an interval that is not one."""
    return contract.INTERVAL_S.get(interval)


def _windows(interval: str, start_s: int, end_s: int) -> list[tuple[int, int]]:
    out = []
    if interval == contract.DAILY:
        t = start_s
        seen = set()
        while t < end_s:
            day = contract.cme_trading_day(t)
            if day is not None and day not in seen:
                seen.add(day)
                w = contract.cme_day_window(day)
                if w:
                    out.append(w)
            t += 3600
        return out
    step = contract.INTERVAL_S[interval]
    t = start_s - start_s % step
    while t < end_s:
        out.append((t, t + step))
        t += step
    return out


def span_tally(spans: list[dict[str, Any]], ws: int, we: int) -> tuple[list[dict[str, Any]], int]:
    """The failed spans of the window `[ws, we)` and the count of its in-session spans with no stored
    decision (MAR-292: the daily reader serves a day with a few such spans, marked)."""
    by_start = {sp["start_s"]: sp for sp in spans}
    failed, undecided = [], 0
    for s in range(ws - ws % SPAN_S, we, SPAN_S):
        if s + SPAN_S <= ws:
            continue
        sp = by_start.get(s)
        if sp is None:
            if in_session(max(s, ws), min(s + SPAN_S, we)):
                undecided += 1
        elif sp["status"] == "failed":
            failed.append(sp)
    return failed, undecided


def window_status(spans: list[dict[str, Any]], ws: int, we: int, *, now_s: int) -> tuple[str, str]:
    """A window's status from the spans inside it (module docstring)."""
    if now_s < we:
        return "forming", "the window has not ended — display only"
    failed, undecided = span_tally(spans, ws, we)
    if failed:
        return "lossy", f"{len(failed)} span(s) failed verification (first: {failed[0]['reason']})"
    if undecided:
        return "ended_unproven", f"{undecided} in-session span(s) not verified yet (or before the feed started)"
    rest_only = sum(1 for sp in spans if sp["status"] == "rest_only" and ws <= sp["start_s"] < we)
    no_trades = sum(1 for sp in spans if sp["status"] == NO_TRADES and ws <= sp["start_s"] < we)
    note = f"; {no_trades} no_trades span(s) from Databento" if no_trades else ""
    if rest_only:
        return "closed_rest_only", (f"every in-session span is covered; {rest_only} by REST only (not "
                                    "cross-verified with the live tape), the rest verified or repaired" + note)
    if any(sp["status"] in (REPAIRED, NO_TRADES) and ws <= sp["start_s"] < we for sp in spans):
        return "closed", "every in-session span is verified or repaired from Databento trades" + note
    return "closed", "every in-session span is verified: live and REST agree, identity re-confirmed"


def _failed_in(spans: list[dict[str, Any]], ws: int, we: int) -> dict[str, Any]:
    """The seconds of the window `[ws, we)` that failed spans cover, the kinds of those failures, and
    whether one of them puts the contract in doubt. A failed span stores no 1-minute bar: these seconds
    are absent."""
    lost, kinds = 0, set()
    for sp in spans:
        if sp["status"] == "failed":
            lost += max(0, min(sp["end_s"], we) - max(sp["start_s"], ws))
            kinds.add(failure_kind(sp.get("reason")))
    return {"failed_s": lost, "failed_kinds": [k for k in FAILURE_KINDS if k in kinds],
            "contract_doubt": "identity" in kinds}


def _repaired_in(spans: list[dict[str, Any]], ws: int, we: int) -> int:
    """The seconds of the window `[ws, we)` that repaired spans cover (MAR-297)."""
    return sum(max(0, min(sp["end_s"], we) - max(sp["start_s"], ws)) for sp in spans if sp["status"] == REPAIRED)


def _sources(source: str, repaired_s: int) -> list[str]:
    """Every source a window's bar rests on: the TickStream source, and Databento when a repaired span is in it.
    A bar of repaired spans only keeps the TickStream name first, as before (MAR-297)."""
    base = SOURCE_VERIFIED if source == SOURCE_REPAIRED else source
    return [base, SOURCE_REPAIRED] if repaired_s else [base]


def _source(status: str, spans: list[dict[str, Any]], ws: int, we: int) -> str:
    """The source name of a window's bar. A `lossy` bar is REST-only when one of its spans is. A bar is
    `SOURCE_REPAIRED` when every in-session span of the window with a decision is repaired (MAR-297)."""
    decided = [sp for sp in spans if ws <= sp["start_s"] < we and sp["status"] not in ("outside_session", NO_TRADES)]
    if decided and all(sp["status"] == REPAIRED for sp in decided):
        return SOURCE_REPAIRED
    if status == "closed_rest_only" or (status == "lossy" and any(
            sp["status"] == "rest_only" and ws <= sp["start_s"] < we for sp in spans)):
        return SOURCE_REST_ONLY
    return SOURCE_VERIFIED


def failed_seconds_by_day(store: BarStore, root: str, start_s: int, end_s: int) -> dict[int, int]:
    """The seconds that failed spans of `root` cover in `[start_s, end_s)`, per UTC day (`start_s // 86400`).
    It reads the spans, so a window that `read_bars` does not list (one still forming) also counts."""
    out: dict[int, int] = {}
    for sp in store.spans(root, start_s, end_s):
        if sp["status"] == "failed":
            day = sp["start_s"] // 86_400
            out[day] = out.get(day, 0) + max(0, min(sp["end_s"], end_s) - max(sp["start_s"], start_s))
    return out


def read_bars(store: BarStore, root: str, interval: str, start_s: int, end_s: int, *,
              now_s: int) -> list[dict[str, Any]]:
    """Bars of `root` in `[start_s, end_s)` with their status; `usable` only for `closed`. Each row also
    gives `failed_s`, the seconds of the window that failed spans cover, `failed_kinds` and `contract_doubt`
    (MAR-282)."""
    if interval != contract.DAILY and interval not in contract.INTERVAL_S:
        raise ValueError(f"unknown interval {interval!r}")
    windows = _windows(interval, start_s, end_s)
    if not windows:
        return []
    lo, hi = windows[0][0], windows[-1][1]
    spans = store.spans(root, lo, hi)
    minutes = store.bars(root, lo, hi)
    out = []
    for ws, we in windows:
        rows = [b for b in minutes if ws <= b["start_s"] < we]
        inside = [sp for sp in spans if sp["end_s"] > ws and sp["start_s"] < we]
        status, reason = window_status(inside, ws, we, now_s=now_s)
        lost = _failed_in(inside, ws, we)
        repaired_s = _repaired_in(inside, ws, we)
        if not rows:
            # A window with no stored bar is listed when it is NOT proven: a failed or undecided span
            # (absent is not quiet). A `closed` or `forming` window with no print has no row.
            if status in ("lossy", "ended_unproven"):
                out.append({"root": root, "interval": interval, "start_s": ws, "end_s": we, "contract": None,
                            "open": None, "high": None, "low": None, "close": None, "volume": None,
                            "trades": None, "buy_volume": None, "sell_volume": None,
                            "status": status, "reason": reason, "usable": False,
                            "source": SOURCE_VERIFIED, "repaired_s": repaired_s,
                            "sources": _sources(SOURCE_VERIFIED, repaired_s), **lost})
            continue
        contracts = {b["contract"] for b in rows}
        if status != "forming" and len(contracts) > 1:
            status, reason = "roll_partial", "1-minute bars of more than one contract fall in this window"
        out.append({"root": root, "interval": interval, "start_s": ws, "end_s": we,
                    "contract": rows[0]["contract"] if len(contracts) == 1 else None,
                    "open": rows[0]["open"], "high": max(b["high"] for b in rows),
                    "low": min(b["low"] for b in rows), "close": rows[-1]["close"],
                    "volume": sum((b["volume"] for b in rows), Decimal(0)),
                    "trades": sum(b["trades"] for b in rows),
                    "buy_volume": sum((b["buy_volume"] for b in rows), Decimal(0)),
                    "sell_volume": sum((b["sell_volume"] for b in rows), Decimal(0)),
                    "status": status, "reason": reason, "usable": status == "closed",
                    "source": (source := _source(status, inside, ws, we)), "repaired_s": repaired_s,
                    "sources": _sources(source, repaired_s), **lost})
    return out


# --- the REST-only backfill (owner decision 2026-10-30) ------------------------------------------- #

def backfill(store: BarStore, root: str, *, fetch: Callable[..., str], fetch_symbols: Callable[[], str],
             now_s: int, days: int = BACKFILL_DAYS, limit: int = BACKFILL_PAGE_LIMIT,
             max_pages: int = BACKFILL_MAX_PAGES, observed: tuple[str, int] | None = None) -> dict[str, Any]:
    """Fill the MISSING in-session spans of `root`, and its failed spans with a reason in `REFILLABLE`,
    from REST `/ticks` alone, as `rest_only` (module docstring): from `days` back (at most the vendor's
    retention) up to the store's newest decided span end. Pages continuously by the documented rule,
    keeping only the rows of the spans it fills; a span is recorded once a print at or after its end was
    read. Stops at the first page it cannot trust; what
    was recorded before stays. Returns a summary with a fixed `reason`; never raises.

    `observed`: the live feed's two-read epoch (contract, first observed second) for a root whose
    `/symbols` row has a null `contractSince` (MAR-225). It is used only when this read names the same
    contract, and no span before its first observed second is filled."""
    from dataservices.tickstream_tape import TickstreamTapeRefused, declared_contract
    out: dict[str, Any] = {"root": root, "ok": False, "reason": None, "contract": None, "from_s": None,
                           "to_s": None, "missing": 0, "connection_gaps": 0, "recorded": 0, "refilled": 0,
                           "left_empty": 0, "pages": 0, "rows": 0, "swaps_in_second": 0}
    if isinstance(days, bool) or not isinstance(days, int) or not 1 <= days <= BACKFILL_DAYS:
        return {**out, "reason": f"days is 1..{BACKFILL_DAYS}"}
    try:
        end = store.last_span_end(root)
    except Exception as exc:  # noqa: BLE001 — a store fault: nothing read, nothing written
        return {**out, "reason": f"bar store read failed ({type(exc).__name__})"}
    if end is None:
        return {**out, "reason": "the verifier has decided no span yet: the backfill fills only spans it passed"}
    try:
        decl = declared_contract(root, fetch_symbols=fetch_symbols, continuous_root_research=observed is not None)
    except TickstreamTapeRefused as exc:
        return {**out, "reason": str(exc)}
    contract_code, since = decl["contract"], decl["contract_since_s"]
    if contract_code is None:
        if observed is None or not decl.get("declared_at_read") or decl["declared_at_read"] != observed[0]:
            return {**out, "reason": f"{root} has no contractSince and the live feed has not observed this contract"}
        contract_code, since = observed
    start = max(span_of(now_s - days * 86_400) + SPAN_S, -(-since // SPAN_S) * SPAN_S)
    out.update(contract=contract_code, from_s=start, to_s=end)
    if start >= end:
        return {**out, "ok": True, "reason": "nothing to fill: no span between the retention start and the store"}
    stored = store.spans(root, start, end)
    gaps = {sp["start_s"]: sp["reason"] for sp in stored
            if sp["status"] == "failed" and sp["reason"] in REFILLABLE}
    present = {sp["start_s"] for sp in stored} - set(gaps)
    targets = [s for s in range(start, end, SPAN_S) if s not in present and in_session(s, s + SPAN_S)]
    out["connection_gaps"] = len(gaps)
    out["missing"] = sum(1 for s in targets if s not in gaps)
    if not targets:
        return {**out, "ok": True, "reason": "nothing to fill: every in-session span is decided"}
    buf: dict[int, list[dict]] = {s: [] for s in targets}
    swaps: Counter = Counter()
    tail: list[dict] = []
    page_start = targets[0]

    def stop(reason: str) -> dict[str, Any]:            # only on a failure path
        return {**out, "ok": False, "reason": reason}

    while targets:
        if out["pages"] >= max_pages:
            return stop(f"page cap ({max_pages}) reached; {len(targets)} span(s) left missing")
        try:
            body = fetch(root, page_start, limit=limit)
        except TransportError as exc:
            return stop(str(exc))
        except Exception as exc:  # noqa: BLE001 — anything else: its type only
            return stop(f"ticks read failed ({type(exc).__name__})")
        out["pages"] += 1
        try:
            page = frames.parse_ticks_page(json.loads(body))
        except (TypeError, ValueError):
            return stop("a /ticks page was not JSON")
        if page["kind"] != "ticks_page":
            return stop("a /ticks page had no tick list")
        if page["rejected"]:
            return stop(f"{page['rejected']} unreadable row(s)")
        if page["history_clamped"]:
            return stop("the vendor clamped the history window")
        if "out_of_order_cross_second" in page["flags"]:
            return stop("a /ticks page went back across a second")
        rows = page["rows"]
        new = frames.merge_tick_pages(tail, rows)
        out["rows"] += len(new)
        for r in new:
            s = span_of(r["ts_us"] // _US)
            if s in buf:
                buf[s].append(r)
                swaps[s] += "out_of_order_in_second" in r["flags"]
        top_us = max((r["ts_us"] for r in rows), default=None)
        while targets and top_us is not None and top_us >= (targets[0] + SPAN_S) * _US:
            s = targets[0]
            span_rows = buf[s]
            if not span_rows:
                # REST alone with no print in an in-session span is not proof of a quiet market (a hole in
                # the vendor's history reads the same): the span stays missing.
                out["left_empty"] += 1
                del targets[0], buf[s]
                continue
            out["swaps_in_second"] += swaps[s]
            reason = "REST /ticks covered the span; NOT cross-verified with the live tape"
            if s in gaps:
                reason = (f"REST /ticks covered the span after it failed ({gaps[s]}); NOT cross-verified "
                          "with the live tape")
            if swaps[s]:
                reason += (f"; {swaps[s]} {'print is' if swaps[s] == 1 else 'prints are'} out of order in "
                           "one second and kept in vendor order")
            span = {"start_s": s, "end_s": s + SPAN_S, "status": "rest_only", "reason": reason,
                    "contract": contract_code, "contract_since_s": since, "live_prints": None,
                    "rest_prints": len(span_rows), "decided_at_s": now_s}
            try:
                if s in gaps:
                    out["refilled"] += store.refill(root, span, minute_bars(span_rows, contract_code))
                else:
                    store.record(root, span, minute_bars(span_rows, contract_code))
            except Exception as exc:  # noqa: BLE001 — stop: a store fault is not a vendor fault
                return stop(f"bar store write failed ({type(exc).__name__}); {len(targets)} span(s) left missing")
            del targets[0], buf[s]
            out["recorded"] += s not in gaps
        if not targets:
            break
        if page["truncated"] is False or (page["truncated"] is None and len(rows) < limit):
            return stop(f"the vendor has no print past a missing span yet; {len(targets)} span(s) left missing")
        top_s = top_us // _US if top_us is not None else page_start
        nxt = max(top_s, targets[0])
        if nxt <= page_start and not new:
            return stop("a page added no new print (one second holds more than a page)")
        tail = [r for r in tail + new if r["ts_us"] // _US == top_s] if nxt == top_s else []
        page_start = nxt
    reason = f"{out['recorded']} missing span(s) filled from REST only"
    if out["refilled"]:
        reason += f"; {out['refilled']} failed span(s) refilled from REST only"
    if out["left_empty"]:
        reason += f"; {out['left_empty']} span(s) with no REST print left missing"
    return {**out, "ok": True, "reason": reason}
