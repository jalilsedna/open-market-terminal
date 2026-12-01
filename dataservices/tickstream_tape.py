"""TickStream futures trade tape for order flow (brief 69 T6).

The one futures order-flow tape since MAR-190 group 2 (`services/orderflow.py`). Every order-flow reader
gets it: the interactive read, the verdict factor and the cached
consumers (owner decision 2026-11-10, MAR-152). The same contract as the other
trade-tape adapters (`PROVIDER_NAME`, `PER_PULL_BILLED`, `enabled()`, `trades()`), so the pure
`orderflow/` compute is unchanged.

🔑 What `trades()` serves, and what it refuses (each a `TickstreamTapeRefused` with a fixed reason —
never a partial tape presented as whole):
  * **Source:** REST `/ticks` for the root (`providers/tickstream/transport.fetch_ticks`), ascending,
    paged by the documented rule (next `start` = newest row's second; repeated rows dropped by
    the rule of `frames.merge_tick_pages`, applied to the held columns of `_Held`). The vendor keeps
    `/ticks` for 7 days: an older window is refused.
  * **Held as columns (MAR-266):** the read keeps typed columns, not one dict per row, and returns a
    `marketdata.prints.Prints`. Each item is the same dict as before.
  * **Complete for the window or refused:** a page with an unreadable row, a row earlier than a row of
    an EARLIER second before it, or a clamped history refuses the read; so does a truncated page that
    adds no row (one second holds more than a page). The window is whole when a row at or after its
    end arrives, or when the vendor marks a page `truncated: false` (it holds nothing newer). A page with no readable `truncated` flag that
    stops before the window end refuses a window that ends in the past. A window that ends in the
    future is served up to the newest print; the service labels its coverage.
  * **A row that comes back across a second, when the caller asks (owner decision 2026-11-23, MAR-238).**
    A caller that passes the list `spans_late_row` gets the archive rule of MAR-225
    (`tickstream_archive.late_spans`). Such a row is earlier than the newest row before it on its page,
    in another second. Its whole 5-minute span is removed from the tape and stays missing. The span
    start is added to the list. A truncated page that reaches the window end and holds such a row
    still refuses: the rows not sent are not proven to be after it. Without the list, such a row
    refuses the read, as before. The order-flow reads and the verdict factor do not pass the list.
  * **One contract or refused:** a root is the vendor's front contract, rolled unadjusted. One
    `/symbols` read names it (`contract`, `contractSince`); a window that starts before
    `contractSince` (it may hold the previous contract's prints) is refused, and so is a root with no
    readable declaration. Brief 65 S1's `futures_identity.admit` must admit the declared contract.
  * **A null `contractSince` (vendor: "treat null as unverified rather than as never, and fail closed"):**
    the default read refuses it, and the refusal carries `diagnosis`: what `/symbols` said and that no
    print was read. A null epoch is missing identity evidence, not proof that there are no prints.
    `continuous_root_research=True` is the separate path. It applies ONLY to a root whose epoch is null.
    It still needs one readable `/symbols` row. It still calls `futures_identity.admit`. With
    `futures_contract_identity_v2` OFF, the default, that call only records a shadow row and admits. With
    it ON and no held declaration, the call refuses (`tests/test_futures_actual_quote.py`). The rows carry `contract: None`
    and `series: continuous_root_unverified`, because the window may hold more than one contract. The path
    never invents an epoch and never tags old prints with today's expiry. A declared root ignores it.
  * **Order inside one second (owner decision 2026-10-30):** a row earlier than the row before it in the
    SAME vendor second is kept, in vendor order — never sorted — and served with `order_swapped: True`;
    the service counts and labels it. The live tape has whole seconds only, so the order inside a second
    was never verified; a swap there moves no print to another second (measured on NQ 2026-10-30: one
    such pair, 625 µs, in 140,816 rows — and it refused the whole day before this rule).
  * **Aggressor side:** the vendor's `buy` / `sell` map to `orderflow/`'s `A` / `B`; an unrecognised
    side is `N` (the compute then uses the tick rule, as for any provider).
  * **One source, stated:** REST is one receipt of the prints; nothing here cross-verifies it with the
    live tape (that is the verified-bars slice). The service labels the read so.

Layering: `dataservices/` → `providers/` and `marketdata/`; no service import.
"""
from __future__ import annotations

import json
import time
from array import array
from collections import Counter
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from dataservices import tickstream_bars as tb
from marketdata.prints import Prints
from providers.tickstream import frames
from providers.tickstream import transport as tst

PROVIDER_NAME = "tickstream"
#: Inside the existing subscription: no per-pull charge (the metering layer reads this).
PER_PULL_BILLED = False
#: The vendor's documented `/ticks` retention.
REST_DAYS = 7
PAGE_LIMIT = tst.TICKS_MAX_LIMIT
MAX_PAGES = 40
_SIDE = {"buy": "A", "sell": "B"}
_US = 1_000_000
#: The row flag of a row that comes back across a second (module docstring). It is internal.
_LATE = "late_cross_second"


#: The label of a tape whose contract the vendor did not establish (module docstring).
CONTINUOUS_ROOT = "continuous_root_unverified"


class TickstreamTapeRefused(RuntimeError):
    """The tape cannot be served whole; `str(exc)` is a fixed, secret-free reason. `diagnosis` is the
    typed evidence of an identity refusal, or None."""

    def __init__(self, reason: str, *, diagnosis: dict[str, Any] | None = None) -> None:
        super().__init__(reason)
        self.diagnosis = diagnosis


def enabled() -> bool:
    """Whether the TickStream key is set (presence only)."""
    return bool(tst.configured())


def _bounds(day: str | None, start: str | None, end: str | None) -> tuple[int, int]:
    """Whole UTC seconds `[start, end)`: a `day` is the UTC calendar day (as the other adapters read
    it); `start` / `end` are naive-UTC ISO strings."""
    def parse(v: str) -> datetime:
        d = datetime.fromisoformat(v)
        return d if d.tzinfo else d.replace(tzinfo=UTC)
    if day:
        lo = datetime.fromisoformat(day).replace(tzinfo=UTC)
        return int(lo.timestamp()), int((lo + timedelta(days=1)).timestamp())
    if not start:
        raise ValueError("provide `day` or `start`")
    lo = parse(start)
    hi = parse(end) if end else lo + timedelta(days=1)
    return int(lo.timestamp()), int(hi.timestamp())


def _diagnosis(root: str, ref: dict[str, Any]) -> dict[str, Any]:
    """Why an identity refusal happened: the vendor's own values and what was not checked."""
    return {"code": "contract_since_null" if ref.get("contract") else "contract_null", "root": root,
            "listed": True, "identity": "unverified", "contract": ref.get("contract"),
            "contract_since_s": ref.get("contract_since_s"), "subscribed": ref.get("subscribed"),
            "streaming": ref.get("streaming"), "prints_checked": False,
            "meaning": "the vendor gave no contract epoch: identity evidence is missing, and this is not "
                       "proof about prints",
            "available_paths": [
                {"path": "/watchlist/{ref} future_quote", "label": "latest root price, identity unverified, "
                 "not actionable", "needs": "an owner read"},
                {"path": "/orderflow/{symbol}?continuous_root_research=true", "label": CONTINUOUS_ROOT,
                 "needs": "the owner asks for it per read; research only, not actionable"}]}


def _number_key(d: Decimal) -> float | tuple:
    """A key that is equal for two values exactly when the two `Decimal` values are equal.

    A value with 15 significant digits or fewer is held as a float. Two such values that are not
    equal never give the same float. Any other value keeps its `Decimal` in a tagged tuple.
    """
    digits = d.as_tuple().digits
    n = len(digits)
    while n > 1 and digits[n - 1] == 0:
        n -= 1
    if n <= 15 and -290 < d.adjusted() < 290:
        return float(d)
    return ("decimal", d)


def _side_code(row: dict) -> int:
    """The served side (`A`, `B` or `N`) as one byte. The vendor side `buy`, `sell` or None maps one-to-one."""
    return ord(_SIDE.get(row.get("side"), "N"))


class _Held:
    """The held rows of one read, as columns (MAR-266). It replaces the list of parsed row dicts.

    It keeps what the page de-duplication, `_held_in_second` and the final filters need: the
    microsecond stamp, the price, the size and the side of each row, and its swap and late markers.
    `_second` gives the held rows of each whole second. A new row is compared only with the held
    rows of its own second, because a match needs the same stamp. The result is the same as
    `frames.merge_tick_pages`.
    """

    __slots__ = ("ts_us", "price", "size", "side", "swapped", "late", "_second", "_exact", "top_us")

    def __init__(self) -> None:
        self.ts_us = array("q")
        self.price = array("d")
        self.size = array("d")
        self.side = bytearray()
        self.swapped = bytearray()
        self.late = bytearray()
        self._second: dict[int, array] = {}
        self._exact: dict[int, tuple] = {}
        self.top_us: int | None = None

    def __len__(self) -> int:
        return len(self.ts_us)

    def _key(self, i: int) -> tuple:
        price, size = self._exact.get(i) or (self.price[i], self.size[i])
        return (self.ts_us[i], price, size, self.side[i])

    def merge(self, rows: list[dict]) -> list[dict]:
        """The rows of `rows` that are not already held, as `frames.merge_tick_pages(held, rows)` gives.

        A row at or before the newest held stamp is matched one-for-one against the held rows of its
        own whole second. A row that matches none is new. A row after the newest held stamp is new.
        """
        if not self.ts_us:
            return list(rows)
        last_us = self.top_us
        counts: dict[int, Counter] = {}
        out = []
        for row in rows:
            ts = row["ts_us"]
            if ts <= last_us:
                second = ts // _US
                held = counts.get(second)
                if held is None:
                    held = counts[second] = Counter(self._key(i) for i in self._second.get(second, ()))
                key = (ts, _number_key(row["price"]), _number_key(row["size"]), _side_code(row))
                if held[key] > 0:
                    held[key] -= 1
                    continue
            out.append(row)
        return out

    def extend(self, rows: list[dict]) -> None:
        for row in rows:
            i = len(self.ts_us)
            ts = row["ts_us"]
            price, size = _number_key(row["price"]), _number_key(row["size"])
            if isinstance(price, tuple) or isinstance(size, tuple):
                self._exact[i] = (price, size)
            flags = row.get("flags", ())
            self.ts_us.append(ts)
            self.price.append(float(row["price"]))
            self.size.append(float(row["size"]))
            self.side.append(_side_code(row))
            self.swapped.append(1 if "out_of_order_in_second" in flags else 0)
            self.late.append(1 if _LATE in flags else 0)
            second = self._second.get(ts // _US)
            if second is None:
                second = self._second[ts // _US] = array("q")
            second.append(i)
            self.top_us = ts if self.top_us is None else max(self.top_us, ts)


def _held_in_second(held: _Held, second: int) -> int:
    """The held rows of the whole second `second`, the newest held second. Apart from the rows marked
    `_LATE`, `held` is in ascending seconds, so the rows of the newest second are at its end. A `_LATE`
    row is in an earlier second, and the count skips it."""
    n = 0
    for i in range(len(held) - 1, -1, -1):
        if held.late[i]:
            continue
        if held.ts_us[i] // _US != second:
            break
        n += 1
    return n


def _mark_late(rows: list[dict]) -> tuple[list[dict], set[int]]:
    """The page rows, each row that comes back across a second marked `_LATE`, and the spans of those
    rows. Pure. The rule is `tickstream_archive.late_spans`: a row earlier than the newest row before
    it on the page, in another second."""
    out: list[dict] = []
    spans: set[int] = set()
    top = None
    for r in rows:
        if top is not None and r["ts_us"] < top and r["ts_us"] // _US != top // _US:
            spans.add(tb.span_of(r["ts_us"] // _US))
            r = {**r, "flags": r["flags"] | {_LATE}}
        out.append(r)
        top = r["ts_us"] if top is None else max(top, r["ts_us"])
    return out, spans


def declared_contract(root: str, *, fetch_symbols=tst.fetch_symbols,
                      continuous_root_research: bool = False) -> dict[str, Any]:
    """The vendor's declaration of `root` from ONE `/symbols` read, or a refusal. With
    `continuous_root_research`, a root whose epoch is null answers `contract: None` (module docstring)."""
    try:
        body = fetch_symbols()
    except tst.TransportError as exc:
        raise TickstreamTapeRefused(exc.reason) from None
    try:
        obj = json.loads(body)
    except (ValueError, TypeError, RecursionError):
        raise TickstreamTapeRefused("the /symbols body is not JSON") from None
    rows = obj.get("futures") if isinstance(obj, dict) else obj
    refs = [r for r in (frames.parse_symbol_ref(x) for x in (rows if isinstance(rows, list) else []))
            if r.get("kind") == "symbol_ref" and r["symbol"] == root]
    declarations = {(r.get("contract"), r.get("contract_since_s")) for r in refs}
    if len(declarations) != 1:
        raise TickstreamTapeRefused(f"{root} has no single readable /symbols declaration")
    contract, since = next(iter(declarations))
    if not contract or since is None:
        if continuous_root_research:
            return {"contract": None, "contract_since_s": None, "series": CONTINUOUS_ROOT,
                    "declared_at_read": contract}
        raise TickstreamTapeRefused(f"{root}'s /symbols declaration is unverified (contract or since missing)",
                                    diagnosis=_diagnosis(root, refs[0]))
    return {"contract": contract, "contract_since_s": since}


def trades(symbol: str, asset: str | None = None, *, day: str | None = None, start: str | None = None,
           end: str | None = None, limit: int = 200_000, fetch=tst.fetch_ticks,
           fetch_symbols=tst.fetch_symbols, now_s: int | None = None,
           continuous_root_research: bool = False, spans_late_row: list[int] | None = None) -> Prints:
    """The root's prints in the window as `{ts, price, size, side}` (see the module docstring).
    The result is a `Prints`, a read-only sequence held as columns. Each item is the same dict as
    before MAR-266. The read never holds all the parsed rows as dicts.
    With a list `spans_late_row`, a row that comes back across a second removes its 5-minute span, and
    the span start (epoch second) is added to the list, in ascending order.
    Raises `TickstreamTapeRefused`, `ValueError` or `RuntimeError` — callers degrade."""
    if not enabled():
        raise RuntimeError("TickStream not configured — TICKSTREAM_API_KEY is not set")
    root = symbol.strip().upper()
    lo, hi = _bounds(day, start, end)
    now = int(time.time()) if now_s is None else now_s
    if lo < now - REST_DAYS * 86_400:
        raise TickstreamTapeRefused(f"TickStream REST /ticks reaches {REST_DAYS} days back; this window starts earlier")
    decl = declared_contract(root, fetch_symbols=fetch_symbols, continuous_root_research=continuous_root_research)
    if decl["contract_since_s"] is not None and lo <= decl["contract_since_s"]:
        raise TickstreamTapeRefused(f"the window starts before {decl['contract']} became the front contract "
                                    "(it may hold the previous contract's prints)")
    from dataservices import futures_identity
    from marketdata.contract_identity import SelectionPolicy
    if not futures_identity.admit("orderflow", root, decl["contract"], SelectionPolicy.VENDOR_DECLARED_FRONT):
        raise TickstreamTapeRefused(futures_identity.refusal_reason(root))
    held = _Held()
    late: set[int] = set()
    start_s, pages, reached_end, vendor_done, repeat = lo, 0, False, False, 0
    while pages < MAX_PAGES and len(held) < limit:
        try:
            # A next page repeats the `repeat` held rows of second `start_s`. Ask for them too, or a
            # page near the cap holds only repeats and stalls (MAR-238, NQ IB hour 2026-11-18).
            body = fetch(root, start_s, limit=min(PAGE_LIMIT, max(1, limit - len(held) + repeat + 1)))
        except tst.TransportError as exc:
            raise TickstreamTapeRefused(exc.reason) from None
        pages += 1
        try:
            page = frames.parse_ticks_page(json.loads(body))
        except (TypeError, ValueError):
            raise TickstreamTapeRefused("a /ticks page was not JSON") from None
        if page["kind"] != "ticks_page":
            raise TickstreamTapeRefused("a /ticks page had no tick list")
        if page["rejected"]:
            raise TickstreamTapeRefused(f"{page['rejected']} unreadable /ticks row(s)")
        if page["history_clamped"]:
            raise TickstreamTapeRefused("the vendor clamped the history window")
        got, page_late = page["rows"], set()
        if "out_of_order_cross_second" in page["flags"]:
            if spans_late_row is None:
                raise TickstreamTapeRefused("a /ticks page went back across a second")
            got, page_late = _mark_late(got)
            late |= page_late
        new = held.merge(got)
        held.extend(new)
        if any(r["ts_us"] >= hi * _US for r in got):
            if page_late and page["truncated"] is not False:
                raise TickstreamTapeRefused("a /ticks page that reached the window end went back across a "
                                            "second, so the rows not sent are not proven to be after it")
            reached_end = True
            break
        if page["truncated"] is False:
            vendor_done = True
            break
        if page["truncated"] is None and len(got) < PAGE_LIMIT:
            break
        if not new or not got:
            raise TickstreamTapeRefused("a /ticks page added no new print (one second holds more than a page)")
        start_s = held.top_us // _US
        repeat = _held_in_second(held, start_s)
    else:
        if len(held) < limit:
            raise TickstreamTapeRefused(f"the window needs more than {MAX_PAGES} /ticks pages")
    lo_us, hi_us = lo * _US, hi * _US
    if not (reached_end or vendor_done) and hi <= now \
            and sum(1 for ts in held.ts_us if lo_us <= ts < hi_us) < limit:
        raise TickstreamTapeRefused("the vendor has no print past the window end yet")
    if late:
        spans_late_row.extend(sorted(s for s in late if s + tb.SPAN_S > lo and s < hi))
    # The window filter, then the late-span filter, then the first `limit` rows, as before MAR-266.
    out = Prints.builder(decl["contract"], decl.get("series"))
    kept = 0
    for i, ts in enumerate(held.ts_us):
        if kept >= limit:
            break
        if not lo_us <= ts < hi_us or (late and tb.span_of(ts // _US) in late):
            continue
        out.append(ts, held.price[i], held.size[i], chr(held.side[i]), bool(held.swapped[i]))
        kept += 1
    return out.build()

