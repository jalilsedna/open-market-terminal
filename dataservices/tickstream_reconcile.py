"""TickStream trade-tape reconciliation from REST `/ticks` (brief 69 T3) — default OFF, no I/O.

A `FeedState` loss window (`dataservices/tickstream_state.py`) is bounded in vendor seconds: from
the root's last trade before the hole to its first trade after. `reconcile_window` pages REST
`/ticks` across that span through a `fetch` the caller passes (in production that would be
`providers.tickstream.transport.fetch_ticks`; nothing in the app passes it — calling REST is
activation, brief 69 T8/T9) and returns the window's prints.

🔑 The rules:
  * The REST rows REPLACE the window's tape — every live print in seconds `from_ts_s`..`to_ts_s`
    inclusive. Live frames carry whole seconds and REST rows microseconds, so a live print cannot
    be matched to its REST row one-for-one (brief 69, what the docs say, 3); patching live counts
    would double-count or lose prints in the boundary seconds.
  * `reconciled` only when the window is PROVEN covered: a row past `to_ts_s` was seen (the second
    `to_ts_s` is then complete), REST has a print in both bound seconds (the live tape printed in
    each — that is how the bounds were set), no row was unreadable, no page was out of order, and
    the vendor did not clamp the history. Anything else is `incomplete` with a fixed reason and the
    rows read so far — never a partial tape presented as whole — and is offered again, spaced and capped by `FeedState`'s retry policy
    (`RECONCILE_RETRY_BASE_S`, `RECONCILE_MAX_ATTEMPTS`); an exhausted window stays lossy.
  * Paging follows the documented contract only: `start` (whole seconds), `limit`, ascending order;
    there is no cursor, so the next page restarts at the newest row's second and
    `frames.merge_tick_pages` drops the repeats. A page that adds no new row is a stall (more prints
    in one second than one page holds), not progress. A page shorter than `limit` means the vendor
    has nothing newer yet.
  * A failed read's reason is the transport's fixed text or the exception's type — never a key,
    URL or body.

Layering: `dataservices/` → `providers/` (the approved direction); standard library otherwise.
"""
from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

from providers.tickstream import frames
from providers.tickstream.transport import TransportError

#: Pages read for one window before giving up as `incomplete` (each page is ≤ `limit` prints).
RECONCILE_MAX_PAGES = 20

_US = 1_000_000


def reconcile_window(root: str, from_ts_s: int, to_ts_s: int, *, fetch: Callable[..., str],
                     limit: int = 10_000, max_pages: int = RECONCILE_MAX_PAGES) -> dict[str, Any]:
    """The prints of `root` in seconds `from_ts_s`..`to_ts_s` (inclusive) from REST `/ticks`.

    `fetch(root, start_s, limit=limit)` returns one page's body text. Returns `status`
    (`reconciled` / `incomplete` / `not_reconcilable`), a fixed `reason`, the window's `rows`
    (`frames` tick rows, ascending), and the `pages` read and `rejected` rows seen."""
    held: list[dict] = []
    pages = rejected = 0

    def result(status: str, reason: str) -> dict[str, Any]:
        end_us = (to_ts_s + 1) * _US if isinstance(to_ts_s, int) else 0
        start_us = from_ts_s * _US if isinstance(from_ts_s, int) else 0
        rows = sorted((r for r in held if start_us <= r["ts_us"] < end_us),
                      key=lambda r: r["ts_us"])
        return {"root": root, "from_ts_s": from_ts_s, "to_ts_s": to_ts_s, "status": status,
                "reason": reason, "rows": rows, "pages": pages, "rejected": rejected}

    if not all(isinstance(v, int) and not isinstance(v, bool) and v >= 0
               for v in (from_ts_s, to_ts_s)) or from_ts_s > to_ts_s:
        return result("not_reconcilable", "window bounds are not whole seconds in order")
    end_us = (to_ts_s + 1) * _US
    start_s = from_ts_s
    while pages < max_pages:
        try:
            body = fetch(root, start_s, limit=limit)
        except TransportError as exc:
            return result("incomplete", str(exc))
        except Exception as exc:  # noqa: BLE001 — anything else: its type only
            return result("incomplete", f"ticks read failed ({type(exc).__name__})")
        pages += 1
        try:
            page = frames.parse_ticks_page(json.loads(body))
        except (TypeError, ValueError):
            return result("incomplete", "a /ticks page was not JSON")
        if page["kind"] != "ticks_page":
            return result("incomplete", "a /ticks page had no tick list")
        rejected += page["rejected"]
        if page["history_clamped"]:
            return result("incomplete", "the vendor clamped the history window")
        if "out_of_order" in page["flags"]:
            return result("incomplete", "a /ticks page was out of ascending order")
        new = frames.merge_tick_pages(held, page["rows"])
        held.extend(new)
        if any(r["ts_us"] >= end_us for r in page["rows"]):
            if rejected:
                return result("incomplete", f"{rejected} unreadable row(s) — the window is not proven whole")
            # The live tape saw a print in both bound seconds: REST without one there is not the
            # same tape (start semantics, retention) — never a whole window.
            seconds = {r["ts_us"] // _US for r in held}
            if from_ts_s not in seconds or to_ts_s not in seconds:
                return result("incomplete", "no REST print in a bound second the live tape printed in")
            return result("reconciled", "a print past the window end was read; every page parsed")
        if len(page["rows"]) + page["rejected"] < limit:
            return result("incomplete", "the vendor has no print past the window end yet")
        if not new:
            return result("incomplete", "a page added no new print (one second holds more than a page)")
        start_s = max(r["ts_us"] for r in held) // _US
    return result("incomplete", f"page cap ({max_pages}) reached before the window end")


def reconcile_closed_windows(state: Any, root: str, *, fetch: Callable[..., str],
                             limit: int = 10_000, max_pages: int = RECONCILE_MAX_PAGES,
                             now_ns: int | None = None) -> list[dict[str, Any]]:
    """Reconcile every closed, unsettled window of `root` in `state` (a `FeedState`) that is due
    at `now_ns` (the state's retry policy and cap), record each outcome on its window, and return
    the results (rows included) for the caller."""
    out = []
    for window in state.reconcilable_windows(root, now_ns):
        res = reconcile_window(root, window["from_ts_s"], window["to_ts_s"], fetch=fetch,
                               limit=limit, max_pages=max_pages)
        state.record_reconciliation(window, res, now_ns)
        out.append(res)
    return out
