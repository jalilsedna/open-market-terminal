"""TickStream book history for the DOM depth heatmap (brief 69 T6, slice 4) — the default depth source since MAR-158.

The shared feed runtime (`dataservices/tickstream_runtime.py`) passes every book it PUBLISHES (same
connection generation, not out of order, not before a roll) to `BookHistory.add`. The depth panel reads
a window back through `window()` (`services/orderflow.py` serves it to every reader of the futures depth
route).

🔑 What is held, and what is not:
  * **Memory only, bounded.** One snapshot per `SLOT_S` slot (the newest book received in that slot),
    each side cut to `MAX_LEVELS` levels, for `KEEP_S`. Nothing is written to disk; a restart empties it.
    History before the feed started (or before a restart) does not exist here and is never backfilled
    or padded — a window that starts earlier is answered with the held part and named `partial`, and a
    window wholly before the first held slot is refused.
  * **Identity per snapshot.** Each snapshot keeps the record's declared contract and identity status.
    A snapshot whose identity is not `declared` is dropped and counted. A window that holds more than
    one contract serves the newest contract's snapshots only and names the dropped contract (a roll:
    the old contract's prices are a different instrument).
  * **Gaps are named.** A change of connection generation, or a run of empty slots longer than
    `GAP_SLOTS`, is listed in `gaps` (UTC seconds). Absent slots are never filled from a neighbour.
  * **Vendor time.** Slots use the vendor's whole-second book time, the same clock as the records.

Layering: `dataservices/` — the standard library and `providers/tickstream/canonical` types only.
"""
from __future__ import annotations

import threading
from collections import Counter, deque
from typing import Any

SLOT_S = 5
KEEP_S = 4 * 3600
MAX_LEVELS = 50
#: Empty slots in a row that count as a gap (30 s at 5 s slots).
GAP_SLOTS = 6


class BookHistory:
    """Per-root ring of book snapshots, one per `SLOT_S` slot. Thread-safe."""

    def __init__(self, *, slot_s: int = SLOT_S, keep_s: int = KEEP_S, max_levels: int = MAX_LEVELS) -> None:
        self.slot_s, self.keep_s, self.max_levels = slot_s, keep_s, max_levels
        self._rings: dict[str, deque[dict[str, Any]]] = {}
        self.counts: Counter[str] = Counter()
        self._lock = threading.Lock()

    def add(self, root: str, rec: Any) -> None:
        """Hold the newest published book of its slot. `rec` is a canonical `BookSnapshotRecord`."""
        ident = rec.meta.identity
        status = getattr(ident.status, "value", ident.status)
        if status != "declared" or not ident.contract:
            self.counts[f"dropped:{status if status != 'declared' else 'no_contract'}"] += 1
            return
        ts = int(rec.meta.event_at.second)
        snap = {"slot": ts - ts % self.slot_s, "ts": ts, "contract": ident.contract,
                "generation": rec.meta.connection_generation,
                "delay_class": rec.meta.delay_class,
                "bids": [{"price": float(p), "size": float(s)} for p, s in rec.bids[:self.max_levels]],
                "asks": [{"price": float(p), "size": float(s)} for p, s in rec.asks[:self.max_levels]]}
        with self._lock:
            ring = self._rings.setdefault(root, deque())
            if ring and ring[-1]["slot"] == snap["slot"]:
                if snap["ts"] >= ring[-1]["ts"]:
                    ring[-1] = snap
                return
            if ring and snap["slot"] < ring[-1]["slot"]:
                self.counts["dropped:older_slot"] += 1
                return
            ring.append(snap)
            while ring and ring[0]["slot"] < snap["slot"] - self.keep_s:
                ring.popleft()
            self.counts["held"] += 1

    def held_range(self, root: str) -> tuple[int, int] | None:
        with self._lock:
            ring = self._rings.get(root)
            return (ring[0]["slot"], ring[-1]["slot"]) if ring else None

    def window(self, root: str, start_s: int, end_s: int) -> dict[str, Any]:
        """Snapshots in `[start_s, end_s)` with the coverage facts (module docstring). Never raises."""
        with self._lock:
            ring = list(self._rings.get(root, ()))
        if not ring:
            return {"ok": False, "reason": f"no TickStream book is held for {root} since the feed started"}
        first, last = ring[0]["slot"], ring[-1]["slot"]
        if end_s <= first:
            return {"ok": False, "reason": "TickStream depth is held in memory from "
                                           f"{first} (UTC s) only; this window ends earlier and no "
                                           "book history is stored or backfilled"}
        snaps = [s for s in ring if start_s <= s["slot"] < end_s]
        if not snaps:
            return {"ok": False, "reason": "no TickStream book in this window"}
        newest = snaps[-1]["contract"]
        dropped = sorted({s["contract"] for s in snaps if s["contract"] != newest})
        snaps = [s for s in snaps if s["contract"] == newest]
        gaps: list[list[int]] = []
        for a, b in zip(snaps, snaps[1:], strict=False):
            if b["generation"] != a["generation"] or b["slot"] - a["slot"] > GAP_SLOTS * self.slot_s:
                gaps.append([a["slot"] + self.slot_s, b["slot"]])
        return {"ok": True, "contract": newest, "dropped_contracts": dropped,
                "snapshots": [{"ts": s["ts"], "bids": s["bids"], "asks": s["asks"]} for s in snaps],
                "delay_classes": sorted({"unknown" if s["delay_class"] is None else str(s["delay_class"])
                                         for s in snaps}),
                "held_from_s": first, "held_through_s": last + self.slot_s,
                "partial": start_s < first or end_s > last + self.slot_s,
                "gaps": gaps, "slot_s": self.slot_s, "max_levels": self.max_levels}
