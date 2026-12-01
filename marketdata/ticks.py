"""The price tick of each CME futures root, and the snap of a vendor price to that tick (MAR-292).

Why: TickStream sends some prices with float noise, for example `4335.900000000001` for GC 4335.9 and
`1.1579000000000002` for 6E 1.1579 (box 2026-11-26: GC 10,807 of 50,495 stored minute bars, SI 5,231 of
54,905, 6E 4,268 of 47,719). An exact comparison then refuses a price that is on the grid. The owner
decided on 2026-11-26 (MAR-292): each TickStream price is snapped to the nearest tick on input, only when
it is within `SNAP_TOLERANCE` of a tick of the grid. A price truly off the grid stays as sent, so the
checks that refuse it still refuse it.

Layering: `marketdata/` → the standard library only.
"""
from __future__ import annotations

import logging
import sqlite3
import threading
import time
from datetime import UTC, datetime
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation
from pathlib import Path

from marketdata import instruments

_log = logging.getLogger(__name__)

#: The minimum price increment of each CME futures root OUTSIDE the instrument master scope, as an exact
#: `Decimal`. A scope root (`marketdata.instruments.SCOPE`) takes its tick from the master (MAR-302).
FUTURES_TICKS: dict[str, Decimal] = {k: Decimal(v) for k, v in {
    # FX futures
    "6J": "0.0000005", "6A": "0.00005", "6C": "0.00005",
    "6S": "0.0001", "6N": "0.00005", "6M": "0.000005", "6L": "0.00005", "6Z": "0.00005",
    # Equity-index futures
    "RTY": "0.10", "EMD": "0.10", "NKD": "5",
    "M2K": "0.10",
    # Metals
    "PL": "0.10", "PA": "0.10",
    # Energy
    "NG": "0.001", "RB": "0.0001", "HO": "0.0001", "BZ": "0.01",
    # Rates (fractional ticks)
    "ZN": "0.015625", "ZB": "0.03125", "ZF": "0.0078125", "ZT": "0.001953125",
    "UB": "0.03125", "TN": "0.015625", "ZQ": "0.0025", "SR3": "0.0025", "GE": "0.0025",
    # Grains / oilseeds (quarter cent)
    "ZC": "0.25", "ZS": "0.25", "ZW": "0.25", "KE": "0.25", "ZM": "0.10", "ZL": "0.0001",
    "ZO": "0.25", "ZR": "0.005",
    # Softs
    "KC": "0.05", "SB": "0.01", "CC": "1", "CT": "0.01", "OJ": "0.05",
    # Livestock
    "LE": "0.00025", "HE": "0.00025", "GF": "0.00025",
    # Crypto futures (CME)
    "BTC": "5", "MBT": "5", "ETH": "0.5", "MET": "0.5",
}.items()}

#: The largest distance from the grid, in ticks, that a snap removes (owner decision 2026-11-26).
SNAP_TOLERANCE = Decimal("0.000001")


def snap(price: Decimal, tick: Decimal) -> Decimal:
    """`price` on the nearest multiple of `tick` when it is within `SNAP_TOLERANCE` ticks of it, else
    `price` unchanged. A price already on the grid is returned as sent, so its text does not change. A
    snapped price has its shortest form (`4335.9`, not `4335.90`). Pure."""
    try:
        units = price / tick
        nearest = units.to_integral_value(rounding=ROUND_HALF_EVEN)
    except (InvalidOperation, ZeroDivisionError):
        return price
    if units == nearest or abs(units - nearest) > SNAP_TOLERANCE:
        return price
    snapped = nearest * tick
    return snapped.quantize(Decimal(1)) if snapped == snapped.to_integral_value() else snapped.normalize()


def snap_root(root: str | None, price: Decimal, ticks: dict[str, Decimal]) -> Decimal:
    """`snap` with the tick of a futures root from the tick map `ticks` (`master_ticks(path)`, built once per
    UTC day). A symbol with no tick in the map (an ETF, an index, a scope root whose master answer is a
    refusal) is unchanged."""
    tick = ticks.get(str(root or "").upper())
    return price if tick is None else snap(price, tick)


#: Scope roots whose prices stay unsnapped, as before the master (they had no code tick). Snapping them is a
#: separate owner decision.
UNSNAPPED_ROOTS = ("M6E", "M6B")

#: A store that was missing or unreadable is read again after this many seconds.
RETRY_SECONDS = 60
_DAY = 86_400


class MasterTicks:
    """The tick map of the live path: the master tick of each scope root plus `FUTURES_TICKS` (MAR-302).

    The map is built on the first `get()` of a UTC day. Each later `get()` of that day returns the same
    dict with no store read, so a frame never opens SQLite. A scope root whose master answer is a refusal
    is left out of the map (its price passes through unsnapped, never snapped with a code number) and the
    refusal is logged once per UTC day. A missing or unreadable store is retried after `RETRY_SECONDS`.
    """

    def __init__(self, path: Path, clock=time.time) -> None:
        self._path, self._clock = Path(path), clock
        self._lock = threading.Lock()
        self._map: dict[str, Decimal] | None = None
        self._day = -1
        self._retry_at = float("inf")
        self._logged: set[tuple[str, str]] = set()

    def get(self) -> dict[str, Decimal]:
        now = self._clock()
        cur = self._map
        if cur is not None and now // _DAY == self._day and now < self._retry_at:
            return cur
        with self._lock:
            if self._map is not None and now // _DAY == self._day and now < self._retry_at:
                return self._map
            self._build(now)
            return self._map  # type: ignore[return-value]

    def _build(self, now: float) -> None:
        day = int(now // _DAY)
        if day != self._day:
            self._logged = set()
        at = datetime.fromtimestamp(now, UTC)
        out = dict(FUTURES_TICKS)
        transient = False
        for root in instruments.SCOPE:
            if root in UNSNAPPED_ROOTS:
                continue
            try:
                spec = instruments.root_spec(root, at, path=self._path)
            except (sqlite3.Error, ArithmeticError, TypeError, ValueError) as exc:  # never stop the live feed
                spec = instruments.Refusal("store_unreadable", f"{type(exc).__name__}: {exc}")
            if isinstance(spec, instruments.Refusal):
                transient = transient or spec.reason in ("store_missing", "store_unreadable")
                if (root, spec.reason) not in self._logged:
                    self._logged.add((root, spec.reason))
                    _log.warning("live snap: %s has no master tick (%s): %s. Its prices stay unsnapped.",
                                 root, spec.reason, spec.detail)
                continue
            out[root] = spec.tick_size
        self._day, self._map = day, out
        self._retry_at = now + RETRY_SECONDS if transient else float("inf")


_BY_PATH: dict[Path, MasterTicks] = {}
_BY_PATH_LOCK = threading.Lock()


def master_ticks(path: Path) -> dict[str, Decimal]:
    """The tick map for the store at `path` (one `MasterTicks` per path in this process). Cheap per call."""
    path = Path(path)
    holder = _BY_PATH.get(path)
    if holder is None:
        with _BY_PATH_LOCK:
            holder = _BY_PATH.setdefault(path, MasterTicks(path))
    return holder.get()
