"""MAR-304 step 3c: the store for verified forex and metals 1-minute bars.

One row for each symbol and minute. Prices are decimal text, so no float rounding enters.
A minute is decided once: a second write for the same key is ignored.
"""
from __future__ import annotations

import contextlib
import json
import sqlite3
import threading
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING, Any

from dataservices.oanda_candles import bid_ask

if TYPE_CHECKING:
    from marketdata.bars import Bar

FIELDS = ("bid_open", "bid_high", "bid_low", "bid_close",
          "ask_open", "ask_high", "ask_low", "ask_close")
SOURCES = ("oanda-verified", "oanda-rest-only")
# provisional, the owner sets it after the live-against-REST measurement (spec 12)
AGREE_TOLERANCE = Decimal(0)
VERIFY_DELAY_S = 10
MINUTE_S = 60
#: The verifier reads REST at most this far back. Older minutes are counted as `gap_skipped`.
LOOKBACK_S = 7 * 86_400


def default_path() -> Path:
    from config import get_settings
    return Path(get_settings().db_path).parent / "marketdata" / "forex_bars.sqlite"


def _dump(value: dict[str, Any] | None) -> str | None:
    return None if value is None else json.dumps(value, sort_keys=True)


def _text(value: Any) -> str | None:
    return None if value is None else str(value)


class ForexBarStore:
    """Verified 1-minute bars per symbol. Thread-safe. One connection per call."""

    def __init__(self, path: Path | str) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        cols = ", ".join(f"{f} TEXT" for f in FIELDS)
        with self._connect() as c:
            c.execute(f"""
                CREATE TABLE IF NOT EXISTS bars_1m (
                    symbol TEXT NOT NULL, start_s INTEGER NOT NULL,
                    source TEXT NOT NULL, reason TEXT, {cols},
                    live TEXT, diff TEXT, decided_at_s INTEGER NOT NULL,
                    PRIMARY KEY (symbol, start_s))""")
            # `day_counts` runs on every status call and filters on `start_s` alone.
            c.execute("CREATE INDEX IF NOT EXISTS bars_1m_start ON bars_1m (start_s)")

    @contextlib.contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        """Commit on success, roll back on error, and always close the file."""
        conn = sqlite3.connect(self.path, timeout=10)
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def record(self, symbol: str, row: dict[str, Any]) -> bool:
        """Insert one minute. An existing key is kept. Returns True when the row was written."""
        if row.get("source") not in SOURCES:
            raise ValueError(f"unknown source: {row.get('source')!r}")
        if row.get("decided_at_s") is None:
            raise ValueError("decided_at_s is required")
        marks = ",".join("?" * (4 + len(FIELDS) + 3))
        values = (symbol, row["start_s"], row["source"], row.get("reason"),
                  *(_text(row.get(f)) for f in FIELDS),
                  _dump(row.get("live")), _dump(row.get("diff")), row["decided_at_s"])
        with self._lock, self._connect() as c:
            cur = c.execute(f"INSERT OR IGNORE INTO bars_1m VALUES ({marks})", values)
            return cur.rowcount == 1

    def newest_start(self, symbol: str) -> int | None:
        """The newest stored minute of `symbol`, or None when the store has no row for it."""
        with self._connect() as c:
            row = c.execute("SELECT max(start_s) FROM bars_1m WHERE symbol=?", (symbol,)).fetchone()
        return None if row is None or row[0] is None else int(row[0])

    def bars(self, symbol: str, from_s: int, to_s: int) -> list[dict[str, Any]]:
        """The minutes with `from_s <= start_s < to_s`, oldest first."""
        cols = ("symbol", "start_s", "source", "reason", *FIELDS, "live", "diff", "decided_at_s")
        with self._connect() as c:
            rows = c.execute(
                f"SELECT {', '.join(cols)} FROM bars_1m WHERE symbol=? AND start_s>=? AND start_s<? "
                "ORDER BY start_s", (symbol, from_s, to_s)).fetchall()
        out = []
        for r in rows:
            d = dict(zip(cols, r, strict=True))
            for k in ("live", "diff"):
                d[k] = None if d[k] is None else json.loads(d[k])
            out.append(d)
        return out

    def day_counts(self, day: date) -> dict[str, dict[str, int]]:
        """Minutes for each symbol and source on the UTC day."""
        lo = int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp())
        hi = lo + int(timedelta(days=1).total_seconds())
        with self._connect() as c:
            rows = c.execute(
                "SELECT symbol, source, count(*) FROM bars_1m WHERE start_s>=? AND start_s<? "
                "GROUP BY symbol, source", (lo, hi)).fetchall()
        out: dict[str, dict[str, int]] = {}
        for symbol, source, n in rows:
            out.setdefault(symbol, dict.fromkeys(SOURCES, 0))[source] = n
        return out


def _diff_text(d: Decimal) -> str:
    return "0" if d == 0 else str(d)


def decide(rest: dict[str, Any], live: Bar | None, *, now_s: int) -> dict[str, Any]:
    """The row to store for one closed minute. The prices are always the REST text."""
    row: dict[str, Any] = {f: rest.get(f) for f in FIELDS}
    row.update(start_s=int(rest["time"]), decided_at_s=now_s, live=None, diff=None)
    if live is None:
        row.update(source="oanda-rest-only", reason="no live bar")
        return row
    live_text: dict[str, str | None] = {}
    diff: dict[str, str | None] = {}
    agree = True
    for f in FIELDS:
        lv = getattr(live, f)
        rv = rest.get(f)
        live_text[f] = None if lv is None else str(lv)
        if lv is None or rv is None:
            diff[f] = None
            agree = False
            continue
        d = Decimal(str(rv)) - lv
        diff[f] = _diff_text(d)
        if abs(d) > AGREE_TOLERANCE:
            agree = False
    row.update(live=live_text, diff=diff)
    if agree:
        row.update(source="oanda-verified", reason=None)
    else:
        row.update(source="oanda-rest-only", reason="live and REST disagree")
    return row


def _ready(candle: dict[str, Any]) -> bool:
    """A candle is decided only when `complete` is True and no price field is null."""
    return candle.get("complete") is True and all(candle.get(f) is not None for f in FIELDS)


def verify_pass(store: ForexBarStore, pending: dict[str, dict[int, Bar | None]], *, now_s: int,
                read: Callable[..., list[dict[str, Any]]] = bid_ask,
                cursors: dict[str, int] | None = None) -> dict[str, Any]:
    """Store the REST candle of every minute that is complete and old enough.

    `cursors` holds the newest decided minute of each symbol. The pass changes it in place. For
    each symbol, REST is read once from the older of the oldest pending minute and the cursor
    plus one minute. A symbol with no pending minute and no cursor is not read. A REST minute
    with no pending entry is stored as "no live bar". A decided minute leaves `pending`. The
    cursor moves only over decided minutes. A read error leaves both unchanged. A pending minute
    that REST omits is dropped once a later complete candle exists. Minutes older than
    `LOOKBACK_S` are not read: they leave `pending` and are counted as `gap_skipped`.
    """
    out: dict[str, Any] = {"written": 0, "rest_missing": 0, "incomplete": 0, "gap_skipped": 0,
                           "rest_errors": 0, "last_error": None}
    cursors = {} if cursors is None else cursors
    floor = now_s - LOOKBACK_S
    floor -= floor % MINUTE_S
    for symbol in sorted(set(pending) | set(cursors)):
        pend = pending.setdefault(symbol, {})
        cursor = cursors.get(symbol)
        froms = [*pend, *([] if cursor is None else [cursor + MINUTE_S])]
        if not froms:
            continue
        oldest = min(froms)
        if oldest < floor:
            first = floor if cursor is None else min(cursor + MINUTE_S, floor)
            skipped = set(range(first, floor, MINUTE_S)) | {s for s in pend if s < floor}
            out["gap_skipped"] += len(skipped)
            for start in [s for s in pend if s < floor]:
                del pend[start]
            cursor = cursors[symbol] = max(floor - MINUTE_S, cursor if cursor is not None else floor)
            oldest = floor
        try:
            candles = read(symbol, "1m", oldest)
            by_start: dict[int, dict[str, Any]] = {}
            for c in candles:
                t = c.get("time")
                if isinstance(t, (int, float)) and int(t) >= oldest:
                    by_start[int(t)] = c
            newest_complete = max((s for s, c in by_start.items() if _ready(c)), default=None)
            blocked = False
            for start in sorted(by_start):
                if not _ready(by_start[start]) or start + MINUTE_S + VERIFY_DELAY_S > now_s:
                    out["incomplete"] += 1
                    blocked = True
                    continue
                row = decide(by_start[start], pend.get(start), now_s=now_s)
                if store.record(symbol, row):
                    out["written"] += 1
                pend.pop(start, None)
                if not blocked and (cursor is None or start > cursor):
                    cursor = cursors[symbol] = start
            if newest_complete is not None:
                for start in [s for s in pend if s not in by_start and s < newest_complete]:
                    del pend[start]
                    out["rest_missing"] += 1
        except Exception as exc:  # noqa: BLE001 - a vendor or store fault must not stop the pass
            out["rest_errors"] += 1
            out["last_error"] = type(exc).__name__
    return out
