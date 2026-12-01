"""The read front of the futures instrument master (MAR-302 phase 2).

A consumer asks this module for the tick size or the point value of a scope root. The answer comes from
`instruments.db` (`marketdata/instruments.py`), never from a code table. A missing store, a root with no
definition, or live contracts that disagree is a `Refusal` with a named reason. It is never a default value.

* The store path is the setting `instruments_db_path` (env `INSTRUMENTS_DB_PATH`). Its default is
  `instruments.db` next to the app database.
* A root outside `marketdata.instruments.SCOPE` is `no_definition`. Its code table entry is not replaced yet.
* The master is read once per root and UTC day. The cache key is `(root, UTC date)`, so a call after
  midnight UTC reads the master again. `no_definition` and `specs_disagree` are cached too. `store_missing` and `store_unreadable`
  are not, because a separate process can build or repair the store the same day.
* Values are `Decimal`. A consumer that needs a float converts at its own edge.
"""
from __future__ import annotations

import sqlite3
import threading
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from marketdata import instruments as _im
from marketdata.instruments import Refusal, Spec

__all__ = ["Refusal", "SCOPE", "Spec", "clear_cache", "point_value", "spec", "store_path", "tick_size"]

#: The roots the master serves. A root outside it keeps its code table entry.
SCOPE = _im.SCOPE

_lock = threading.Lock()
_cache: dict[tuple[str, str, str], Spec | Refusal] = {}


def store_path() -> Path:
    """The instrument store: the setting `instruments_db_path`, else `instruments.db` next to the app database."""
    from config import get_settings

    settings = get_settings()
    if settings.instruments_db_path:
        return Path(settings.instruments_db_path)
    return Path(settings.db_path).parent / "instruments.db"


def clear_cache() -> None:
    with _lock:
        _cache.clear()


def spec(root: str, at: datetime | None = None) -> Spec | Refusal:
    """The spec shared by the live contracts of `root` at `at` (now when `None`), or a `Refusal`."""
    when = (at or datetime.now(UTC)).astimezone(UTC)
    path = store_path()
    key = (str(path), root, when.date().isoformat())
    with _lock:
        hit = _cache.get(key)
    if hit is not None:
        return hit
    if root not in _im.SCOPE:
        got: Spec | Refusal = Refusal("no_definition", f"{root} is outside the instrument master scope")
    else:
        try:
            got = _im.root_spec(root, when, path=path)
        except sqlite3.Error as exc:  # an empty or broken file: refuse with the exception type only
            got = Refusal("store_unreadable", f"the instrument store cannot be read ({type(exc).__name__})")
    if not (isinstance(got, Refusal) and got.reason in {"store_missing", "store_unreadable"}):
        with _lock:  # a missing or unreadable store is never cached: another process may fix it today
            _cache[key] = got
    return got


REFUSAL_TEXT = "the instrument master refuses"


def master_refused(value: object) -> bool:
    """Is this a service result that is a refusal of the master (`ok: False` with the master's text)?
    A cache gives such a result a short TTL, so a store built the same day is read again. Any other result
    keeps its own TTL."""
    if not isinstance(value, dict) or value.get("ok") is not False:
        return False
    return REFUSAL_TEXT in str(value.get("error") or value.get("reason") or "")


def tick_size(root: str, at: datetime | None = None) -> Decimal | Refusal:
    got = spec(root, at)
    return got if isinstance(got, Refusal) else got.tick_size


def point_value(root: str, at: datetime | None = None) -> Decimal | Refusal:
    got = spec(root, at)
    return got if isinstance(got, Refusal) else got.point_value
