"""The point-in-time store writer (MAR-177 stage 0, `docs/news-fundamentals-redesign.md` §4.1).

Every vendor answer that can feed a vote is written to `source_answers` as received, with our own
receipt time. The store is append-only. A backtest reads it first. Vendor history is a second input.

`record` never raises into a read path: a store failure is logged and the read goes on. The answer
itself is the evidence, so it is written before any shape check. A failed read writes nothing.
"""
from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

from app import db

_log = logging.getLogger("uvicorn.error")


def record(source: str, kind: str, instrument: str, payload: Any, *, received_at: str | None = None,
           published_at: str | None = None, request: dict | None = None) -> int | None:
    """Append one answer. Returns the row's `seq`. None when the store refused (logged), or when
    this receipt is already stored (a cached read repeats the answer with the same `received_at`).

    `received_at` defaults to now (UTC, seconds). `request` names the endpoint and the parameters,
    never a key. `published_at` is the vendor's time for the item, None when it gives none.
    A vendor body with an unexpected shape is still an answer and is stored. Only a read that
    raised writes nothing."""
    stamp = received_at or datetime.now(UTC).isoformat(timespec="seconds")
    try:
        return db.source_answer_append(source, kind, str(instrument).upper(), payload, received_at=stamp,
                                       published_at=published_at, request=request)
    except Exception as exc:  # noqa: BLE001 — the store must never break a read; the loss is logged
        _log.warning("source_answers: %s/%s %s not stored: %s", source, kind, instrument, type(exc).__name__)
        return None


def vendor_stamp(value: Any) -> str | None:
    """A vendor's UNIX-second timestamp as ISO text, or None when it is not a usable number."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        return datetime.fromtimestamp(value, UTC).isoformat(timespec="seconds")
    except (ValueError, OverflowError, OSError):
        return None
