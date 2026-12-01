"""Settings → Data Sources: what each market-data provider is set up for and what is stored from it.

A read for the primary owner only (`GET /settings/data-sources`). It sends no provider request, opens
no socket, starts no thread and starts no job. It uses three local sources:

  * `services/provider_status.py` — what each `.env`-only provider is used for, and why a use is off.
  * `dataservices/research_sources.py` — the recorded TickStream inventory (metadata only).
  * `services/barstore.py` — the provenance of each validated series (`bar_series_provenance`).

🔑 Each state stays separate, and an unknown value stays unknown:
  * **Configuration** says that a key is present. It is not a connection.
  * **Connection** is `not_checked` unless this page reads it. A connected stream is not evidence of
    current ticks.
  * **Entitlement and allowance** are `unknown`. A missing limit is not an unlimited allowance.
  * **Volume** is `unavailable` when every reported bar holds zero or nothing. A report cannot tell a
    measured zero from an absent value.
  * **Live use** is `not_established`. Nothing here gives permission to trade.
  * **Coverage** (MAR-146) is `stored` only from a local store that this page reads: the bar series, the
    TickStream recordings, the Databento futures daily store. A source with no local store is
    `read_on_demand`, so a source that answers on a page never reads as "no coverage".

Every `providers/` package is one row (`_SOURCES`, pinned by a test), with the parts of the terminal that
read it (`used_by`).

No answer holds a key, an environment variable name, a file path or a TickStream feed key.
"""
from __future__ import annotations

import logging
import re
from datetime import UTC, datetime
from typing import Any

from config import get_settings

_log = logging.getLogger(__name__)

CONTRACT = "data-sources/1"
#: The most validated series one answer lists. A longer list says that it stopped here.
MAX_SERIES = 400
_MAX_REASON = 200
#: A reason that names an environment variable, a path, a file or an install step is replaced, never shown.
_INTERNAL = re.compile(r"\b[A-Z][A-Z0-9]*_[A-Z0-9_]+\b|[A-Za-z]:[\\/]|\\\\|(?:^|[\s='\"(])/[\w.-]+"
                       r"|\bpip install\b|\b[\w-]+\.(?:txt|py|sqlite|db|env|json|log)\b")
#: The fields of one recorded source that this page shows. A new inventory field stays out until named here.
_RECORDING_FIELDS = ("source_id", "kind", "provider", "roots", "interval", "admissible", "evidence", "coverage",
                     "facts", "use_scope", "blockers", "label", "warning", "cross_verified")

_NOT_CHECKED = "This page does not read a connection state for this provider."
_NOT_READ = "This page does not read it from the provider."
_LIVE_USE = {"state": "not_established",
             "reason": "This page gives no permission to trade. A configured source is not approval for live use."}


def _plain(reason: object, fallback: str) -> str:
    text = str(reason or "").strip()
    if not text or _INTERNAL.search(text):
        return fallback
    return text[:_MAX_REASON]


def _configuration(present: bool | None) -> dict[str, str]:
    if present is None:
        return {"state": "unknown", "reason": "The server could not read this provider's configuration."}
    if present:
        return {"state": "configured", "reason": "The server holds a key for this provider. That is not a connection test."}
    return {"state": "not_configured", "reason": "The server holds no key for this provider."}


def _unknown(what: str) -> dict[str, str]:
    return {"state": "unknown", "reason": f"The {what} is not known. {_NOT_READ}"}


def _provider(pid: str, name: str, summary: str, present: bool | None, *, keyless: bool = False) -> dict[str, Any]:
    return {"id": pid, "name": name, "summary": summary,
            "configuration": ({"state": "keyless", "reason": "This source needs no key."} if keyless
                              else _configuration(present)),
            "connection": {"state": "not_checked", "since": None, "reason": _NOT_CHECKED},
            "entitlement": _unknown("entitlement"), "allowance": _unknown("allowance"),
            "live_use": _LIVE_USE, "uses": [], "limits": [], "recordings": None, "series": []}


def _uses(row: dict[str, Any]) -> list[dict[str, Any]]:
    from services.provider_status import NOT_CONNECTED  # noqa: PLC0415

    out = []
    for use in row.get("uses") or []:
        item = {"name": use.get("name"), "state": use.get("state"), "used_by": use.get("used_by")}
        if use.get("why"):
            fallback = ("The stream worker reports no connection." if use.get("state") == NOT_CONNECTED
                        else "The server configuration does not switch this use on.")
            item["why"] = _plain(use["why"], fallback)
        out.append(item)
    return out


def _iso(seconds: object) -> str | None:
    if not isinstance(seconds, int | float) or isinstance(seconds, bool):
        return None
    return datetime.fromtimestamp(seconds, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _stream_connection(configured: bool) -> dict[str, Any]:
    """What this process knows about the Twelve Data stream. It reads a held value and calls nothing."""
    from services import stream  # noqa: PLC0415

    if not configured:
        return {"state": "not_configured", "since": None, "reason": "The server holds no key for this provider."}
    worker = stream.status() or {}
    if not worker.get("enabled"):
        return {"state": "off", "since": None, "reason": "The streaming switch is off. Stored history does not need it."}
    since = _iso(worker.get("since"))
    if worker.get("connected"):
        return {"state": "connected", "since": since,
                "reason": "The stream worker reports a connection. That is not evidence of current ticks."}
    return {"state": "not_connected", "since": since,
            "reason": _plain(worker.get("reason"), "The stream worker reports no connection.")}


def _env_only_providers() -> list[dict[str, Any]]:
    """Twelve Data, TickStream and OANDA, with the uses and limits of `services/provider_status.py`."""
    from services import provider_status  # noqa: PLC0415

    summaries = {"Twelve Data": ("twelvedata", "Stock and ETF history, and a stock price stream"),
                 "TickStream": ("tickstream", "Futures trades, book and verified bars, ETF and index levels, and GEX"),
                 "OANDA": ("oanda", "Spot forex quotes from a price stream")}
    out = []
    for row in provider_status.rows():
        pid, summary = summaries[row["provider"]]
        item = _provider(pid, row["provider"], summary, bool(row.get("configured")))
        item["used_by"] = list(_ENV_ONLY_USED_BY[pid])
        item["uses"], item["limits"] = _uses(row), [str(x) for x in row.get("limits") or []]
        if pid == "twelvedata":
            item["streamed_symbols"] = [str(x) for x in row.get("streamed_symbols") or []]
            item["connection"] = _stream_connection(bool(row.get("configured")))
        out.append(item)
    return out


#: What reads each `.env`-only provider (MAR-146: list which part of the terminal uses each source).
_ENV_ONLY_USED_BY = {
    "twelvedata": ["Stock and ETF history and live prices"],
    "tickstream": ["Futures live prices, order flow and entry plan", "ETF and index live values",
                   "GEX context"],
    "oanda": ["Forex live quotes and forex actionability"],
}

#: Every other market-data source of this build, one per `providers/` package (MAR-146). `key` is the
#: `configured_providers` name, `"databento"` or `"sentisense"`, or None for a keyless source. `stored`
#: says whether this page reads a local store of it. A source with no local store is read when a page
#: needs it, and kept in memory for a short time.
_SOURCES: list[dict[str, Any]] = [
    {"id": "databento", "name": "Databento", "key": "databento", "stored": True,
     "summary": "Futures daily history (bought and stored), CME order flow and the VX curve",
     "used_by": ["Verdict price reads of futures", "Order flow", "Term structure"]},
    {"id": "fred", "name": "FRED", "key": "fred", "stored": False,
     "summary": "Macro series and the release calendar",
     "used_by": ["Macro page", "Macro regime"]},
    {"id": "fed_h15", "name": "Federal Reserve H.15", "key": None, "stored": False,
     "summary": "US Treasury constant-maturity yields",
     "used_by": ["Macro page"]},
    {"id": "fed_fomc", "name": "Federal Reserve FOMC calendar", "key": None, "stored": False,
     "summary": "FOMC meeting dates",
     "used_by": ["Macro calendar"]},
    {"id": "bis", "name": "BIS", "key": None, "stored": False,
     "summary": "Central bank policy rates",
     "used_by": ["Macro page", "Rate differential"]},
    {"id": "eia", "name": "EIA", "key": "eia", "stored": False,
     "summary": "US crude oil stocks",
     "used_by": ["Macro page"]},
    {"id": "forex_factory", "name": "Forex Factory", "key": None, "stored": False,
     "summary": "Economic calendar of the current week",
     "used_by": ["Macro calendar"]},
    {"id": "cftc", "name": "CFTC", "key": None, "stored": False,
     "summary": "Commitments of Traders positioning",
     "used_by": ["Positioning (COT)"]},
    {"id": "cboe", "name": "Cboe", "key": None, "stored": False,
     "summary": "VX futures curve",
     "used_by": ["Term structure"]},
    {"id": "coinbase", "name": "Coinbase", "key": None, "stored": False,
     "summary": "Crypto live prices and the public trade tape",
     "used_by": ["Crypto live prices", "Crypto order flow", "Crypto price history"]},
    {"id": "sentisense", "name": "SentiSense", "key": "sentisense", "stored": False,
     "summary": "Company fundamentals and peer lists",
     "used_by": ["Fundamental Signals", "Fundamentals", "Comparable companies"]},
    {"id": "rss", "name": "RSS news wire", "key": None, "stored": False,
     "summary": "Public news feeds",
     "used_by": ["News wire"]},
    {"id": "alpaca", "name": "Alpaca", "key": "alpaca", "stored": False,
     "summary": "Tradable asset list for discovery, read only",
     "used_by": ["Screener", "Symbol search"]},
]

_READ_ON_DEMAND = {"state": "read_on_demand",
                   "reason": "This source is read when a page needs it and kept in memory for a short time. "
                             "No history of it is stored, so there is no stored coverage."}


def _key_present(key: str | None, configured: dict[str, bool]) -> bool | None:
    if key is None:
        return None
    if key == "databento":
        from dataservices import databento_reads  # noqa: PLC0415
        return bool(databento_reads.enabled())
    return bool(configured.get(key))


def _databento_days() -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """The stored Databento futures daily history per root, and the coverage state it gives."""
    from dataservices import databento_futures  # noqa: PLC0415

    try:
        rows = databento_futures.stored_coverage()
    except Exception as exc:  # noqa: BLE001 — a corrupt store is unavailable, never empty
        _log.warning("data sources: the futures daily store is unavailable (%s)", type(exc).__name__)
        return {"state": "unavailable", "reason": "The stored futures daily history could not be read."}, []
    if rows is None:
        return {"state": "absent", "reason": "This deployment holds no futures daily store."}, []
    if not rows:
        return {"state": "empty", "reason": "The futures daily store holds no day."}, []
    return {"state": "stored", "reason": "Stored futures daily history, one row per root."}, rows


def _other_providers(settings) -> list[dict[str, Any]]:
    """Every source in `_SOURCES`, with its configuration, its readers and its coverage state."""
    configured = settings.configured_providers()
    out = []
    for source in _SOURCES:
        present = _key_present(source["key"], configured)
        item = _provider(source["id"], source["name"], source["summary"], present, keyless=source["key"] is None)
        item["used_by"] = list(source["used_by"])
        if source["stored"]:
            item["coverage"], item["stored_days"] = _databento_days()
        else:
            item["coverage"] = dict(_READ_ON_DEMAND)
        out.append(item)
    databento = next(p for p in out if p["id"] == "databento")
    cap = settings.databento_max_pulls_per_day
    if isinstance(cap, int) and cap > 0:
        databento["allowance"] = {"state": "local_cap", "pulls_per_day": cap,
                                  "reason": "This is the terminal's own daily cap. The vendor's allowance is not known."}
    else:
        databento["allowance"] = {"state": "unknown",
                                  "reason": "The terminal sets no daily cap, and the vendor's allowance is not known. "
                                            "That does not mean unlimited."}
    return out


def _recording(entry: dict[str, Any]) -> dict[str, Any]:
    """One inventory entry: the named fields only, and no long per-date list."""
    out = {k: entry[k] for k in _RECORDING_FIELDS if k in entry}
    if isinstance(out.get("facts"), dict):
        out["facts"] = {k: v for k, v in out["facts"].items() if k != "dates"}
    return out


def _recordings() -> dict[str, Any]:
    from dataservices import research_sources  # noqa: PLC0415

    try:
        inventory = research_sources.inventory()
    except Exception as exc:  # noqa: BLE001 — one section's failure must not sink the page
        _log.warning("data sources: the recorded inventory is unavailable (%s)", type(exc).__name__)
        return {"ok": False, "reason": "The recorded inventory could not be read.", "sources": []}
    return {"ok": True, "basis": inventory.get("basis"), "notes": inventory.get("notes") or [],
            "sources": [_recording(e) for e in inventory.get("sources") or []]}


def _volume(row: dict[str, Any]) -> dict[str, Any]:
    """What the ingest reports say about volume. An ingest stores an absent volume as 0, so a 0 means
    zero or absent. A bar in two batches counts twice, so these counts are not stored-bar counts."""
    batches, complete = row.get("batches"), row.get("batches_with_volume_counts")
    bars, zero = row.get("batch_bars"), row.get("batch_zero_volume_bars")
    if not batches or complete != batches or not isinstance(bars, int) or not isinstance(zero, int) or bars <= 0:
        return {"state": "unknown", "reason": "The stored report does not say whether these bars hold volume."}
    if zero >= bars:
        return {"state": "unavailable",
                "reason": "Every reported bar holds a zero or no volume value. The report cannot tell a measured zero from an absent value."}
    if zero:
        return {"state": "partial", "batch_bars": bars, "batch_bars_zero_or_absent": zero,
                "reason": "Some reported bars hold a zero or no volume value. A bar in two batches counts twice."}
    return {"state": "reported", "batch_bars": bars,
            "reason": "Each reported bar holds a volume value above zero. A bar in two batches counts twice."}


def _series(row: dict[str, Any]) -> dict[str, Any]:
    # No stored fact counts gaps for the whole series. An intraday report appends one entry per batch. A
    # daily refresh keeps the facts of the last full batch at the top of its report.
    batches = row.get("batches")
    latest = None if not batches else {"gaps": row.get("latest_gaps"), "missing_share": row.get("latest_missing_share"),
                                       "largest_gap_bars": row.get("latest_largest_gap_bars")}
    missing, widest = row.get("missing_sessions"), row.get("max_gap_days")
    full = None if missing is None and widest is None else {"missing_sessions": missing, "max_gap_days": widest}
    quality = {"coverage": row.get("coverage"), "batches": batches, "latest_batch": latest, "last_full_batch": full}
    return {"symbol": row["symbol"], "interval": row["interval"],
            "identity": {"provider_symbol": row.get("provider_symbol"), "venue": row.get("exchange"),
                         "currency_base": row.get("currency_base"), "currency_quote": row.get("currency_quote"),
                         "instrument_type": row.get("instrument_type")},
            "first": row.get("first_ts"), "last": row.get("last_ts"), "rows": row.get("rows"),
            "validated_at": row.get("validated_at") or None, "scope": row.get("scope"),
            "quality": quality, "volume": _volume(row),
            "research_use": {"state": "not_decided", "reason": "A strategy's own data check decides this for each test."}}


def _stored_series() -> dict[str, Any]:
    from services import barstore  # noqa: PLC0415

    try:
        rows = barstore.validated_series_summary(MAX_SERIES + 1)
    except Exception as exc:  # noqa: BLE001 — a corrupt or old store is unavailable, never empty
        _log.warning("data sources: the validated series are unavailable (%s)", type(exc).__name__)
        return {"state": "unavailable", "reason": "The stored series could not be read.", "rows": []}
    if rows is None:
        return {"state": "absent", "reason": "This deployment holds no stored bar file.", "rows": []}
    return {"state": "read", "truncated": len(rows) > MAX_SERIES, "rows": rows[:MAX_SERIES]}


def _coverage(provider: dict[str, Any], stored_state: str) -> dict[str, Any]:
    """One coverage state for the list card (MAR-146). Stored bar series always count. A source that this
    page reads no store of says so, so "no coverage" never stands for "nothing answered"."""
    if provider["series"]:
        return {"state": "stored", "reason": "Stored bar series that the pages read."}
    recordings = provider.get("recordings") or {}
    if recordings.get("ok") is False:
        return {"state": "unavailable", "reason": "The recorded inventory could not be read."}
    if any(r.get("evidence") not in ("ABSENT", "UNAVAILABLE") for r in recordings.get("sources") or []):
        return {"state": "stored", "reason": "Recorded sources and verified bars in the TickStream store."}
    current = provider.get("coverage")
    if current is not None:
        return current
    if provider["id"] == "oanda":
        return dict(_READ_ON_DEMAND)
    if stored_state == "unavailable":
        return {"state": "unavailable", "reason": "The stored series could not be read."}
    return {"state": "empty", "reason": "No stored series of this source is listed."}


def view(*, now: datetime | None = None) -> dict[str, Any]:
    """The whole read. A failed section says so in its own place, and the rest still answers."""
    settings = get_settings()
    notes = []
    try:
        providers = _env_only_providers()
    except Exception as exc:  # noqa: BLE001 — a status block must never sink the page
        _log.warning("data sources: provider status is unavailable (%s)", type(exc).__name__)
        notes.append("The status of Twelve Data, TickStream and OANDA could not be read.")
        providers = [_provider("twelvedata", "Twelve Data", "Stock and ETF history, and a stock price stream", None),
                     _provider("tickstream", "TickStream", "Futures trades, book and verified bars", None),
                     _provider("oanda", "OANDA", "Spot forex quotes from a price stream", None)]
    try:
        providers += _other_providers(settings)
    except Exception as exc:  # noqa: BLE001 — a status block must never sink the page
        _log.warning("data sources: the other providers are unavailable (%s)", type(exc).__name__)
        notes.append("The other providers could not be listed.")

    by_id = {p["id"]: p for p in providers}
    if "tickstream" in by_id:
        by_id["tickstream"]["recordings"] = _recordings()
    stored = _stored_series()
    for row in stored["rows"]:
        pid = str(row.get("provider") or "unknown")
        if pid not in by_id:
            # Stored rows of a source that is not listed above stay visible.
            by_id[pid] = _provider(pid, pid, "Stored history from a source this page does not list", None)
            providers.append(by_id[pid])
        by_id[pid]["series"].append(_series(row))
    for provider in providers:
        provider["coverage"] = _coverage(provider, stored["state"])

    return {"contract": CONTRACT, "observed_at": (now or datetime.now(UTC)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "providers": providers,
            "stored_series": {"state": stored["state"], "reason": stored.get("reason"),
                              "truncated": stored.get("truncated", False), "limit": MAX_SERIES},
            "history_jobs": {"available": False,
                             "reason": "History downloads are not available from this page yet."},
            "notes": [*notes, "Stored rows with no provider record are not listed here."],
            "basis": "Local configuration and stored metadata only. No provider request was sent."}
