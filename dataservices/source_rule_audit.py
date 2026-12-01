"""Which source each tracked symbol gets under the one source rule (owner decision 2026-11-20, MAR-230).

A bounded, read-only measurement. It answers the open box questions of MAR-230 in one run:
  * Which symbols TickStream lists on THIS key, read from `GET /v1/symbols` (not from a screenshot).
  * Which of them the operator's registry and the code already read.
  * How deep the TickStream tick archive is for each symbol that the rule moves to TickStream.

The rule (MAR-230, owner 2026-11-20), as `plan_for` applies it:
  1. TickStream lists a symbol: the symbol reads TickStream only (`tickstream`). A listed row whose
     `streaming` flag is not true is `tickstream_not_streaming`: the vendor switches such a market on
     when a customer asks (`/docs/symbols`, read 2026-11-20). A listed row with no `streaming` flag
     (a bare symbol, for example) is `tickstream_streaming_unknown`: missing is not false.
  2. The nine OANDA pairs stay on OANDA (`oanda`), before any TickStream check.
  3. Coinbase supplies crypto spot (`crypto_spot`). TickStream crypto is CME futures.
  5. An ETF or an index that TickStream does not list is dropped (`drop`).
  6. A single stock that TickStream does not list stays on Twelve Data (`twelvedata_stock`).
  A row that no rule names is `outside_rule`: a futures root that TickStream does not list, and a
  forex pair outside the nine. The owner decides those.
  How a registry asset matches the catalog (`match_group`):
  * A futures row matches only a row of the `futures` group.
  * An ETF, index or equity row matches only a row of a group that is not `futures` and not an
    options group. `/docs/symbols` says "the options roots are listed beside" the futures. An
    options root is not a quote or a history read, so an ETF or index listed only there is
    `listed_options_only`, and a stock listed only there stays a stock (rule 6).
  * An equity row whose symbol is also a listed futures root (`CL`, `ES`, `SI`) is
    `ambiguous_equity_vs_future`: `services/instruments.py` says these tickers collide.
  Rule 4 (no index or ETF read on Twelve Data) has a temporary exception (owner decision 2026-11-20):
  the daily history of a listed ETF or index stays on Twelve Data until our own recording holds 200
  days. This module does not change any read. It only names the planned source.

What a run sends, and only that:
  * ONE `/v1/symbols` read through the official SDK (`providers/tickstream/sdk_archive.py`).
  * For each symbol planned on TickStream (`TICKSTREAM_PLANS`), the archive ladder of
    `dataservices/tickstream_history_probe.py` (one `history.ticks` call a step, one fallback for a
    step with no print). Serial, SDK retries off, a fixed request budget. It writes nothing.

What an answer says, and what it does not:
  * The catalog is the vendor's declaration at the time of the read. It is not exchange-verified.
  * `/docs/symbols` says futures rows carry `symbol`, `name`, `exchange`, `contract`, `contractSince`,
    `subscribed` and `streaming`. The docs do not say whether ETF and index rows appear in
    `/v1/symbols`, or under which key. `groups` lists every top-level key with its row count, so
    the run shows it.
  * A registry row stored as `equity` that is an ETF is planned as a stock. The registry asset is the
    only class this module reads.
  * The ladder statuses are the history probe's (`served`, `clamped`, `no_prints`, `refused`, ...).

The output holds symbols, flags, counts, codes, dates and timestamps. It never holds a key, a price, a
raw print or a vendor message.
"""
from __future__ import annotations

import re
from collections.abc import Callable, Iterable
from datetime import UTC, date, datetime
from typing import Any

from dataservices import oanda_quotes, tickstream_history_probe, tickstream_levels
from providers.tickstream import sdk_archive

SCHEMA = "source_rule_audit/1"
#: Rule 2: the nine pairs of the OANDA quote stream (MAR-179, MAR-219).
OANDA_PAIRS = frozenset(oanda_quotes.DEFAULT_SYMBOLS)
#: Our cash-index spelling -> the TickStream symbol `/docs/symbols` lists ("Indices & ETFs", read
#: 2026-11-20), from the one map `tickstream_levels.INDEX_SPELLING`. The docs list no Dow Jones index.
#: `DJI` is our guess at its name: if the catalog does not list it, the plan is `drop`.
INDEX_TICKSTREAM = {**tickstream_levels.INDEX_SPELLING, "^DJI": "DJI"}
#: The plans that move a symbol to TickStream (rule 1).
TICKSTREAM_PLANS = ("tickstream", "tickstream_not_streaming", "tickstream_streaming_unknown")
PLANS = (*TICKSTREAM_PLANS, "oanda", "crypto_spot", "twelvedata_stock",
         "drop", "listed_options_only", "ambiguous_equity_vs_future", "outside_rule")
FUTURES_GROUP = "futures"
#: Ladder statuses that are no answer from the vendor: the run did not measure that step.
UNMEASURED = frozenset({"failed", "not_attempted", "invalid"})
_SYMBOL = re.compile(r"[A-Z0-9]{1,12}")
#: The SDK takes a root of at most 6 characters (`sdk_archive._check_root`). A longer one is not probed.
_ROOT = re.compile(r"[A-Z0-9]{1,6}")
SKIPPED = "history ladder skipped (--no-history)"
_TEXT_MAX = 60

Fetch = tickstream_history_probe.Fetch


def _flag(row: dict, key: str) -> bool | None:
    return row[key] if isinstance(row.get(key), bool) else None


def _text(row: dict, key: str) -> str | None:
    value = row.get(key)
    if not isinstance(value, str):
        return None
    value = value.strip()
    return value[:_TEXT_MAX] if value.isprintable() else None


def catalog(body: object) -> dict[str, Any]:
    """The `/symbols` body -> `{groups, rows, unreadable}`. Pure.

    `groups` maps each top-level key to its row count (a list body is one group, `(list)`), or to its
    JSON type when the value is not a list. A row is a dict with a `symbol`, or a bare string. A
    symbol that is not 1 to 12 upper-case letters and digits is counted in `unreadable`."""
    if isinstance(body, dict):
        items = list(body.items())
    elif isinstance(body, list):
        items = [("(list)", body)]
    else:
        return {"groups": {}, "rows": [], "unreadable": 0, "reason": "the body is not an object or a list"}
    groups: dict[str, Any] = {}
    rows: list[dict[str, Any]] = []
    unreadable = 0
    for name, value in items:
        group = str(name)[:_TEXT_MAX]
        if not isinstance(value, list):
            groups[group] = type(value).__name__
            continue
        groups[group] = len(value)
        for row in value:
            raw = row if isinstance(row, str) else row.get("symbol") if isinstance(row, dict) else None
            symbol = raw.strip().upper() if isinstance(raw, str) else None
            if symbol is None or not _SYMBOL.fullmatch(symbol):
                unreadable += 1
                continue
            entry: dict[str, Any] = {"group": group, "symbol": symbol}
            if isinstance(row, dict):
                entry |= {"name": _text(row, "name"), "exchange": _text(row, "exchange"),
                          "subscribed": _flag(row, "subscribed"), "streaming": _flag(row, "streaming"),
                          "has_contract": isinstance(row.get("contract"), str) and bool(row["contract"])}
            rows.append(entry)
    return {"groups": groups, "rows": rows, "unreadable": unreadable}


def tickstream_key(asset: str, symbol: str) -> str:
    """Our spelling -> the symbol to look for in the catalog: `GC=F` -> `GC`, `^GSPC` -> `SPX`."""
    s = (symbol or "").strip().upper()
    if s.endswith("=F"):
        return s[:-2]
    return INDEX_TICKSTREAM.get(s, s)


def _is_options(group: str) -> bool:
    return "option" in group.lower()


def _quote_row(rows: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The first row of a group that is not `futures` and not an options group, or None."""
    return next((r for r in rows if r["group"] != FUTURES_GROUP and not _is_options(r["group"])), None)


def plan_for(asset: str, symbol: str, listed: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    """One `(asset, symbol)` -> `{asset, symbol, key, groups, matched_group, streaming, plan, rule}`
    (module docstring). `listed` maps a catalog symbol to all its catalog rows. Pure."""
    kind = (asset or "").strip().lower()
    sym = (symbol or "").strip().upper()
    key = tickstream_key(kind, sym)
    rows = listed.get(key, [])
    futures_row = next((r for r in rows if r["group"] == FUTURES_GROUP), None)
    row = futures_row if kind == "futures" else _quote_row(rows) if kind in ("etf", "index", "equity") else None
    out: dict[str, Any] = {"asset": kind, "symbol": sym, "key": key,
                           "groups": sorted({r["group"] for r in rows}),
                           "matched_group": row["group"] if row else None,
                           "streaming": row.get("streaming") if row else None}
    pair = sym.replace("/", "").replace("=X", "")
    if kind == "forex" and pair in OANDA_PAIRS:
        return {**out, "plan": "oanda", "rule": 2}
    if kind == "crypto":
        return {**out, "plan": "crypto_spot", "rule": 3}
    if kind == "equity" and futures_row is not None:
        return {**out, "plan": "ambiguous_equity_vs_future", "rule": None}
    if row is not None:
        flag = row.get("streaming")
        plan = ("tickstream" if flag is True else "tickstream_not_streaming" if flag is False
                else "tickstream_streaming_unknown")
        return {**out, "plan": plan, "rule": 1}
    if kind in ("etf", "index"):
        if any(_is_options(r["group"]) for r in rows):
            return {**out, "plan": "listed_options_only", "rule": None}
        return {**out, "plan": "drop", "rule": 5}
    if kind == "equity":
        return {**out, "plan": "twelvedata_stock", "rule": 6}
    return {**out, "plan": "outside_rule", "rule": None}


def _norm(asset: str, symbol: str) -> tuple[str, str]:
    return (asset or "").strip().lower(), (symbol or "").strip().upper()


def run(*, registry: Iterable[tuple[str, str]], code_reads: dict[tuple[str, str], list[str]],
        today: date | None = None, history: bool = True, fetch: Fetch | None = None,
        symbols: Callable[[], object] | None = None,
        progress: Callable[[dict[str, Any]], None] | None = None) -> dict[str, Any]:
    """The whole measurement. `registry` holds the operator's `(asset, symbol)` rows. `code_reads` maps
    an `(asset, symbol)` that the code reads by name to where it is read. `fetch` and `symbols` default
    to the official SDK. `progress` gets each ladder result when it is complete."""
    today = today or datetime.now(UTC).date()
    summary: dict[str, Any] = {"schema": SCHEMA, "today": today.isoformat(),
                               "ladder_days": list(tickstream_history_probe.LADDER_DAYS),
                               "sdk_version": sdk_archive.sdk_version()}
    if fetch is None or symbols is None:
        try:
            sdk_client = sdk_archive.client(timeout_s=tickstream_history_probe.REQUEST_TIMEOUT_S)
        except sdk_archive.ArchiveError as exc:
            return {**summary, "ok": False, "code": exc.code, "reason": exc.reason}
        fetch = fetch or (lambda root, s, e, limit: sdk_archive.history_ticks(sdk_client, root, s, e, limit=limit))
        symbols = symbols or (lambda: sdk_archive.symbols(sdk_client))
    try:
        cat = catalog(symbols())
    except sdk_archive.ArchiveError as exc:
        return {**summary, "ok": False, "code": exc.code, "reason": "the /symbols read failed"}
    summary["catalog"] = cat
    if not cat["rows"]:
        return {**summary, "ok": False, "code": "empty_catalog",
                "reason": "the /symbols body has no readable row"}
    listed: dict[str, list[dict[str, Any]]] = {}
    for row in cat["rows"]:
        listed.setdefault(row["symbol"], []).append(row)

    registry_rows = [plan_for(a, s, listed) for a, s in sorted({_norm(a, s) for a, s in registry})]
    where: dict[tuple[str, str], set[str]] = {}
    for (a, s), places in code_reads.items():
        where.setdefault(_norm(a, s), set()).update(places)
    code_rows = [{**plan_for(a, s, listed), "read_by": sorted(where[(a, s)])} for a, s in sorted(where)]
    tracked = {r["key"] for r in registry_rows + code_rows}
    summary["registry"] = registry_rows
    summary["code_reads"] = code_rows
    summary["listed_not_read"] = sorted(set(listed) - tracked)
    #: Registry rows only. The code reads have their own rows in `code_reads`.
    summary["plan_counts"] = {p: sum(1 for r in registry_rows if r["plan"] == p) for p in PLANS}

    moving = {r["key"] for r in registry_rows + code_rows
              if r["plan"] in TICKSTREAM_PLANS}
    roots = sorted(k for k in moving if _ROOT.fullmatch(k))
    summary["ladder_roots"] = roots
    summary["ladder_not_probed"] = sorted(moving - set(roots))
    summary["history"] = []
    if history and roots:
        budget = 2 * len(roots) * len(tickstream_history_probe.LADDER_DAYS)
        state = tickstream_history_probe.RunState(budget)
        for root in roots:
            result = tickstream_history_probe.probe_root(root, today, fetch, state)
            summary["history"].append(result)
            if progress is not None:
                progress(result)
        summary["requests_sent"] = 1 + budget - state.budget
        summary["stopped"] = state.stop
    else:
        summary["requests_sent"] = 1
        summary["stopped"] = None if history else SKIPPED
    # A refused step is a vendor answer and counts as measured. A failed, unattempted or invalid step
    # is no answer: the run is not ok, so a missing measurement never reads as a result.
    summary["history_unmeasured"] = sorted({r["root"] for r in summary["history"]
                                            if any(s["status"] in UNMEASURED for s in r["steps"])})
    summary["ok"] = summary["stopped"] in (None, SKIPPED) and not summary["history_unmeasured"]
    return summary
