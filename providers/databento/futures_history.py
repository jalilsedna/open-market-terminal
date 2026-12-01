"""Databento requests for the daily futures history: symbology (free), the price of a request (free) and
the hourly bars of one contract (billed). MAR-118, owner decision 2026-11-10.

The owner's two choices (2026-11-10):

* **The contract of a day is the volume-rolled front month**, `<ROOT>.v.0` on `GLBX.MDP3`. Databento maps
  a continuous symbol to one instrument for each UTC date (`symbology.resolve`, `d0` inclusive, `d1`
  exclusive). It is the roll rule TickStream uses for the index futures since September 2026.
* **A daily bar is one CME trading day** (17:00 CT the evening before to 16:00 CT), built from `ohlcv-1h`
  of that one contract (`dataservices/databento_futures.py`). Databento's own `ohlcv-1d` is a UTC day,
  so its close is not the close of the CME day.

Supported symbology (Databento "Symbology", read 2026-11-10): `continuous → instrument_id` and
`instrument_id → raw_symbol`. A continuous symbol does not resolve to a raw symbol directly, so a root takes
two free symbology requests: its front-month map, then the codes of all its instruments together. Every function takes the client: the import script makes the one
`databento.Historical` (`scripts/databento_futures_import.py`), and the tests give a fake.
"""
from __future__ import annotations

import time
from collections.abc import Callable
from datetime import date, datetime
from typing import Any

DATASET = "GLBX.MDP3"
SCHEMA = "ohlcv-1h"
CURVE_SCHEMA = "ohlcv-1d"
MINUTE_SCHEMA = "ohlcv-1m"
TRADES_SCHEMA = "trades"
ROLL = "v"          # the owner's choice, 2026-11-10: volume roll
#: Waits before each new attempt of a FREE request that the vendor answered with a server fault (HTTP 5xx)
#: or a rate limit (429), or that did not get an answer. The box plan of 2026-11-10 lost NQ, ES and GC to one `BentoServerError`
#: each among about 250 serial requests. A billed request is never sent again by this module.
RETRY_WAITS_S = (2.0, 5.0, 15.0, 30.0)


def _transient(exc: Exception) -> bool:
    """A vendor server fault (HTTP 5xx), a rate limit (429), or a request with no answer: the SDK lets its
    HTTP library's connection and timeout errors through, and those are `OSError`s with no status. Any
    other 4xx (key, entitlement, a bad request) is never transient."""
    status = getattr(exc, "http_status", None)
    if isinstance(status, int):
        return status >= 500 or status == 429
    return isinstance(exc, OSError)


def _free(call: Callable[[], Any], *, stop: Callable[[], bool] | None = None) -> Any:
    """The answer of a FREE request (symbology, metadata), sent again after each wait in `RETRY_WAITS_S`
    while the failure is transient. The last failure is raised. When `stop` is given and returns True after
    a failure, there is no new attempt and no wait: the failure is raised at once."""
    for wait in (*RETRY_WAITS_S, None):
        try:
            return call()
        except Exception as exc:  # noqa: BLE001 — raised again unless transient with a wait left
            if wait is None or not _transient(exc) or (stop is not None and stop()):
                raise
            time.sleep(wait)
    raise AssertionError("unreachable")


def historical_client() -> Any:
    """The one `databento.Historical` of the import, from `DATABENTO_API_KEY`. Raises `RuntimeError` when
    the key is not set."""
    from config import get_settings
    key = get_settings().databento_api_key
    if not key:
        raise RuntimeError("DATABENTO_API_KEY is not set")
    import databento as db  # noqa: PLC0415 — lazy: the app imports without the SDK
    return db.Historical(key)


def continuous_symbol(root: str) -> str:
    """`NQ` → `NQ.v.0`, the volume-rolled front month."""
    return f"{root.strip().upper()}.{ROLL}.0"


def _intervals(response: dict, key: str) -> list[dict]:
    """The `[{d0, d1, s}]` mapping intervals of one requested symbol. Raises `ValueError` when the answer
    does not name the symbol, or an interval lacks a field: an incomplete map never picks a contract."""
    if not isinstance(response, dict) or not isinstance(response.get("result"), dict):
        raise ValueError("symbology answer has no result")
    rows = response["result"].get(key)
    if not isinstance(rows, list):
        raise ValueError(f"symbology answer does not name {key}")
    out = []
    for row in rows:
        if not isinstance(row, dict) or not all(row.get(k) for k in ("d0", "d1", "s")):
            raise ValueError(f"symbology interval of {key} lacks d0, d1 or s")
        out.append({"d0": str(row["d0"])[:10], "d1": str(row["d1"])[:10], "s": str(row["s"])})
    return sorted(out, key=lambda r: r["d0"])


def front_month_map(client: Any, root: str, start_date: str, end_date: str) -> list[dict]:
    """The instrument of `<ROOT>.v.0` for each UTC date in `[start_date, end_date)`, as intervals
    `{d0, d1, instrument_id}`. Free (symbology)."""
    key = continuous_symbol(root)
    answer = _free(lambda: client.symbology.resolve(
        dataset=DATASET, symbols=[key], stype_in="continuous", stype_out="instrument_id",
        start_date=start_date, end_date=end_date))
    return [{"d0": r["d0"], "d1": r["d1"], "instrument_id": int(r["s"])} for r in _intervals(answer, key)]


def contract_codes(client: Any, instrument_ids: list[int], start_date: str, end_date: str,
                   require_all: bool = True) -> dict[int, list[dict]]:
    """The raw symbols (for example `NQZ6`) of several instruments in `[start_date, end_date)`, in ONE free
    request: instrument → intervals `{d0, d1, code}`. The venue can give an instrument number to another
    contract later, so a code holds for its interval only (`code_in`). By default an id that the answer does
    not name, or whose interval lacks a field, raises `ValueError`. With `require_all=False` such an id is
    left out of the result."""
    keys = [str(int(i)) for i in dict.fromkeys(instrument_ids)]
    if not keys:
        return {}
    answer = _free(lambda: client.symbology.resolve(
        dataset=DATASET, symbols=keys, stype_in="instrument_id", stype_out="raw_symbol",
        start_date=start_date, end_date=end_date))
    out: dict[int, list[dict]] = {}
    for k in keys:
        try:
            intervals = _intervals(answer, k)
        except ValueError:
            if require_all:
                raise
            continue
        out[int(k)] = [{"d0": r["d0"], "d1": r["d1"], "code": r["s"]} for r in intervals]
    return out


def code_in(intervals: list[dict], first_day: str, last_day: str) -> str:
    """The one raw symbol of an instrument on every day of `first_day..last_day` (ISO dates). Raises
    `ValueError` when a day has no code or the days have more than one."""
    hit = sorted((iv for iv in intervals if iv["d0"] <= last_day and first_day < iv["d1"]), key=lambda iv: iv["d0"])
    codes = {iv["code"] for iv in hit}
    whole = (bool(hit) and hit[0]["d0"] <= first_day and last_day < hit[-1]["d1"]
             and all(a["d1"] >= b["d0"] for a, b in zip(hit, hit[1:], strict=False)))
    if len(codes) != 1 or not whole:
        raise ValueError(f"no single raw symbol for {first_day}..{last_day} ({len(codes)} found)")
    return codes.pop()


def hourly_request(instrument_id: int, start: str, end: str) -> dict:
    """The keywords of one `ohlcv-1h` request for one instrument: the same set prices it (`get_cost`) and
    buys it (`get_range`), so the price shown is the price of what is bought."""
    return {"dataset": DATASET, "symbols": [str(int(instrument_id))], "schema": SCHEMA,
            "stype_in": "instrument_id", "start": start, "end": end}


def overlap_request(instrument_ids: tuple[int, int], start: str, end: str) -> dict:
    """The keywords of one `ohlcv-1h` request for the two contracts of a roll over the same window: the
    same set prices it and buys it, as `hourly_request` does."""
    return {"dataset": DATASET, "symbols": [str(int(i)) for i in instrument_ids], "schema": SCHEMA,
            "stype_in": "instrument_id", "start": start, "end": end}


def minute_request(code: str, start: str, end: str) -> dict:
    """The keywords of one `ohlcv-1m` request for one contract by its raw symbol (for example `NQZ6`): the
    same set prices it and buys it. `hourly_frame` and `hourly_rows` read its answer, because an `ohlcv-1m`
    frame has the same columns as an `ohlcv-1h` frame. Used by the feed comparison
    (`dataservices/feed_compare.py`)."""
    return {"dataset": DATASET, "symbols": [str(code).strip().upper()], "schema": MINUTE_SCHEMA,
            "stype_in": "raw_symbol", "start": start, "end": end}


def trades_request(code: str, start: str, end: str) -> dict:
    """The keywords of one `trades` request for one contract by its raw symbol (for example `NQZ6`): the
    same set prices it and buys it. `trade_rows` reads its answer. Used by the span repair (MAR-297)."""
    return {"dataset": DATASET, "symbols": [str(code).strip().upper()], "schema": TRADES_SCHEMA,
            "stype_in": "raw_symbol", "start": start, "end": end}


def trade_rows(answer: Any) -> list[dict]:
    """The rows of a `trades` answer or frame, oldest first: `{ts_us, price, size, side}`. `ts_us` is the
    `ts_event` time (UTC microseconds), read from the `ts_event` column because the index is `ts_recv`. `side` is `A`, `B`, `N` or the raw value. No vendor call. An answer
    is turned into a frame here, so a `to_df` error comes after the billed call."""
    df = answer.to_df() if answer is not None and hasattr(answer, "to_df") else answer
    if df is None or df.empty:
        return []
    if "ts_event" in df.columns:
        col = df["ts_event"]
        ns = col.dt.as_unit("ns").astype("int64") if col.dtype.kind == "M" else col.astype("int64")
    elif df.index.name == "ts_event":
        ns = df.index.as_unit("ns").astype("int64")
    else:
        raise ValueError("the trades frame has no ts_event")
    stamps = (ns // 1000).tolist()
    out = [{"ts_us": int(ts), "price": float(price), "size": float(size), "side": str(side)}
           for ts, price, size, side in zip(stamps, df["price"], df["size"], df["side"], strict=True)]
    out.sort(key=lambda r: r["ts_us"])
    return out


def curve_request(root: str, start: str, end: str) -> dict:
    """The keywords of one `ohlcv-1d` request for every contract of one root (`GC.FUT`): the same set
    prices it and buys it. The root is stripped and upper-cased.

    Databento document, https://databento.com/docs/standards-and-conventions/symbology, read through
    a page summary and not in full: "All futures for a root symbol can be referenced using the parent
    symbol `[ROOT].FUT`". And: "This symbology is used by setting the `stype_in=parent` parameter in
    the API." The same page says `ES.FUT` includes futures spreads. The caller must handle spread rows."""
    return {"dataset": DATASET, "symbols": [f"{str(root).strip().upper()}.FUT"], "schema": CURVE_SCHEMA,
            "stype_in": "parent", "start": start, "end": end}


def data_end_s(client: Any, schema: str = SCHEMA) -> int:
    """The end of the data of `schema` the key can read (UTC seconds), from `metadata.get_dataset_range`.
    The default schema is `ohlcv-1h`. Free. Raises `ValueError` when the answer names no end."""
    answer = _free(lambda: client.metadata.get_dataset_range(dataset=DATASET)) or {}
    entry = (answer.get("schema") or {}).get(schema)
    end = entry.get("end") if isinstance(entry, dict) and entry.get("end") else answer.get("end")
    if not end:
        raise ValueError("the dataset range names no end")
    return int(datetime.fromisoformat(str(end).replace("Z", "+00:00")).timestamp())


def dataset_conditions(client: Any, start_date: str, *, stop: Callable[[], bool] | None = None) -> list[dict]:
    """The vendor's condition of each UTC date of the dataset from `start_date` to its last date
    (`metadata.get_dataset_condition`): `[{"date", "condition", "last_modified"}]`. Free. The condition is the
    vendor's word (`available`, `degraded`, `pending`, `missing`). Raises `ValueError` for an answer that is
    not a list of dated conditions. `stop` ends the retries of the free request (see `_free`)."""
    answer = _free(lambda: client.metadata.get_dataset_condition(dataset=DATASET, start_date=start_date),
                   stop=stop)
    if not isinstance(answer, list):
        raise ValueError("the dataset condition answer is not a list")
    out = []
    for item in answer:
        if not isinstance(item, dict):
            raise ValueError("a dataset condition entry is not a mapping")
        day, condition = item.get("date"), item.get("condition")
        if not (isinstance(day, str) and isinstance(condition, str) and condition):
            raise ValueError("a dataset condition entry names no date or no condition")
        date.fromisoformat(day)
        out.append({"date": day, "condition": condition, "last_modified": item.get("last_modified_date")})
    return out


def cost_usd(client: Any, request: dict, *, stop: Callable[[], bool] | None = None) -> float:
    """The USD price of one request. Free (metadata). `stop` ends the retries (see `_free`)."""
    return float(_free(lambda: client.metadata.get_cost(**request), stop=stop))


def hourly_answer(client: Any, request: dict) -> Any:
    """The vendor answer of one request, not yet a frame. BILLED once the vendor answers (MAR-207): a
    caller counts the cost after this call, before `hourly_rows` turns the answer into rows."""
    return client.timeseries.get_range(**request)


def hourly_frame(client: Any, request: dict) -> Any:
    """The `ohlcv-1h` frame of one request. BILLED once the vendor answers."""
    return hourly_answer(client, request).to_df()


def hourly_rows(df: Any) -> list[dict]:
    """The rows of an `ohlcv-1h` frame, oldest first: `{ts_s, instrument_id, open, high, low, close,
    volume}`. `ts_s` is the start of the hour (UTC seconds). No vendor call. An answer of
    `hourly_answer` is turned into a frame here, so a `to_df` error comes after the billed count."""
    if df is not None and hasattr(df, "to_df"):
        df = df.to_df()
    if df is None or df.empty:
        return []
    starts = (df.index.as_unit("s").astype("int64")).tolist()
    out = []
    for i, ts in enumerate(starts):
        row = df.iloc[i]
        out.append({"ts_s": int(ts), "instrument_id": int(row["instrument_id"]),
                    "open": float(row["open"]), "high": float(row["high"]), "low": float(row["low"]),
                    "close": float(row["close"]), "volume": float(row["volume"])})
    out.sort(key=lambda r: r["ts_s"])
    return out
