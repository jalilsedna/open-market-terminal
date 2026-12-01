"""Market data functions for V2 — Watchlist (SPEC.md §4 V2).

Thin fetch→normalize→cache wrappers for daily OHLCV: futures, crypto, FX,
equities, ETFs, and spot/cash proxies. Every path here is a client this repository owns —
Twelve Data over direct REST (a read that no current source serves raises the typed `provider_retired`). Equity, ETF and cash-index history go through
`dataservices/price_history.py`; neither OpenBB nor Yahoo is reached from this module (`docs/openbb-removal.md` §C.4).
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

from cache import EMPTY_TTL_SECONDS, by_interval
from cache.store import cached
from circuit import guarded
from config import get_settings
from dataservices import fetch, oanda_candles, oanda_quotes, price_history, symbol_map
from dataservices.macro import _stamp_provider  # the one provenance stamp (`macro.served_provider`)
from marketdata import daily_bars, provider_state
from providers.coinbase import client as coinbase
from providers.twelvedata import client as twelvedata

#: The cache category of every `(symbol, start_date, interval)` bar fetcher here, resolved per call:
#: `eod` for daily bars, `intraday` (60 s) when a caller passes an intraday interval — `entry` and
#: `killzone` do, through `custom_watchlist.FETCHERS`. A fixed `eod` pinned those intraday reads for
#: 24 hours (`cache.bars_category`).
_BARS = by_interval(2)


def _is_empty(rows) -> bool:
    """A daily OHLCV fetch that returned no rows is a degraded feed, not a flat
    market — count it toward the circuit breaker so a persistently-empty symbol
    (e.g. an out-of-entitlement provider returning [] without raising) becomes
    visible instead of silently dropping the factor. Daily fetchers only:
    intraday emptiness off-hours is normal and must NOT trip a breaker."""
    return not rows


# Row marker naming the instrument that ACTUALLY served a series, when a read fell back to a
# different one (an index with no provider coverage → its tracking ETF). The rows are correct
# data for the wrong instrument — QQQ prints ~661 where NQ prints ~24,000 — so the substitution
# has to travel WITH the data: a caller that only sees prices reads that gap as a market fact.
_SERVED_BY = "_served_by"
# What KIND of instrument served it — "tracking ETF" (a different price level) is the one kind stamped
# today; the surfaces keep their wording for any row still carrying another kind ("cash index",
# "spot FX", "commodity quote").
_SERVED_KIND = "_served_kind"


def _stamp_substitution(rows: list[dict], served_by: str, kind: str = "tracking ETF") -> list[dict]:
    """Label a substituted series with the instrument that really served it, and its kind.

    Copies each row rather than mutating: the fallback fetcher is `@cached`, so the list it
    returns is the SHARED cached series for that ETF — stamping it in place would make a
    genuine `etf_history('QQQ')` read look substituted too.
    """
    return [{**row, _SERVED_BY: served_by, _SERVED_KIND: kind} for row in rows]


def substituted_symbol(rows: object) -> str | None:
    """The instrument that served `rows` when it is NOT the one that was asked for, else None.

    Read this on any series whose symbol could route through an index (futures spot proxies,
    index futures) before showing a price or comparing it against another symbol's. Tolerates
    an empty/degraded read.
    """
    if not isinstance(rows, list) or not rows or not isinstance(rows[0], dict):
        return None
    return rows[0].get(_SERVED_BY)


def substitution_kind(rows: object) -> str | None:
    """What kind of instrument `substituted_symbol(rows)` is ("tracking ETF" since brief 76 R6), else
    None. Tolerates an empty/degraded read."""
    if substituted_symbol(rows) is None:
        return None
    return rows[0].get(_SERVED_KIND)  # type: ignore[index]


# Row marker for a stitched continuous series that covers LESS of the asked span than it seems
# (brief 65 S3 / 69 T4 write this key for
# TickStream-built candles, never a second one). Read it with `partial_coverage(rows)`.
_PARTIAL_COVERAGE = "_partial_coverage"


def partial_coverage(rows: object) -> float | None:
    """The coverage fraction stamped on an INCOMPLETE stitched series, else None (a complete
    series, or any other source, carries no stamp). Provider-neutral reader of the one stamp —
    a surface shows it beside the data instead of presenting a thin history as a full one
    (brief 65 S0b). Tolerates an empty/degraded read."""
    if not isinstance(rows, list) or not rows or not isinstance(rows[0], dict):
        return None
    return rows[0].get(_PARTIAL_COVERAGE)


def _served_by(rows: list[dict], provider: str) -> list[dict]:
    """Copies of `rows` stamped with the provider that served them (`_provider`, the stamp
    `price_history` and `twelvedata` already put on theirs), so a label read off the rows names this
    leg too (`docs/defects.md` §7 item 76). Copies: the rows can be a shared cached series."""
    return [{**r, "_provider": provider} for r in rows]


#: `futures_history` with no `start_date`: the readers' own window (400 days, `custom_watchlist._metrics`).
_DEFAULT_LOOKBACK_DAYS = 400

#: The pairs whose DAILY history is the OANDA read only (owner decision 2026-11-16, MAR-219, stage 2):
#: the nine pairs of the OANDA quote stream. No other source answers for them.
OANDA_DAILY_PAIRS = frozenset(oanda_quotes.DEFAULT_SYMBOLS)
#: The name of that series for `selected_daily_series`.
OANDA_DAILY_SERIES = "oanda_midpoint_daily_1700_new_york"
#: A daily OANDA read with no `start_date` starts this many calendar days back. Twelve Data answered
#: such a read with at most 5000 rows, weekend rows included.
OANDA_DEFAULT_LOOKBACK_DAYS = 5000


def _oanda_pair(symbol: str) -> str | None:
    """`symbol` as a six-letter pair of `OANDA_DAILY_PAIRS` ('EUR/USD' and 'EURUSD=X' included), or None."""
    pair = (symbol or "").strip().upper().replace("=X", "").replace("/", "")
    return pair if pair in OANDA_DAILY_PAIRS else None


def selected_daily_series(symbol: str) -> str | None:
    """The name of the series that a setting selects for the daily read of `symbol`, or None. Pure of I/O.

    MAR-118 (owner decision 2026-11-11): when the selected store does not answer, a reader reads no other
    source. `barstore.splice_stored` asks this, because a failed read passes it no row that names the
    series. The order is the order of `futures_history`. A root of the stored Databento series always has one.

    MAR-219: a pair of `OANDA_DAILY_PAIRS` names the OANDA daily series. The stored history of such a pair
    is a Twelve Data series, so a failed OANDA read does not read it alone."""
    if _oanda_pair(symbol):
        return OANDA_DAILY_SERIES
    if not (symbol or "").strip().upper().endswith("=F"):
        return None             # only a futures continuation symbol reaches `futures_history`
    from dataservices import databento_futures
    if databento_futures.root_of(symbol) in databento_futures.ROOTS:
        return databento_futures.SERIES_ADJUSTED
    return None


@cached(_BARS, cache_empty_for=EMPTY_TTL_SECONDS)
@guarded(detect_error=_is_empty)
def futures_history(
    symbol: str, start_date: str | None = None, interval: str = "1d"
) -> list[dict]:
    """OHLCV for a futures continuation symbol (e.g. 'NQ=F'). Only the contract's own series answers.

    A daily read of a stored Databento root (NQ, ES, GC, 6E, 6B, YM, HG, SI) is that stored series. Every
    other root, and every interval other than a day, raises `provider_retired`. The tracking-ETF stand-in
    (QQQ, SPY, DIA, IWM) was removed by MAR-119 (owner decision 2026-11-16): it trades at a different
    price level from the future, and no symbol reads another instrument's prices.
    """
    # Owner exception to the TickStream-only rule (MAR-230 decisions of 2026-11-20, confirmed in MAR-256 on
    # 2026-11-24): live and intraday futures reads are TickStream only, but the daily history of the 8 stored
    # roots stays this Databento series. The 200-day switch to TickStream daily was stopped. Do not remove this
    # branch for the TickStream-only rule. The daily timer (`deploy/futures-daily-import.sh`) buys new days,
    # limit 0.10 USD a leg (MAR-256 choice 2).
    # MAR-118 (owner decision 2026-11-10, ratio-adjusted): a daily read of NQ, ES, GC, 6E, 6B, YM, HG or SI is the
    # stored Databento history, back-adjusted at each measured roll. An absent, empty or stale store raises
    # `NoStoredSeries` with the store's reason;
    # no other source is mixed in. MAR-190 group 2 removed the selector `futures_daily_history_source`. Its
    # box value was `databento_adjusted`, so this branch is always taken for those roots. PR B removed the
    # TickStream daily branch that followed: its roots (NQ, ES) are stored Databento roots, so it was never reached.
    if interval in ("1d", "1day"):
        from dataservices import databento_futures
        root = databento_futures.root_of(symbol)
        if root in databento_futures.ROOTS:
            first = (date.fromisoformat(start_date[:10]) if start_date
                     else date.today() - timedelta(days=_DEFAULT_LOOKBACK_DAYS))
            out = databento_futures.read_adjusted(root, first, date.today())
            if not out["rows"]:
                raise databento_futures.NoStoredSeries(root, out.get("reason") or "no stored day in the range")
            if out.get("unmeasured_roll") and out.get("coverage", 1.0) < 1.0:
                # A roll without a measured ratio ends the series there. The one partial-coverage stamp
                # says so on the first row, so a reader never shows the short history as the whole range.
                head = {**out["rows"][0], _PARTIAL_COVERAGE: out["coverage"],
                        "_series_truncated_at": out["unmeasured_roll"]}
                return [head, *out["rows"][1:]]
            return out["rows"]
    # MAR-119 (owner decision 2026-11-16): a future never reads another instrument's prices. The
    # tracking-ETF stand-in (QQQ, SPY, DIA, IWM) is removed. A root or an interval with no own series
    # has no source.
    raise provider_state.ProviderRetired(f"{symbol} futures history at {interval}: no own series")


@cached("intraday")
@guarded()
def equity_intraday(
    symbol: str, interval: str = "5m", start_date: str | None = None
) -> list[dict]:
    """Intraday OHLCV for a US equity or ETF from Twelve Data (MAR-214, owner order 2026-11-23).

    The intervals are 1m, 5m, 15m, 30m, 1h and 4h. The read is `price_history.fetch` with the intraday
    source: one request and one credit of the equity budget, the instrument and interval proven by the
    answer's `meta`, the shared validation, and no forming bar. Every row keeps its own timestamp (New
    York local start) and carries `_provider` `twelvedata`. There is no fallback to another provider.
    Raises `price_history.HistoryUnavailable` with a `kind`, and returns `[]` only when Twelve Data
    answered with no bars. Freshness is NOT claimed here: a consumer classifies it from the bar
    timestamps (`bar_freshness.classify`). The delay of US equity bars on this plan is not measured. The
    depth of each interval is not measured. Only the 1h read was checked on the box (2026-10-31, AAPL)."""
    return price_history.fetch(symbol, start_date=start_date, interval=interval, route="equity_intraday",
                               source=price_history.INTRADAY_SOURCE)


# --------------------------------------------------------------------------------------------- #
# FX intraday / weekly / monthly: Twelve Data inside ONE deadline (brief 60 PR3, MT04)
# --------------------------------------------------------------------------------------------- #

def _budget() -> float:
    """Seconds for the WHOLE read — the per-route fetch ceiling. `<= 0` is the setting's documented
    "no guard" (`fetch.with_timeout`): the read then runs unbounded."""
    return float(get_settings().obb_fetch_timeout or 0)


def _twelvedata_read(symbol: str, td_read: Callable[[], list[dict]]) -> list[dict]:
    """Twelve Data, inside the read's deadline. It is this chain's one leg and keeps its contract: rows stamped with the provider that served them
    (`macro.served_provider`), their own timestamps untouched; `[]` when it answered with no bars; any
    failure — no key included — is a typed `price_history.HistoryUnavailable` (`price_history._classify`),
    as it was when both legs failed."""
    budget = _budget()
    try:
        rows = fetch.with_timeout(td_read, timeout=0 if budget <= 0 else budget,
                                  label=f"twelvedata {symbol}")
    except Exception as exc:  # noqa: BLE001 — classified with the one table
        kind, reason = price_history._classify(exc)
        raise price_history.HistoryUnavailable(kind, symbol, f"Twelve Data: {reason}") from None
    return _stamp_provider(rows, "twelvedata") if rows else []


@cached("intraday")
@guarded()
def fx_intraday_yf(
    symbol: str, interval: str = "15m", start_date: str | None = None
) -> list[dict]:
    """Intraday OHLCV for an FX pair or spot metal (XAU/XAG) from **Twelve Data** (EUR/USD, XAU/USD —
    the spot source that serves the metals Yahoo delisted), inside one deadline (`_twelvedata_read`).
    `[]` when Twelve
    Data answers with no bars; a pair it does not serve (e.g. silver intraday, which it 404s on the free
    tier) raises a typed `HistoryUnavailable` — never a bad bar. Powers the killzone setup, entry-watch
    monitor and profile-edge, which all degrade on it. Legacy `_yf` name kept.

    MAR-224: a pair of `OANDA_DAILY_PAIRS` at an OANDA intraday interval is the read of `fx_history`,
    OANDA only. Twelve Data gets no request for it, also when the OANDA read fails."""
    if _oanda_pair(symbol) and _oanda_interval(interval):
        return fx_history(symbol, start_date=start_date, interval=interval)
    return _twelvedata_read(
        symbol, lambda: twelvedata.history(symbol, interval=interval, start_date=start_date, strict=True))


@dataclass(frozen=True)
class _Refusal:
    """A DETERMINISTIC crypto or FX/metals refusal (`venue_unavailable`, `identity_mismatch`,
    `history_invalid`) as a cacheable answer.

    Raised, it was never memoized (a raise is not a value) and it counted toward the breaker: one
    verdict re-asked Twelve Data from each section, and after three the breaker answered "provider
    paused after repeated failures" instead of the venue reason. Returned, it is memoized for the
    short negative TTL and is not a provider-health failure; `crypto_history` / `fx_history`
    re-raise it."""

    kind: str
    symbol: str
    detail: str


def _refused_or_empty(value: object) -> bool:
    """The short negative TTL for an empty answer AND for a deterministic refusal."""
    return isinstance(value, _Refusal) or not value


def crypto_history(
    symbol: str, start_date: str | None = None, interval: str = "1d"
) -> list[dict]:
    """OHLCV for a crypto USD pair (e.g. 'BTC-USD') from ONE instrument.

    🔴 DAILY BARS READ COINBASE EXCHANGE DIRECTLY (owner decision 2026-11-16, MAR-215), for every
    coin, BTC included. Twelve Data lists 11 of the 12 coins on no Coinbase venue, so 151 verdicts
    had no price. Now: `GET /products/{id}` proves the product (`_coinbase_identity_reasons`: the
    id, base and quote USD), then `coinbase.daily_candles` pages the candles from the start day.
    There is no fallback to Twelve Data. The rules below stay: USD only, finite OHLC,
    `daily_bars.check`, no missing day, completed days only. Every row carries `_provider`
    `coinbase` and the identity `coinbase.EXCHANGE`. That identity is not the stored history's
    (Twelve Data), so `barstore.splice_stored` does not join the two. Intraday crypto (1m to 4h)
    reads Coinbase Exchange too (owner decision 2026-11-19, MAR-227, `_coinbase_intraday`). Weekly
    and monthly crypto still read Twelve Data's `twelvedata.CRYPTO_USD_VENUE`, as described below.

    🔴 NO OTHER SOURCE (owner decision 2026-10-20, `docs/defects.md` §7 item 55). This read used to
    ask Twelve Data with no venue — and unasked, Twelve Data serves Binance
    labelled "US Dollar", which production `/regime/BTC-USD` spliced behind the Coinbase Pro
    history. Now: one request, venue named; the answer's own `meta` must prove the pair, the
    interval, US Dollar and the venue (`twelvedata.identity_reasons` — the ingest's rule); another venue and a USDT/USDC quote are never asked. The cache identity carries the venue
    and the price rule (`CRYPTO_RULE`), so nothing memoized under another policy is re-served.

    🔴 A NON-FINITE PRICE IS REFUSED (`docs/defects.md` §7 item 60). A NaN or ±inf open, high, low
    or close parsed as a float and reached `market_setup`, whose `_num` dropped it: the previous
    close was measured as current. An answer carrying one anywhere is now `history_invalid`
    (`daily_bars.finite_ohlc`; nothing dropped, no window cut).

    🔴 A DAILY ANSWER PASSES THE STORED SERIES' RULE (`docs/defects.md` §7 item 62). Until then a
    finite-but-impossible bar (high below low, a close outside the range, a zero price), a
    duplicated day, a hole, a non-plain date and a bar dated after today were served as given.
    Now a daily answer is checked by `marketdata/daily_bars.check` — every day a crypto session
    (no FX weekday calendar), a duplicate refused whether or not its bars agree, today's
    still-printing bar checked too — and any failure refuses the WHOLE answer
    as `history_invalid`, naming the located dates: no bar dropped, repaired or filled, no reduced
    window (FX/metals only). Intraday, weekly and monthly crypto are not validated here.

    🔴 NO MISSING DAY (owner decision 2026-10-21, `docs/defects.md` §7 item 64). Item 62 allowed one
    missing day at a time and up to 2 % of the span, an allowance nobody had decided — so the same
    holes passed a long read and failed a short one. Now consecutive bars are one day apart or the
    answer is refused. A passing daily answer carries `VALIDATION` (`_crypto_daily_validation`):
    `coverage` `full` (the requested window, every day) or `limited` (history begins later; why is
    not established), the bars, first/last bar and missing days (0).

    🔴 ONLY COMPLETED DAYS ARE SERVED (owner authorization 2026-10-21, `docs/defects.md` §7 item 65).
    The newest served bar validates the answer but is left out of it: it is still forming, or its
    completion cannot be verified (the venue's daily candle boundary is not established). So no
    reader takes a forming bar's close or range as a completed day; `VALIDATION` keeps the served
    `last_bar` beside `completed_through`, the last day served on.

    Raises `price_history.HistoryUnavailable`: `venue_unavailable` for a non-USD pair (no request)
    or a pair the venue does not serve (box 2026-10-20: ADA, AVAX, BNB, DOT, ETH, LINK, LTC and XRP
    answered 404); `identity_mismatch` when the answer does not prove the instrument;
    `history_invalid` when it carries a non-finite price or a daily answer fails the rule; otherwise the
    classified failure (`price_history._classify`). `[]` when the venue answered with no bars.
    Every row carries `_provider` and the verified instrument (`twelvedata.IDENTITY`) — a daily row
    also `VALIDATION` — with its own timestamp untouched. A deterministic refusal is memoized for the short negative TTL
    (`_Refusal`); transient failures (429, timeout, …) raise uncached, as before."""
    answer = crypto_history_answer(symbol, start_date=start_date, interval=interval)
    if isinstance(answer, _Refusal):
        raise price_history.HistoryUnavailable(answer.kind, answer.symbol, answer.detail)
    return answer


#: The cache identity of `crypto_history` (`cached(version=…)`): the pinned venue and the rule its
#: prices pass. Bump the suffix whenever that rule changes, so nothing memoized under an older one —
#: before `docs/defects.md` §7 item 60, an answer carrying a non-finite price; before item 62
#: (`finite-ohlc-1`), a daily answer with an impossible bar, a duplicate day or a hole; before item
#: 64 (`validated-daily-1`), one with up to 2 % scattered missing days and no validation record;
#: before item 65 (`contiguous-daily-1`), a daily answer still carrying its forming newest bar — is
#: ever re-served.
#: Before MAR-215 (`completed-daily-1`), a daily answer from Twelve Data's venue.
#: Before MAR-227 (`completed-daily-2`, `-3`), an intraday or weekly answer from Twelve Data's venue.
CRYPTO_RULE = f"{coinbase.EXCHANGE}-daily-intraday-weekly|{twelvedata.CRYPTO_USD_VENUE}|completed-daily-4"


@cached(_BARS, cache_empty_for=EMPTY_TTL_SECONDS, empty_when=_refused_or_empty,
        version=CRYPTO_RULE)
@guarded(detect_error=_is_empty)
def crypto_history_answer(
    symbol: str, start_date: str | None = None, interval: str = "1d"
) -> list[dict] | _Refusal:
    """`crypto_history`'s cached, breaker-guarded read: the rows, or a `_Refusal`."""
    # Normalize a rebranded ticker (e.g. legacy 'MATIC-USD' → 'POL-USD') before any provider
    # call — the retired pair 404s everywhere, so a stored/legacy symbol must resolve to the
    # live one here, the single crypto-history chokepoint (FETCHERS['crypto']).
    symbol = symbol_map.canonical_crypto(symbol)
    venue = twelvedata.CRYPTO_USD_VENUE
    if twelvedata._pair(symbol).rpartition("/")[2] != "USD":
        return _Refusal(
            "venue_unavailable", symbol,
            "only USD pairs are served; a stablecoin or other quote never stands in for USD")
    if _is_daily(interval):
        return _coinbase_daily(symbol, start_date)
    if interval in COINBASE_INTRADAY:
        return _coinbase_intraday(symbol, interval, start_date)
    built = OANDA_BUILT.get(twelvedata._INTERVALS.get(str(interval).strip().lower(), str(interval).strip().lower()))
    if built in ("week", "month"):
        return _coinbase_built(symbol, built, start_date)
    budget = _budget()
    try:
        rows, meta = fetch.with_timeout(
            lambda: twelvedata.series(symbol, interval=interval, start_date=start_date,
                                      exchange=venue),
            timeout=0 if budget <= 0 else budget, label=f"twelvedata {symbol}")
    except Exception as exc:  # noqa: BLE001 — classified; there is no second source to try
        kind, reason = price_history._classify(exc)
        if getattr(exc, "status", None) == 404:      # the pair is not listed on the venue
            return _Refusal("venue_unavailable", symbol, f"Twelve Data: {reason} on {venue}")
        raise price_history.HistoryUnavailable(kind, symbol, f"Twelve Data ({venue}): {reason}") from None
    if not rows:
        return []
    if why := twelvedata.identity_reasons(symbol, meta, interval=interval, exchange=venue):
        return _Refusal("identity_mismatch", symbol, "; ".join(why))
    if bad := [str(r.get("date")) for r in rows if not daily_bars.finite_ohlc(r)]:
        return _Refusal("history_invalid", symbol,
                        f"ohlc: {len(bad)} non-finite bar(s) (first {bad[0]}, last {bad[-1]}); "
                        f"a NaN or infinite price is never served")
    return twelvedata.stamp_identity(rows, meta, interval=interval)


def _coinbase_identity_reasons(symbol: str, product: dict) -> list[str]:
    """Why Coinbase's own product record does not prove `symbol` as asked; [] when it does. Pure.
    The product id, the base and the quote (USD) must match. Asking for the id is no proof. The
    product `status` (for example `delisted`) is not identity: an old last bar is judged stale by
    the freshness rule, not here."""
    base, _, quote = twelvedata._pair(symbol).partition("/")
    want = {"id": f"{base}-{quote}", "base_currency": base, "quote_currency": quote}
    return [f"identity: product {key} {product.get(key)!r}, asked for {val!r}"
            for key, val in want.items()
            if str(product.get(key) or "").strip().upper() != val]


def _coinbase_stamp(rows: list[dict], product: dict) -> list[dict]:
    """Copies of `rows` with the verified instrument (`twelvedata.IDENTITY`, the fields of
    `barstore._IDENTITY_FIELDS`) and `_provider`. Call only after `_coinbase_identity_reasons`."""
    ident = {"provider": coinbase.PROVIDER_NAME, "provider_symbol": product.get("id"),
             "exchange": coinbase.EXCHANGE, "currency_quote": product.get("quote_currency"),
             "interval": "1d"}
    return [{**r, "_provider": coinbase.PROVIDER_NAME, twelvedata.IDENTITY: ident} for r in rows]


def _coinbase_daily(symbol: str, start_date: str | None) -> list[dict] | _Refusal:
    """The daily crypto read (MAR-215): Coinbase Exchange only, inside one deadline. The rows, `[]`,
    or a `_Refusal`. A transient failure raises the classified `HistoryUnavailable`, uncached."""
    first = daily_bars.day(str(start_date)[:10]) if start_date else None
    if start_date and first is None:
        return _Refusal("history_invalid", symbol, "the start date is not a YYYY-MM-DD day")
    now = _utc_now()
    budget = _budget()
    # The paging stops at the read's own deadline, so a read that `fetch.with_timeout` abandoned
    # sends no further request.
    deadline = time.monotonic() + budget if budget > 0 else None

    def read() -> tuple[dict, list[dict]]:
        product = coinbase.product(symbol)
        if _coinbase_identity_reasons(symbol, product):
            return product, []                        # refused below: no candle request is made
        return product, coinbase.daily_candles(symbol, start=first, now=now, deadline=deadline)

    try:
        product, rows = fetch.with_timeout(read, timeout=0 if budget <= 0 else budget,
                                           label=f"coinbase {symbol}")
    except Exception as exc:  # noqa: BLE001 — classified; there is no second source to try
        kind, reason = price_history._classify(exc)
        if getattr(exc, "status", None) == 404:      # the venue does not list the product
            return _Refusal("venue_unavailable", symbol, f"{coinbase.EXCHANGE}: {reason}")
        raise price_history.HistoryUnavailable(kind, symbol, f"{coinbase.EXCHANGE}: {reason}") from None
    if why := _coinbase_identity_reasons(symbol, product):
        return _Refusal("identity_mismatch", symbol, "; ".join(why))
    if not rows:
        return []
    if bad := [str(r.get("date")) for r in rows if not daily_bars.finite_ohlc(r)]:
        return _Refusal("history_invalid", symbol,
                        f"ohlc: {len(bad)} non-finite bar(s) (first {bad[0]}, last {bad[-1]}); "
                        f"a NaN or infinite price is never served")
    checked = _crypto_daily_check(rows)
    if why := _crypto_daily_defects(rows, checked):
        return _Refusal("history_invalid", symbol, why)
    validation = _crypto_daily_validation(checked, start_date)
    # Only COMPLETED days are served (§7 item 65): the whole answer was validated above — so a hole
    # before the newest bar is still refused — then its newest bar is left out. Nothing else is.
    through = validation["completed_through"]
    return [{**r, VALIDATION: validation} for r in _coinbase_stamp(rows, product)
            if through is not None and str(r.get("date")) <= through]


#: Crypto intraday on Coinbase Exchange (owner decision 2026-11-19, MAR-227): interval → (the
#: documented granularity read, how many of its buckets make one bar). 30m, 2h and 4h are built from
#: 15m and 1h buckets on the UTC grid. Weekly and monthly crypto still read Twelve Data.
COINBASE_INTRADAY = {"1m": (60, 1), "1min": (60, 1), "5m": (300, 1), "5min": (300, 1),
                     "15m": (900, 1), "15min": (900, 1), "30m": (900, 2), "30min": (900, 2),
                     "1h": (3600, 1), "60m": (3600, 1), "2h": (3600, 2), "4h": (3600, 4)}
#: The most BARS one read serves: the 5000 points Twelve Data served a read before. A built bar
#: costs `per_bar` buckets, so a deep 4h read pages up to 67 times (review F1, MAR-227).
COINBASE_INTRADAY_MAX_BARS = 5000


def coinbase_intraday_bars(buckets: list[dict], granularity: int, per_bar: int) -> list[dict]:
    """Coinbase buckets (ascending `ts`) → bars of `per_bar` buckets on the UTC grid. Pure.
    A bucket with no trade is absent, so a bar is the OHLCV of the buckets it holds. A row's date is
    the START of its bar in UTC (as `_oanda_fx_intraday`). The newest bar may still be forming."""
    span = granularity * per_bar
    bars: list[dict] = []
    for b in buckets:
        start = b["ts"] - b["ts"] % span
        if bars and bars[-1]["_start"] == start:
            bar = bars[-1]
            bar["high"], bar["low"] = max(bar["high"], b["high"]), min(bar["low"], b["low"])
            bar["close"] = b["close"]
            bar["volume"] += b["volume"]
        else:
            bars.append({"_start": start, "open": b["open"], "high": b["high"], "low": b["low"],
                         "close": b["close"], "volume": b["volume"]})
    return [{"date": datetime.fromtimestamp(bar.pop("_start"), UTC).strftime("%Y-%m-%d %H:%M:%S"), **bar}
            for bar in bars]


def _coinbase_built(symbol: str, built: str, start_date: str | None) -> list[dict] | _Refusal:
    """Weekly or monthly crypto bars (owner decision 2026-11-19, MAR-227), built from the validated
    Coinbase daily read (`_coinbase_daily`: completed UTC days, no missing day). A week runs Monday
    to Sunday and is dated its Monday. A month is dated its first day. The read starts on the Monday
    or the 1st, so the first bar is a whole period. A first bar whose first day is later (the coin's
    history starts there) is left out. The newest bar holds the completed days so far."""
    if start_date:
        first = daily_bars.day(str(start_date)[:10])
        if first is None:
            return _Refusal("history_invalid", symbol, "the start date is not a YYYY-MM-DD day")
        first = first - timedelta(days=first.weekday()) if built == "week" else first.replace(day=1)
        start_date = first.isoformat()
    rows = _coinbase_daily(symbol, start_date)
    if isinstance(rows, _Refusal) or not rows:
        return rows
    bars = _bucket_bars(rows, _week_key if built == "week" else _month_key)
    if bars and str(rows[0]["date"])[:10] != bars[0]["date"]:
        bars = bars[1:]                              # the history starts inside the first period
    interval = "1week" if built == "week" else "1month"
    product = rows[0][twelvedata.IDENTITY]
    return [{**b, "_provider": coinbase.PROVIDER_NAME, twelvedata.IDENTITY: {**product, "interval": interval}}
            for b in bars]


def _coinbase_intraday(symbol: str, interval: str, start_date: str | None) -> list[dict] | _Refusal:
    """The intraday crypto read (MAR-227): Coinbase Exchange only, inside one deadline. The rows,
    `[]`, or a `_Refusal`. A failed read raises the classified `HistoryUnavailable`, uncached. At
    most the newest `COINBASE_INTRADAY_MAX_BARS` bars from the start day, as Twelve Data served. A
    bar starts on its own grid: the first read starts on a bar boundary."""
    granularity, per_bar = COINBASE_INTRADAY[interval]
    span = granularity * per_bar
    now_s = int(_utc_now().timestamp())
    deepest = now_s - now_s % span - (COINBASE_INTRADAY_MAX_BARS - 1) * span
    if start_date:
        first = daily_bars.day(str(start_date)[:10])
        if first is None:
            return _Refusal("history_invalid", symbol, "the start date is not a YYYY-MM-DD day")
        start_s = max(int(datetime(first.year, first.month, first.day, tzinfo=UTC).timestamp()), deepest)
    else:
        start_s = deepest
    start_s += -start_s % span                       # up to the next bar boundary
    budget = _budget()
    deadline = time.monotonic() + budget if budget > 0 else None

    def read() -> tuple[dict, list[dict]]:
        product = coinbase.product(symbol)
        if _coinbase_identity_reasons(symbol, product):
            return product, []                        # refused below: no candle request is made
        return product, coinbase.intraday_candles(symbol, granularity, start_s=start_s, now_s=now_s,
                                                  deadline=deadline)

    try:
        product, buckets = fetch.with_timeout(read, timeout=0 if budget <= 0 else budget,
                                              label=f"coinbase {symbol} {interval}")
    except Exception as exc:  # noqa: BLE001 — classified; there is no second source to try
        kind, reason = price_history._classify(exc)
        if getattr(exc, "status", None) == 404:      # the venue does not list the product
            return _Refusal("venue_unavailable", symbol, f"{coinbase.EXCHANGE}: {reason}")
        raise price_history.HistoryUnavailable(kind, symbol, f"{coinbase.EXCHANGE}: {reason}") from None
    if why := _coinbase_identity_reasons(symbol, product):
        return _Refusal("identity_mismatch", symbol, "; ".join(why))
    rows = coinbase_intraday_bars(buckets, granularity, per_bar)
    if not rows:
        return []
    if bad := [str(r.get("date")) for r in rows if not daily_bars.finite_ohlc(r)]:
        return _Refusal("history_invalid", symbol,
                        f"ohlc: {len(bad)} non-finite bar(s) (first {bad[0]}, last {bad[-1]}); "
                        f"a NaN or infinite price is never served")
    return [{**r, twelvedata.IDENTITY: {**r[twelvedata.IDENTITY], "interval": interval}}
            for r in _coinbase_stamp(rows, product)]


#: The daily crypto rule's name on every validated answer (`VALIDATION`).
CRYPTO_DAILY_RULE = "every calendar day, no missing day (owner decision 2026-10-21)"


def _crypto_daily_check(rows: list[dict]) -> dict:
    """`daily_bars.check` on a daily crypto answer: every day a session (no FX weekday calendar),
    `MAX_GAP_DAYS["crypto"]` — consecutive days, none missing (`docs/defects.md` §7 item 64) — and
    no missing-day share (with no hole allowed it bounds nothing). Today's still-printing bar is
    served, so it is checked; "today" is the read's UTC date when it is computed, memoized with a
    refusal for the short negative TTL."""
    return daily_bars.check(rows, "crypto", today=_utc_today(), include_today=True,
                            max_missing_fraction=None)


def _crypto_daily_defects(rows: list[dict], checked: dict) -> str | None:
    """Why a daily crypto answer fails the shared rule (`daily_bars.check`, the stored ingest's),
    with the located dates; None when it passes — and then every row passed, so the caller serves
    the answer unchanged. No reduced window (FX/metals only); nothing is dropped."""
    if not checked["reasons"]:
        return None
    today = _utc_today()
    parts = list(checked["reasons"])
    if checked["missing"]:
        parts.append(f"{checked['missing']} missing calendar day(s) inside the series (crypto trades "
                     "every day; none may be missing)")
    if future := sorted(d for r in rows if (d := daily_bars.day(r.get("date"))) and d > today):
        parts.append(f"dated after today (UTC {today}): first {future[0]}, last {future[-1]}")
    if defects := sorted(checked["defects"], key=lambda d: (d.get("after") or d["date"], d["date"])):
        where = [f"a hole {d['after']} → {d['date']}" if d["check"] == "gap"
                 else f"{d['check']} on {d['date']}" for d in defects]
        named = where if len(where) <= 2 else [f"first {where[0]}", f"last {where[-1]}"]
        parts.append(f"{len(where)} located defect(s): {', '.join(named)}")
    return "; ".join(parts) + "; nothing dropped, repaired or filled"


def _crypto_daily_validation(checked: dict, start_date: str | None) -> dict:
    """The record a validated daily crypto answer carries (`VALIDATION`), so a reader can tell a
    verified contiguous window from limited history. Pure.

    `coverage` is `full` only when the first bar is on or before the requested start: the whole
    window was served, every day present. Otherwise `limited`: the history begins later, and
    whether that is the coin's listing or the provider's depth limit is not established (nothing
    claims which). Trailing freshness is not judged here: `bar_freshness` judges it on completed
    bars (`completed_crypto`), separately."""
    days = checked["days"]
    first = days[0] if days else None
    asked = daily_bars.day(start_date) if start_date else None
    full = first is not None and asked is not None and first <= asked
    if full:
        limited = None
    elif asked is None:
        limited = f"no start date was requested; the served history begins {first}"
    else:
        limited = (f"the served history begins {first}, after the requested start {asked}: the "
                   "listing date or the provider's depth limit — not established")
    # Served vs used (§7 item 65): the newest served bar is forming or not provably complete, so it
    # validates the answer but is never served on — `completed_through` is the last day readers get.
    through = days[-2] if len(days) >= 2 else None
    return {"rule": CRYPTO_DAILY_RULE, "coverage": "full" if full else "limited",
            "missing_days": checked["missing"], "bars": len(days),
            "first_bar": first.isoformat() if first else None,
            "last_bar": days[-1].isoformat() if days else None,
            "completed_through": through.isoformat() if through else None,
            "completed_bars": max(0, len(days) - 1),
            "requested_start": asked.isoformat() if asked else None, "limited": limited,
            "day_boundary": ("dates as served; the venue's daily candle boundary is not "
                             "established, so the newest served bar (`last_bar`) is never a "
                             "completed day and is not served on")}


#: The cache identity of `fx_history` (`cached(version=…)`): the rule its daily answer is validated
#: under. Bump it whenever that rule changes, so nothing memoized under an older one — before
#: `docs/defects.md` §7 item 57, the unvalidated answer — is ever re-served.
#: `validated-daily-2` (MAR-219): the nine pairs of `OANDA_DAILY_PAIRS` read OANDA, not Twelve Data.
#: `validated-daily-3` (MAR-224): their intraday bars read OANDA too, with a UTC start time as the date.
#: `validated-daily-4` (MAR-227): their 2h, weekly and monthly bars are built from OANDA bars.
FX_DAILY_RULE = "validated-daily-4"
#: Row key on every validated daily FX/metals bar: how much of the served history passed
#: (`coverage` `full` / `reduced`), the weekend bars left out (`non_session_bars`) and, for a
#: reduced window, its start, what it excludes and why (`window`). `barstore.splice_stored`
#: carries it into the reader's `history` label.
VALIDATION = "_validation"


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _utc_today() -> date:
    return _utc_now().date()


def _fx_today() -> date:
    return daily_bars.fx_trading_date(datetime.now(UTC))


def _is_daily(interval: str) -> bool:
    return twelvedata._INTERVALS.get(interval, interval) == "1day"


def fx_history(
    symbol: str, start_date: str | None = None, interval: str = "1d"
) -> list[dict]:
    """OHLCV for an FX pair or spot metal (e.g. 'EURUSD', 'XAUUSD').

    🔴 DAILY BARS ARE VALIDATED, by the rule the stored history is (`docs/defects.md` §7 item 57;
    owner authorization 2026-10-21: clean data before coverage). This read used to
    ask Twelve Data and serve whatever came back: Twelve Data's weekend bars, its conflicting
    duplicate Sunday 2026-10-04 and its impossible deep-history OHLC bars reached every reader,
    and a long read carried the very bars the validated stored series had rejected. Now a daily
    read is ONE Twelve Data request whose answer must prove the pair, the interval and the quote
    currency (`twelvedata.identity_reasons`, the ingest's rule), and whose bars pass `marketdata.daily_bars.check` (Monday–Friday sessions;
    plain, strictly increasing, not future dates; a duplicate day fails whether or not its bars
    agree; possible OHLC; no hole beyond the gap limit). Weekend bars are not sessions: left out
    and counted. A located defect leaves the read only as the REDUCED window after the last one —
    the ingest's rule, `daily_bars.MIN_HISTORY_DAYS` deep or nothing; otherwise the read is
    refused. Nothing is repaired, bridged or filled; today's still-printing bar is kept, checked.

    Raises `price_history.HistoryUnavailable`: `identity_mismatch` (the answer does not prove the
    instrument), `history_invalid` (a defect with no clean window long enough), otherwise the
    classified failure. `[]` when Twelve Data answered with no session bars. Every daily row
    carries `_provider`, the verified instrument (`twelvedata.IDENTITY`) and `VALIDATION`, with its
    own timestamp untouched. A deterministic refusal is memoized for the short negative TTL.

    Outside the pairs of `OANDA_DAILY_PAIRS`, intraday, weekly and monthly bars read Twelve Data
    unvalidated (`_twelvedata_read`): the weekday-session policy is for daily bars only.

    MAR-219, stage 2 (owner decision 2026-11-16): the DAILY read of a pair of `OANDA_DAILY_PAIRS`
    is OANDA only (`_oanda_fx_daily`). The same bar rule applies. There is no fallback to Twelve
    Data: a failed read is `HistoryUnavailable` with "OANDA" in its reason. Each row carries
    `_provider` `oanda-rest`. Its `_identity` is the requested instrument.

    MAR-224 (owner order 2026-11-17): the 1m, 5m, 15m, 30m, 1h and 4h bars of those pairs are OANDA
    only too (`_oanda_fx_intraday`). Their 2h, weekly and monthly bars are built from OANDA bars (MAR-227)."""
    answer = fx_history_answer(symbol, start_date=start_date, interval=interval)
    if isinstance(answer, _Refusal):
        raise price_history.HistoryUnavailable(answer.kind, answer.symbol, answer.detail)
    return answer


@cached(_BARS, cache_empty_for=EMPTY_TTL_SECONDS, empty_when=_refused_or_empty,
        version=FX_DAILY_RULE)
@guarded(detect_error=_is_empty)
def fx_history_answer(
    symbol: str, start_date: str | None = None, interval: str = "1d"
) -> list[dict] | _Refusal:
    """`fx_history`'s cached, breaker-guarded read: the rows, or a `_Refusal`."""
    if not _is_daily(interval):
        oanda_interval = _oanda_interval(interval)
        if oanda_interval and (pair := _oanda_pair(symbol)):
            return _oanda_fx_intraday(symbol, pair, oanda_interval, start_date)
        built = OANDA_BUILT.get(twelvedata._INTERVALS.get(str(interval).strip().lower(), str(interval).strip().lower()))
        if built and (pair := _oanda_pair(symbol)):
            return _oanda_fx_built(symbol, pair, built, start_date)
        return _twelvedata_read(
            symbol, lambda: twelvedata.history(symbol, asset="forex", interval=interval,
                                               start_date=start_date, strict=True))
    if pair := _oanda_pair(symbol):
        return _oanda_fx_daily(symbol, pair, start_date)
    budget = _budget()
    try:
        rows, meta = fetch.with_timeout(
            lambda: twelvedata.series(symbol, interval=interval, start_date=start_date),
            timeout=0 if budget <= 0 else budget, label=f"twelvedata {symbol}")
    except Exception as exc:  # noqa: BLE001 — classified
        kind, reason = price_history._classify(exc)
        raise price_history.HistoryUnavailable(kind, symbol, f"Twelve Data: {reason}") from None
    if not rows:
        return []
    if why := twelvedata.identity_reasons(symbol, meta, interval=interval, exchange=None):
        return _Refusal("identity_mismatch", symbol, "; ".join(why))
    return _validated_fx_daily(
        symbol, rows, lambda kept: twelvedata.stamp_identity(kept, meta, interval="1d"))


def _classify_oanda(exc: BaseException) -> tuple[str, str]:
    """An exception of the OANDA daily read as `(kind, short reason)`. No vendor text, URL or token."""
    if isinstance(exc, oanda_candles.OandaStreamUnavailable):
        return "not_configured", "the token or the environment is not configured"
    if isinstance(exc, (fetch.FetchTimeout, oanda_candles.OandaDailyDeadline)):
        return "timeout", "the provider did not answer in time"
    if isinstance(exc, oanda_candles.OandaStreamHTTPError):
        if exc.status == 401:
            # The cause of the 401 answers is not measured (MAR-220), so the text names no cause.
            return "credentials_rejected", f"HTTP 401 on each of {oanda_candles.RETRIES_401 + 1} tries"
        return price_history._classify_answer("OANDA", exc.status, "")
    if isinstance(exc, oanda_candles.OandaCandlesUnreadable):
        return "malformed", "the answer held no readable candle list"
    if isinstance(exc, oanda_candles.OandaDailyIncomplete):
        return "provider_error", "the page limit was reached before the newest candle"
    return price_history._classify_answer("OANDA", None, type(exc).__name__)


def _oanda_stamp(rows: list[dict], pair: str, interval: str = "1d") -> list[dict]:
    """Copies of `rows` with `_provider` and the instrument (`twelvedata.IDENTITY`, the fields of
    `barstore._IDENTITY_FIELDS`). The instrument is the one the request named: the adapter does
    not read an instrument name out of the candle answer, so the answer does not prove it."""
    ident = {"provider": oanda_candles.PROVIDER,
             "provider_symbol": f"{pair[:3]}_{pair[3:]}", "exchange": None,
             "currency_quote": pair[3:], "interval": interval}
    return [{**r, "_provider": oanda_candles.PROVIDER, twelvedata.IDENTITY: ident} for r in rows]


def _oanda_fx_daily(symbol: str, pair: str, start_date: str | None) -> list[dict] | _Refusal:
    """The daily read of a pair of `OANDA_DAILY_PAIRS` (MAR-219, stage 2): OANDA only, inside one
    deadline. The rows, `[]`, or a `_Refusal`. A failed read raises the classified
    `HistoryUnavailable` with "OANDA" in its reason, uncached. No other source is asked.

    A day starts at 17:00 New York, so a row's date is the FX trading date. The forming candle is
    kept as today's bar. The rows pass the rule of the Twelve Data read (`_validated_fx_daily`)."""
    first = daily_bars.day(str(start_date)[:10]) if start_date else None
    if start_date and first is None:
        return _Refusal("history_invalid", symbol, "the start date is not a YYYY-MM-DD day")
    if first is None:
        first = _fx_today() - timedelta(days=OANDA_DEFAULT_LOOKBACK_DAYS)
    budget = _budget()
    try:
        # The same deadline goes into the read, so the thread that `with_timeout` cannot stop sends
        # no request and no retry after it.
        deadline = time.monotonic() + budget if budget > 0 else None
        candles = fetch.with_timeout(lambda: oanda_candles.daily(pair, first, deadline=deadline),
                                     timeout=0 if budget <= 0 else budget, label=f"oanda {symbol}")
    except Exception as exc:  # noqa: BLE001 — classified; no other source answers for this pair
        kind, reason = _classify_oanda(exc)
        raise price_history.HistoryUnavailable(kind, symbol, f"OANDA: {reason}") from None
    rows, why = oanda_candles.daily_rows(candles)
    if why:
        return _Refusal("history_invalid", symbol, f"OANDA: {why}")
    rows = [r for r in rows if r["date"] >= first.isoformat()]
    if not rows:
        return []
    return _validated_fx_daily(symbol, rows, lambda kept: _oanda_stamp(kept, pair))


#: Twelve Data's interval name → the OANDA intraday interval (MAR-224). `2h`, weekly and monthly are
#: not here: the OANDA adapter lists no such granularity, so 2h, weekly and monthly are built from OANDA bars (`OANDA_BUILT`).
_OANDA_INTRADAY = {"1min": "1m", "5min": "5m", "15min": "15m", "30min": "30m", "1h": "1h", "4h": "4h",
                   "60min": "1h", "1hour": "1h", "240m": "4h", "240min": "4h", "4hour": "4h"}


def _oanda_interval(interval: str) -> str | None:
    """`interval` in any spelling the readers use, as the OANDA intraday interval, or None."""
    name = str(interval or "").strip().lower()
    return _OANDA_INTRADAY.get(twelvedata._INTERVALS.get(name, name))
#: An intraday OANDA read with no `start_date` starts this many candles back. Twelve Data answered
#: such a read with at most 5000 rows.
OANDA_INTRADAY_DEFAULT_BARS = 5000
#: The bars of the nine pairs that OANDA has no read for here, built from OANDA's own bars (owner
#: decision 2026-11-19, MAR-227): 2h from two 1h candles on the UTC grid, a week from the FX trading
#: days of one ISO week (dated its Monday), a month from those of one month (dated its first day).
OANDA_BUILT = {"2h": "2h", "1week": "week", "1month": "month"}


def _bucket_bars(rows: list[dict], key: Callable[[dict], str]) -> list[dict]:
    """Consecutive `rows` (oldest first) with the same `key` → one OHLC bar dated by that key. Pure.
    The volume is summed (OANDA's is 0.0). The newest bar may still be forming."""
    out: list[dict] = []
    for r in rows:
        k = key(r)
        if out and out[-1]["date"] == k:
            bar = out[-1]
            bar["high"], bar["low"] = max(bar["high"], r["high"]), min(bar["low"], r["low"])
            bar["close"] = r["close"]
            bar["volume"] = bar["volume"] + float(r.get("volume") or 0.0)
        else:
            out.append({"date": k, "open": r["open"], "high": r["high"], "low": r["low"],
                        "close": r["close"], "volume": float(r.get("volume") or 0.0)})
    return out


def _two_hour_key(r: dict) -> str:
    t = datetime.strptime(str(r["date"])[:19], "%Y-%m-%d %H:%M:%S")
    return t.replace(hour=t.hour - t.hour % 2).strftime("%Y-%m-%d %H:%M:%S")


def _week_key(r: dict) -> str:
    d = date.fromisoformat(str(r["date"])[:10])
    return (d - timedelta(days=d.weekday())).isoformat()


def _month_key(r: dict) -> str:
    return f"{str(r['date'])[:7]}-01"


def _oanda_fx_built(symbol: str, pair: str, built: str, start_date: str | None) -> list[dict] | _Refusal:
    """2h, weekly or monthly bars of a pair of `OANDA_DAILY_PAIRS`, built from OANDA's own 1h or
    validated daily bars (`OANDA_BUILT`). The source read's refusal or failure passes through
    unchanged: no other source is asked. A 2h read with no start day covers
    `OANDA_INTRADAY_DEFAULT_BARS` 2h bars, as Twelve Data served. A weekly or monthly read starts on
    the Monday or the 1st on or before its start day (or `OANDA_DEFAULT_LOOKBACK_DAYS` back), so the
    first bar holds its whole period. A first bar whose first source day lies later in its period
    (the history starts there) is a part of a period: it is left out (review F1, MAR-227). The newest
    bar may still be forming, as with OANDA daily. A day or an hour with no candle is absent."""
    if built == "2h":
        if not start_date:
            span = OANDA_INTRADAY_DEFAULT_BARS * 7200 * 7 // 5
            start_date = datetime.fromtimestamp(int(_utc_now().timestamp()) - span, UTC).date().isoformat()
        rows = _oanda_fx_intraday(symbol, pair, "1h", start_date)
        key = _two_hour_key
    else:
        first = (daily_bars.day(str(start_date)[:10]) if start_date
                 else _fx_today() - timedelta(days=OANDA_DEFAULT_LOOKBACK_DAYS))
        if first is None:
            return _Refusal("history_invalid", symbol, "the start date is not a YYYY-MM-DD day")
        first = first - timedelta(days=first.weekday()) if built == "week" else first.replace(day=1)
        rows = _oanda_fx_daily(symbol, pair, first.isoformat())
        key = _week_key if built == "week" else _month_key
    if isinstance(rows, _Refusal) or not rows:
        return rows
    bars = _bucket_bars(rows, key)
    if built != "2h" and bars:
        slack = 2 if built == "week" else 4          # a holiday or a weekend at the period start
        if (date.fromisoformat(str(rows[0]["date"])[:10]) - date.fromisoformat(bars[0]["date"])).days > slack:
            bars = bars[1:]
    elif bars and str(rows[0]["date"])[:19] != bars[0]["date"]:
        bars = bars[1:]                              # the first 2h slot lacks its first hour
    interval = {"2h": "2h", "week": "1week", "month": "1month"}[built]
    return _oanda_stamp(bars, pair, interval)


def _oanda_fx_intraday(symbol: str, pair: str, interval: str,
                       start_date: str | None) -> list[dict] | _Refusal:
    """The intraday read of a pair of `OANDA_DAILY_PAIRS` (owner order 2026-11-17, MAR-224): OANDA
    only, inside one deadline. The rows, `[]`, or a `_Refusal`. A failed read raises the classified
    `HistoryUnavailable` with "OANDA" in its reason, uncached. No other source is asked.

    A row's date is the start of its candle in UTC. The forming candle is kept as the newest row.
    The rows carry no `_validation`: the weekday-session rule is for daily bars. A window of more
    than `oanda_candles.INTRADAY_MAX_PAGES` pages is unavailable. It is not cut."""
    if start_date:
        first = daily_bars.day(str(start_date)[:10])
        if first is None:
            return _Refusal("history_invalid", symbol, "the start date is not a YYYY-MM-DD day")
        from_s = int(datetime(first.year, first.month, first.day, tzinfo=UTC).timestamp())
    else:
        # Weekends hold no candle, so the window is 7/5 of the candle count.
        span = OANDA_INTRADAY_DEFAULT_BARS * oanda_candles.interval_seconds(interval) * 7 // 5
        from_s = int(_utc_now().timestamp()) - span
    budget = _budget()
    try:
        deadline = time.monotonic() + budget if budget > 0 else None
        candles = fetch.with_timeout(
            lambda: oanda_candles.intraday(pair, interval, from_s, deadline=deadline),
            timeout=0 if budget <= 0 else budget, label=f"oanda {symbol} {interval}")
    except Exception as exc:  # noqa: BLE001 — classified; no other source answers for this pair
        kind, reason = _classify_oanda(exc)
        raise price_history.HistoryUnavailable(kind, symbol, f"OANDA: {reason}") from None
    rows, why = oanda_candles.intraday_rows(candles)
    if why:
        return _Refusal("history_invalid", symbol, f"OANDA: {why}")
    return _oanda_stamp(rows, pair, interval)


def _validated_fx_daily(symbol: str, rows: list[dict],
                        stamp: Callable[[list[dict]], list[dict]]) -> list[dict] | _Refusal:
    """An identity-verified daily FX/metals answer → its validated rows, the reduced window after
    its last located defect, `[]` (no session bars), or a `history_invalid` refusal. The live
    side of `services/bar_history_ingest.py` `validate` / `_reduced_window`, minus what belongs to
    a stored series alone (freshness, revisions, the whole-series missing-session share)."""
    # The FX trading day, not the UTC date: after the 17:00 New York roll the provider's forming bar
    # for the next trading day is dated tomorrow in UTC, and is today's bar here (§7 item 77). A bar
    # dated beyond the FX trading day is still refused.
    today = _fx_today()
    full = daily_bars.check(rows, "forex", today=today, include_today=True,
                            max_missing_fraction=None)
    if not full["rows"] and full["reasons"] == [daily_bars.NO_BARS]:
        return []
    kept = full["rows"]
    validation: dict = {"coverage": "full", "non_session_bars": len(full["off"]), "window": None}
    if full["reasons"]:
        if not daily_bars.windowable(full):
            return _Refusal("history_invalid", symbol, "; ".join(full["reasons"]))
        cutoff = daily_bars.window_cutoff(full["defects"])
        window = [r for r in kept if (d := daily_bars.day(r.get("date"))) is not None and d > cutoff]
        inner = daily_bars.check(window, "forex", today=today, include_today=True,
                                 max_missing_fraction=None)
        days = inner["days"]
        depth = (days[-1] - days[0]).days if len(days) >= 2 else 0
        record = {"start": days[0].isoformat() if days else None,
                  "excludes_through": cutoff.isoformat(),
                  "served_first": full["days"][0].isoformat() if full["days"] else None,
                  "excluded_bars": len(kept) - len(window), "depth_days": depth,
                  "reason": daily_bars.window_reason(full["defects"])}
        if inner["reasons"] or depth < daily_bars.MIN_HISTORY_DAYS:
            why = inner["reasons"] or [f"depth: {depth} days after the last defect, under the "
                                       f"{daily_bars.MIN_HISTORY_DAYS}-day consumer window"]
            return _Refusal("history_invalid", symbol,
                            f"{'; '.join(full['reasons'])}; no clean window: {'; '.join(why)}")
        kept = inner["rows"]
        validation = {**validation, "coverage": "reduced", "window": record}
    return [{**r, VALIDATION: validation} for r in stamp(kept)]


# The public reads keep the cache's published identity (`will_compute`, the canonical-key tests).
for _public, _answer in ((crypto_history, crypto_history_answer), (fx_history, fx_history_answer)):
    for _attr in ("_cache_namespace", "_cache_category", "_cache_payload"):
        setattr(_public, _attr, getattr(_answer, _attr))
del _public, _answer, _attr


@cached(_BARS, cache_empty_for=EMPTY_TTL_SECONDS)
@guarded(detect_error=_is_empty)
def equity_history(
    symbol: str, start_date: str | None = None, interval: str = "1d", intraday_source: str | None = None
) -> list[dict]:
    """OHLCV for a US equity (e.g. 'AAPL'), oldest → newest, from Twelve Data.

    Raises `price_history.HistoryUnavailable` with a `kind` (entitlement, rate_limited, timeout,
    unsupported_interval, …) when the read cannot be served; `[]` only when Twelve Data answered with no
    bars. There is no second provider behind it — see `dataservices/price_history.py` for why.
    Reached directly and through `services/custom_watchlist.FETCHERS["equity"]` (and `gann`'s
    `"etf"` alias), so every consumer of that table inherits this contract. `intraday_source` keys this
    memo on the 1h / 4h source (`price_history.memo_kwargs`)."""
    return price_history.fetch(symbol, start_date=start_date, interval=interval,
                               route="equity_history", source=intraday_source)


@cached(_BARS, cache_empty_for=EMPTY_TTL_SECONDS)
@guarded(detect_error=_is_empty)
def etf_history(symbol: str, start_date: str | None = None, interval: str = "1d",
                intraday_source: str | None = None) -> list[dict]:
    """OHLCV for an ETF (e.g. 'SPY', 'GLD'), oldest → newest, from Twelve Data.

    Same contract as `equity_history` — one Twelve Data route serves both."""
    return price_history.fetch(symbol, start_date=start_date, interval=interval,
                               route="etf_history", source=intraday_source)


#: Daily bars requested for a cash-index proxy read. The only consumer
#: (`services/watchlist.py:_ohlcv_snapshot`) needs 22 closes for the 1-month change; 400 calendar
#: days matches the futures read it sits beside in the same row.
_INDEX_LOOKBACK_DAYS = 400


@cached("eod", cache_empty_for=EMPTY_TTL_SECONDS)
@guarded(detect_error=_is_empty)
def proxy_history(proxy_symbol: str) -> list[dict]:
    """Daily OHLCV for a spot/cash proxy, routed by symbol shape.

    '^NDX'/'^DJI' → index; 'EURUSD=X' → FX pair; 'GLD' etc. → ETF.

    An index read answers with the index or with its own failure (`provider_retired` since brief
    76 R6). It never falls back to the tracking ETF (MAR-119, owner decision 2026-11-20): a row
    that wants the ETF names the ETF (`instrument_templates.proxy_for`).
    """
    if proxy_symbol.startswith("^"):
        start = (date.today() - timedelta(days=_INDEX_LOOKBACK_DAYS)).isoformat()
        return price_history.fetch(proxy_symbol, start_date=start, route="proxy_history")
    if proxy_symbol.endswith("=X"):
        return fx_history(proxy_symbol[:-2])
    return etf_history(proxy_symbol)
