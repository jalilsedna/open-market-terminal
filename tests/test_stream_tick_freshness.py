"""A streamed quote is LIVE only when its OWN market time is fresh AND its market is open.

🔴 THE DEFECT THIS PINS (box-measured 2026-08-22, a SATURDAY). `./verify.sh /stream/latest`
returned EUR/USD and XAU/USD with `state: "live"` and `tradeability_verified: true` at 08:45Z —
two markets that were shut. The Live-majors board rendered them `● LIVE · TRADEABILITY VERIFIED`
beside their GO/WAIT chips. Two causes, both in `services/stream.py`:

* age was measured from OUR RECEIPT (`received_at`), and `observed_at` published that receipt
  time as if it were market time — the box's `observed_at` carried microseconds, which Twelve
  Data's integer event `timestamp` never does. The provider's own `ts` was stored and ignored,
  so a re-sent old print looked brand new;
* no market calendar was consulted. #824 fixed exactly this for the Morning Run (2026-08-01:
  "the feed replays Friday's last price all weekend"); the per-tick freshness added later by
  #1137 re-derived "live" from receipt age alone and the regression went unnoticed.

Every clock here is frozen, so these run the same on any day of the week.
"""
from __future__ import annotations

from datetime import UTC, datetime

import pytest

from dataservices import symbol_map
from services import stream

#: The box's own measurement moment: Saturday, FX and metals closed, crypto open.
SATURDAY = datetime(2026, 8, 22, 8, 45, 2, tzinfo=UTC).timestamp()
#: Tuesday 14:00Z = 09:00 CT / 10:00 ET: FX week open, US cash session open.
TUESDAY = datetime(2026, 9, 22, 14, 0, 0, tzinfo=UTC).timestamp()


@pytest.fixture
def s(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "t.db"))
    import config

    config.get_settings.cache_clear()
    stream.stop()
    yield stream
    stream.stop()
    config.get_settings.cache_clear()


def _at(s, monkeypatch, now: float) -> None:
    monkeypatch.setattr(s.time, "time", lambda: now)


def _put(s, symbol: str, *, ts, received_at, price: float = 1.2345) -> None:
    with s._lock:
        s._ticks[symbol] = {"price": price, "ts": ts, "received_at": received_at,
                            "gen": s._generation["n"]}


def _fr(s, symbol: str) -> dict:
    return s.latest()["ticks"][symbol]["freshness"]


# --- closed markets: the box's Saturday -------------------------------------------------- #

@pytest.mark.parametrize("symbol", ["EUR/USD", "XAU/USD"])
def test_a_closed_market_is_never_live_however_recent_the_frame(s, monkeypatch, symbol):
    """The box read: a frame received 0.5s ago on a Saturday. Market closed → not tradeable,
    and marked as a CLOSURE (closed + market_state), never as a broken feed (stale)."""
    _at(s, monkeypatch, SATURDAY)
    s._set_state(True, "streaming")
    _put(s, symbol, ts=SATURDAY - 1, received_at=SATURDAY - 0.5)
    fr = _fr(s, symbol)
    assert fr["state"] == "closed"
    assert fr["tradeability_verified"] is False
    assert fr["market_state"] == "closed"
    assert fr["reopens_ct"]                       # the board can say when it reopens
    assert "closed" in fr["reason"]


def test_crypto_stays_live_on_the_same_saturday(s, monkeypatch):
    """The calendar is per instrument, not a weekend blanket: BTC trades 24/7."""
    _at(s, monkeypatch, SATURDAY)
    s._set_state(True, "streaming")
    _put(s, "BTC/USD", ts=SATURDAY - 1, received_at=SATURDAY - 0.3, price=63000.0)
    fr = _fr(s, "BTC/USD")
    assert fr["state"] == "live" and fr["tradeability_verified"] is True
    assert fr["market_state"] == "open"


def test_live_tick_refuses_a_closed_market(s, monkeypatch):
    """`live_tick` feeds the entry plan's LIVE price label — the same rule must hold there."""
    _at(s, monkeypatch, SATURDAY)
    s.set_enabled(True)
    try:
        s._set_state(True, "streaming")
        _put(s, "EUR/USD", ts=SATURDAY - 1, received_at=SATURDAY - 0.5)
        assert s.live_tick("EURUSD") is None
    finally:
        s.set_enabled(False)


# --- age: our receipt while the provider's minute stamp is current, else the stamp -------- #
# Twelve Data stamps live quotes to
# the MINUTE (F1, box-measured), so market-time age made a quote received under a second ago read
# STALE for ~40 s of every 60. Receipt sets the age only while the stamp is within one minute plus
# a tolerance; past that the frame is a re-send and ages by its stamp, so it can never read live.

def test_a_current_stamp_ages_from_receipt_and_keeps_both_clocks(s, monkeypatch):
    _at(s, monkeypatch, TUESDAY)
    s._set_state(True, "streaming")
    _put(s, "EUR/USD", ts=TUESDAY - 3, received_at=TUESDAY - 1.5)
    fr = _fr(s, "EUR/USD")
    assert fr["state"] == "live" and fr["tradeability_verified"] is True
    assert fr["age_seconds"] == 1.5 and fr["age_basis"] == "receipt"
    assert fr["provider_age_seconds"] == 3.0
    assert fr["observed_at"] == "2026-09-22T13:59:57Z"               # the provider's own clock
    assert fr["received_at"] == "2026-09-22T13:59:58.500000Z"        # ours, kept separate


def test_f1_a_minute_stamped_quote_received_just_now_is_live(s, monkeypatch):
    """The box's F1 sawtooth: stamp 59 s old (minute-aligned), frame received 0.5 s ago. Under
    market-time age this read STALE; it is a fresh quote."""
    _at(s, monkeypatch, TUESDAY)
    s._set_state(True, "streaming")
    _put(s, "EUR/USD", ts=TUESDAY - 59, received_at=TUESDAY - 0.5)
    fr = _fr(s, "EUR/USD")
    assert fr["state"] == "live" and fr["tradeability_verified"] is True
    assert fr["age_seconds"] == 0.5 and fr["provider_age_seconds"] == 59.0
    assert fr["observed_at"] == "2026-09-22T13:59:01Z"


@pytest.mark.parametrize(("stamp_age", "state", "basis", "age"), [
    (65.0, "live", "receipt", 0.2),                  # at the bound: still current
    (65.1, "stale", "provider_stamp", 65.1),         # just past it: a re-send
    (66.0, "stale", "provider_stamp", 66.0),
])
def test_the_stamp_bound_is_one_minute_plus_tolerance(s, monkeypatch, stamp_age, state, basis, age):
    _at(s, monkeypatch, TUESDAY)
    s._set_state(True, "streaming")
    _put(s, "EUR/USD", ts=TUESDAY - stamp_age, received_at=TUESDAY - 0.2)
    fr = _fr(s, "EUR/USD")
    assert (fr["state"], fr["age_basis"], fr["age_seconds"]) == (state, basis, age)
    assert fr["tradeability_verified"] is (state == "live")


def test_a_current_stamp_received_long_ago_is_stale_by_receipt_age(s, monkeypatch):
    """Receipt is the clock only while the stamp is current; an old receipt is still old."""
    _at(s, monkeypatch, TUESDAY)
    s._set_state(True, "streaming")
    _put(s, "EUR/USD", ts=TUESDAY - 40, received_at=TUESDAY - 30)
    fr = _fr(s, "EUR/USD")
    assert fr["state"] == "stale" and fr["tradeability_verified"] is False
    assert fr["age_seconds"] == 30.0 and fr["age_basis"] == "receipt"


def test_a_resent_old_print_does_not_refresh_its_age(s, monkeypatch):
    """A frame we received just now that carries a 5-minute-old market time is a 5-minute-old
    quote. Receipt must never reset the clock on data the provider did not refresh."""
    _at(s, monkeypatch, TUESDAY)
    s._set_state(True, "streaming")
    _put(s, "EUR/USD", ts=TUESDAY - 300, received_at=TUESDAY - 0.2)
    fr = _fr(s, "EUR/USD")
    assert fr["state"] == "stale" and fr["tradeability_verified"] is False
    assert fr["age_seconds"] == 300.0 and fr["age_basis"] == "provider_stamp"
    assert fr["market_state"] == "open"
    assert "300s old by the provider's stamp (received 0s ago)" in fr["reason"]


def test_live_tick_refuses_a_resend_and_reports_receipt_age(s, monkeypatch):
    _at(s, monkeypatch, TUESDAY)
    s.set_enabled(True)
    try:
        s._set_state(True, "streaming")
        _put(s, "EUR/USD", ts=TUESDAY - 300, received_at=TUESDAY - 0.2)
        assert s.live_tick("EURUSD") is None                       # 5 min old at the source
        _put(s, "EUR/USD", ts=TUESDAY - 2, received_at=TUESDAY - 1)
        assert s.live_tick("EURUSD") == {"price": 1.2345, "age_s": 1.0}
    finally:
        s.set_enabled(False)


def test_update_accepts_the_provider_timestamp_as_a_numeric_string(s, monkeypatch):
    _at(s, monkeypatch, TUESDAY)
    s._set_state(True, "streaming")
    s._update("EUR/USD", 1.2345, str(int(TUESDAY - 4)), generation=s._generation["n"])
    fr = _fr(s, "EUR/USD")
    assert fr["provider_age_seconds"] == 4.0
    assert fr["age_seconds"] == 0.0 and fr["age_basis"] == "receipt"   # `_update` stamps receipt now


# --- missing or unverifiable market time --------------------------------------------------- #

def test_a_frame_without_an_event_timestamp_is_unverifiable_not_live(s, monkeypatch):
    _at(s, monkeypatch, TUESDAY)
    s._set_state(True, "streaming")
    _put(s, "EUR/USD", ts=None, received_at=TUESDAY - 0.1)
    fr = _fr(s, "EUR/USD")
    assert fr["state"] == "unknown" and fr["tradeability_verified"] is False
    assert fr["age_seconds"] is None and fr["observed_at"] is None
    assert fr["received_at"] is not None          # we DID receive it — that is all we know


@pytest.mark.parametrize("bad", ["nan", float("nan"), float("inf"), "not-a-time", True])
def test_a_non_finite_or_non_numeric_event_time_is_unverifiable(s, monkeypatch, bad):
    """`max(0.0, now - nan)` is 0.0 — without the finite check a NaN event time aged to zero
    and read LIVE."""
    _at(s, monkeypatch, TUESDAY)
    s._set_state(True, "streaming")
    s._update("EUR/USD", 1.2345, bad, generation=s._generation["n"])
    fr = _fr(s, "EUR/USD")
    assert fr["state"] == "unknown" and fr["tradeability_verified"] is False
    assert fr["age_seconds"] is None


def test_an_event_stamped_in_the_future_is_unverifiable(s, monkeypatch):
    """A timestamp ahead of the server clock (a unit mix-up, a skewed feed) cannot be aged."""
    _at(s, monkeypatch, TUESDAY)
    s._set_state(True, "streaming")
    _put(s, "EUR/USD", ts=TUESDAY * 1000, received_at=TUESDAY - 0.1)   # milliseconds, not seconds
    fr = _fr(s, "EUR/USD")
    assert fr["state"] == "unknown" and fr["tradeability_verified"] is False
    assert fr["age_seconds"] is None


def test_a_symbol_with_no_trading_calendar_is_never_live(s, monkeypatch):
    """US30 is a broker index CFD: the hours table cannot tell its closure from a stall."""
    _at(s, monkeypatch, TUESDAY)
    s._set_state(True, "streaming")
    _put(s, "US30", ts=TUESDAY - 1, received_at=TUESDAY - 0.5, price=44000.0)
    fr = _fr(s, "US30")
    assert fr["state"] == "unknown" and fr["tradeability_verified"] is False
    assert fr["market_state"] == "unknown"
    assert fr["age_seconds"] == 0.5               # the age IS measured; the calendar is not


def test_a_disconnected_stream_is_stale_even_with_a_recent_event(s, monkeypatch):
    _at(s, monkeypatch, TUESDAY)
    s._set_state(False, "disconnected (WSTimeout); retrying")
    _put(s, "EUR/USD", ts=TUESDAY - 1, received_at=TUESDAY - 0.5)
    fr = _fr(s, "EUR/USD")
    assert fr["state"] == "stale" and fr["tradeability_verified"] is False


# --- the stream-wide envelope follows the ticks, it does not overrule them ---------------- #

def test_envelope_is_partial_when_only_some_quotes_are_live(s, monkeypatch):
    """Saturday: BTC live, EUR/USD closed. The envelope must not claim the whole feed tradeable
    because its newest quote is."""
    _at(s, monkeypatch, SATURDAY)
    s._set_state(True, "streaming")
    _put(s, "BTC/USD", ts=SATURDAY - 1, received_at=SATURDAY - 0.2, price=63000.0)
    _put(s, "EUR/USD", ts=SATURDAY - 1, received_at=SATURDAY - 0.5)
    env = s.latest()["freshness"]
    assert env["state"] == "degraded" and env["tradeability_verified"] is False
    assert env["available_sources"] == 1 and env["required_sources"] == 2
    assert env["missing_sources"] == ["EUR/USD"]


def test_envelope_is_live_only_when_every_quote_is(s, monkeypatch):
    _at(s, monkeypatch, TUESDAY)
    s._set_state(True, "streaming")
    _put(s, "EUR/USD", ts=TUESDAY - 2, received_at=TUESDAY - 1)
    _put(s, "XAU/USD", ts=TUESDAY - 5, received_at=TUESDAY - 4, price=4600.0)
    env = s.latest()["freshness"]
    assert env["state"] == "live" and env["tradeability_verified"] is True
    assert env["age_seconds"] == 1.0 and env["observed_at"] == "2026-09-22T13:59:58Z"


def test_envelope_reads_closed_when_every_quote_is_closed(s, monkeypatch):
    _at(s, monkeypatch, SATURDAY)
    s._set_state(True, "streaming")
    _put(s, "EUR/USD", ts=SATURDAY - 1, received_at=SATURDAY - 0.5)
    _put(s, "XAU/USD", ts=SATURDAY - 1, received_at=SATURDAY - 0.5, price=4600.0)
    env = s.latest()["freshness"]
    assert env["state"] == "closed" and env["tradeability_verified"] is False


# --- which calendar a streamed symbol runs on --------------------------------------------- #

@pytest.mark.parametrize(("symbol", "asset"), [
    ("EUR/USD", "forex"), ("usd/jpy", "forex"), ("XAU/USD", "forex"), ("XAG/USD", "forex"),
    ("BTC/USD", "crypto"), ("SOL/EUR", "crypto"),
    ("SPY", "equity"), ("AAPL", "equity"), ("QQQ", "equity"),
    ("US30", None), ("US100", None), ("DJI", None),        # index CFDs: hours not in the table
    ("WTI/USD", None), ("VOD:LSE", None), ("", None), (None, None),
])
def test_stream_market_class(symbol, asset):
    assert symbol_map.stream_market_class(symbol) == asset


def test_closed_and_stale_quotes_together_aggregate_to_stale():
    env = stream._stream_freshness({"A": {"state": "closed", "age_seconds": 5.0, "observed_at": "2026-09-22T13:59:55Z"},
                                    "B": {"state": "stale", "age_seconds": 9.0, "observed_at": "2026-09-22T13:59:51Z"}})
    assert env["state"] == "stale"


def test_only_closed_quotes_aggregate_to_closed():
    env = stream._stream_freshness({"A": {"state": "closed", "age_seconds": 5.0, "observed_at": "2026-09-22T13:59:55Z"}})
    assert env["state"] == "closed"
