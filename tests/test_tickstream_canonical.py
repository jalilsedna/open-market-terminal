"""TickStream frames map into canonical records — clocks and units kept, a root never
passed off as an exact expiry, and no record assigned to a contract it cannot be proven under.

Network-free and offline: the inputs are `providers/tickstream/frames.py` results built from the
documented payload shapes (none captured from a live feed).
"""
from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from marketdata.events import AggressorSource, Side
from marketdata.states import DataState
from providers.tickstream import canonical as c
from providers.tickstream import frames


def _s(y, mo, d, h=0, mi=0, s=0) -> int:
    return int(datetime(y, mo, d, h, mi, s, tzinfo=UTC).timestamp())


ROLL = _s(2026, 12, 11, 14, 0)                    # the declared roll second (illustrative)
OLD = c.ContractEpoch("NQ", "NQZ6", _s(2026, 9, 12), observed_at_s=_s(2026, 12, 1))
NEW = c.ContractEpoch("NQ", "NQH7", ROLL, observed_at_s=ROLL + 30)


def _tick(ts, side="buy", **extra):
    return frames.parse_ws_frame(json.dumps({"type": "tick", "symbol": "NQ", "price": "21000.25",
                                             "size": "2", "side": side, "exch": "CME", "ts": ts,
                                             **extra}))


def _ns(ts_s: int) -> int:
    return ts_s * 1_000_000_000


# --- clocks and units ---------------------------------------------------------------------------- #

def test_a_stream_print_keeps_whole_seconds_and_the_receipt_clock_apart():
    t = c.trade(_tick(ROLL - 60), epochs=[OLD], received_at_ns=_ns(ROLL - 60) + 250_000_000)
    assert t.meta.event_at == c.VendorTime(ROLL - 60, c.TimeUnit.SECONDS)
    assert t.meta.event_at.ns == _ns(ROLL - 60)                 # exact; no invented fraction
    assert t.meta.received_at_ns == _ns(ROLL - 60) + 250_000_000
    ev = t.to_event(data_state=DataState.REPLAY)
    assert ev.ts.exchange_ts_ns == _ns(ROLL - 60) and ev.ts.local_recv_ts_ns == _ns(ROLL - 60) + 250_000_000
    assert ev.aggressor is Side.BID and ev.aggressor_source is AggressorSource.NATIVE
    assert ev.data_state is DataState.REPLAY                    # the caller's, never assumed live


def test_rest_tick_rows_stay_in_microseconds():
    us = (ROLL - 60) * 1_000_000 + 123_456
    page = frames.parse_ticks_page({"ticks": [{"ts": us, "price": "21000", "size": "1", "side": "sell"}]})
    [t] = c.tick_row_trades(page, root="NQ", epochs=[OLD], received_at_ns=None)
    assert t.meta.event_at == c.VendorTime(us, c.TimeUnit.MICROSECONDS)
    assert t.meta.event_at.ns == us * 1_000 and t.meta.event_at.second == ROLL - 60
    assert t.aggressor is Side.ASK and "no_receipt_time" in t.meta.quality


def test_a_microsecond_stamp_on_the_stream_and_a_malformed_one_are_rejected_upstream():
    assert _tick(ROLL * 1_000_000)["kind"] == "rejected"
    assert _tick("soon")["kind"] == "rejected"
    assert c.trade(_tick(ROLL * 1_000_000), epochs=[OLD], received_at_ns=None) is None


def test_a_future_stamp_is_carried_as_quality_not_dropped_or_fixed():
    raw = frames.parse_ws_frame(json.dumps({"type": "tick", "symbol": "NQ", "price": "1", "size": "1",
                                            "side": "buy", "ts": ROLL + 3600}), now_s=ROLL)
    t = c.trade(raw, epochs=[OLD], received_at_ns=_ns(ROLL))
    assert "future_ts" in t.meta.quality and t.meta.event_at.value == ROLL + 3600


# --- identity: a root is not a contract ---------------------------------------------------------- #

def test_contract_null_is_unverified_and_never_an_expiry():
    ref = frames.parse_symbol_ref({"symbol": "NQ", "contract": None, "contractSince": None})
    epoch = c.ContractEpoch.from_symbol_ref(ref, observed_at_s=ROLL)
    t = c.trade(_tick(ROLL + 60), epochs=[epoch], received_at_ns=_ns(ROLL + 61))
    assert t.meta.identity.status is c.EpochStatus.UNVERIFIED and t.meta.identity.contract is None
    assert t.meta.identity.instrument_key == "tickstream:NQ:unresolved"
    assert "contract_unverified" in t.meta.quality


def test_no_declaration_at_all_is_unknown():
    t = c.trade(_tick(ROLL), epochs=[], received_at_ns=_ns(ROLL))
    assert t.meta.identity.status is c.EpochStatus.UNKNOWN
    assert t.to_event(data_state=DataState.REPLAY).instrument_key == "tickstream:NQ:unresolved"


def test_a_contract_since_change_mid_session_splits_the_tape_at_the_declared_second():
    epochs = [OLD, NEW]
    before = c.trade(_tick(ROLL - 1), epochs=epochs, received_at_ns=_ns(ROLL + 60))
    at = c.trade(_tick(ROLL), epochs=epochs, received_at_ns=_ns(ROLL + 60))
    after = c.trade(_tick(ROLL + 1), epochs=epochs, received_at_ns=_ns(ROLL + 60))
    assert before.meta.identity.contract == "NQZ6"
    assert at.meta.identity.status is c.EpochStatus.AMBIGUOUS and at.meta.identity.contract is None
    assert after.meta.identity.contract == "NQH7" and after.meta.identity.epoch_since_s == ROLL
    assert c.single_contract([before, after]) is False          # no mixed-expiry series
    assert c.single_contract([after]) is True and c.single_contract([before, at]) is False
    assert c.single_contract([]) is False


def test_a_print_after_the_last_confirmation_says_the_contract_is_not_reconfirmed():
    # Received before NEW was observed: the caller only knew OLD, so the record names OLD — and says
    # that no confirmation covers it (a roll it has not seen yet is not ruled out). Never NQH7 unseen.
    t = c.trade(_tick(ROLL + 5), epochs=[OLD, NEW], received_at_ns=_ns(ROLL + 6))
    ident = t.meta.identity
    assert ident.contract == "NQZ6" and ident.reconfirmed is False
    assert ident.confirmed_through_s == OLD.observed_at_s
    assert "declaration_not_reconfirmed" in t.meta.quality
    # Replayed once NEW is known, the same print maps to the contract that was really in force.
    later = c.trade(_tick(ROLL + 5), epochs=[OLD, NEW], received_at_ns=_ns(ROLL + 60))
    assert later.meta.identity.contract == "NQH7" and later.meta.identity.reconfirmed is True
    # A print the latest observation covers is reconfirmed.
    covered = c.trade(_tick(ROLL - 60), epochs=[OLD, NEW], received_at_ns=_ns(ROLL + 60))
    assert covered.meta.identity.reconfirmed is True and "declaration_not_reconfirmed" not in covered.meta.quality
    early = c.trade(_tick(ROLL + 5), epochs=[NEW], received_at_ns=_ns(ROLL + 6))
    assert early.meta.identity.status is c.EpochStatus.UNKNOWN


def test_a_print_before_every_known_declaration_is_unknown():
    t = c.trade(_tick(_s(2026, 9, 1)), epochs=[OLD], received_at_ns=_ns(_s(2026, 12, 2)))
    assert t.meta.identity.status is c.EpochStatus.UNKNOWN


def test_identity_is_read_in_utc_seconds_across_the_dst_change():
    # US DST ends 2026-11-01 06:00Z; a declaration effective then splits prints by UTC second only.
    dst = _s(2026, 11, 1, 6, 0)
    epochs = [c.ContractEpoch("ES", "ESZ6", _s(2026, 9, 12), observed_at_s=_s(2026, 10, 1)),
              c.ContractEpoch("ES", "ESH7", dst, observed_at_s=dst)]

    def tick(ts):
        return frames.parse_ws_frame(json.dumps(
            {"type": "tick", "symbol": "ES", "price": "6000", "size": "1", "side": "sell", "ts": ts}))

    assert c.trade(tick(dst - 1), epochs=epochs, received_at_ns=_ns(dst + 5)).meta.identity.contract == "ESZ6"
    assert c.trade(tick(dst + 1), epochs=epochs, received_at_ns=_ns(dst + 5)).meta.identity.contract == "ESH7"


def test_a_micro_root_never_borrows_the_full_size_contract():
    t = frames.parse_ws_frame(json.dumps({"type": "tick", "symbol": "MNQ", "price": "1", "size": "1",
                                          "side": "buy", "ts": ROLL + 60}))
    assert c.trade(t, epochs=[OLD, NEW], received_at_ns=_ns(ROLL + 61)).meta.identity.status \
        is c.EpochStatus.UNKNOWN


# --- three objects stay three -------------------------------------------------------------------- #

def test_a_book_snapshot_keeps_its_levels_and_its_own_identity():
    raw = frames.parse_ws_frame(json.dumps({"type": "book", "symbol": "NQ", "ts": ROLL + 60,
                                            "bids": [["21000", "3"]], "asks": [["21000.25", "4"]],
                                            "imbalance": "-0.1"}))
    b = c.book(raw, epochs=[OLD, NEW], received_at_ns=_ns(ROLL + 61), connection_generation=2)
    assert b.bids == ((Decimal("21000"), Decimal("3")),) and b.imbalance == Decimal("-0.1")
    assert b.meta.identity.contract == "NQH7" and b.meta.connection_generation == 2
    assert c.trade(raw, epochs=[OLD], received_at_ns=None) is None     # a book is not a trade


def test_a_last_price_is_never_a_quote():
    no_quote = frames.parse_quote({"symbol": "NQ", "price": "21000", "price_ts": ROLL})
    assert c.quote(no_quote, epochs=[OLD], received_at_ns=_ns(ROLL)) is None
    q = frames.parse_quote({"symbol": "NQ", "bid": "21000", "ask": "21000.25", "quote_ts": ROLL + 60})
    rec = c.quote(q, epochs=[OLD, NEW], received_at_ns=_ns(ROLL + 61))
    assert (rec.bid, rec.ask) == (Decimal("21000"), Decimal("21000.25"))
    assert rec.meta.event_at.value == ROLL + 60 and rec.meta.identity.contract == "NQH7"


def test_the_record_says_what_it_does_not_know():
    t = c.trade(_tick(ROLL + 60), epochs=[OLD, NEW], received_at_ns=_ns(ROLL + 61))
    d = t.meta.to_dict()
    assert d["provider"] == "tickstream" and d["schema_version"] == c.SCHEMA_VERSION
    assert d["selection_policy"] == "vendor_declared_front" and d["identity"] == "declared"
    assert d["delay_class"] is None and d["event_at_unit"] == "s" and d["venue"] == "CME"


@pytest.mark.parametrize("bad", [None, {"kind": "rejected"}, {"kind": "control", "frame_type": "ping"}])
def test_anything_but_its_own_kind_maps_to_nothing(bad):
    assert c.trade(bad, epochs=[], received_at_ns=None) is None
    assert c.book(bad, epochs=[], received_at_ns=None) is None
    assert c.quote(bad, epochs=[], received_at_ns=None) is None
    assert c.tick_row_trades(bad, root="NQ", epochs=[], received_at_ns=None) == []


# --- review B1–B3: the newest observation speaks, conflicts are not resolved by a winner ---------- #

def test_a_later_unreadable_declaration_makes_the_contract_unverified():
    # B1: the vendor now says null (unverified); an older readable declaration does not override it.
    null = c.ContractEpoch("NQ", None, None, observed_at_s=ROLL + 600)
    t = c.trade(_tick(ROLL + 700), epochs=[OLD, NEW, null], received_at_ns=_ns(ROLL + 701))
    assert t.meta.identity.status is c.EpochStatus.UNVERIFIED and t.meta.identity.contract is None
    assert {"contract_unverified", "latest_declaration_unreadable"} <= t.meta.quality


def test_two_contracts_with_the_same_since_are_ambiguous():
    clash = c.ContractEpoch("NQ", "NQM7", ROLL, observed_at_s=ROLL + 40)
    t = c.trade(_tick(ROLL + 60), epochs=[OLD, NEW, clash], received_at_ns=_ns(ROLL + 61))
    assert t.meta.identity.status is c.EpochStatus.AMBIGUOUS
    assert "conflicting_declarations" in t.meta.quality


def test_a_correction_to_an_earlier_since_is_ambiguous():
    # The newest observation names NQZ6 effective earlier than an already-seen NQH7: not provable.
    corrected = c.ContractEpoch("NQ", "NQZ6", ROLL - 3600, observed_at_s=ROLL + 90)
    t = c.trade(_tick(ROLL + 60), epochs=[OLD, NEW, corrected], received_at_ns=_ns(ROLL + 100))
    assert t.meta.identity.status is c.EpochStatus.AMBIGUOUS


def test_a_revert_to_the_older_contract_stays_ambiguous_while_both_are_held():
    reverted = c.ContractEpoch("NQ", "NQZ6", _s(2026, 9, 12), observed_at_s=ROLL + 600)
    for ts in (ROLL - 3600, ROLL + 60):            # sticky: the conflict ignores the record's second
        t = c.trade(_tick(ts), epochs=[OLD, NEW, reverted], received_at_ns=_ns(ROLL + 601))
        assert t.meta.identity.status is c.EpochStatus.AMBIGUOUS


def test_the_same_contract_re_declared_is_not_a_conflict():
    again = c.ContractEpoch("NQ", "NQH7", ROLL, observed_at_s=ROLL + 3600)
    t = c.trade(_tick(ROLL + 600), epochs=[OLD, NEW, again], received_at_ns=_ns(ROLL + 3601))
    assert t.meta.identity.contract == "NQH7" and t.meta.identity.reconfirmed is True
    assert t.meta.identity.confirmed_through_s == ROLL + 3600


def test_a_microsecond_row_in_the_roll_second_is_ambiguous_and_after_it_is_declared():
    page = frames.parse_ticks_page({"ticks": [
        {"ts": ROLL * 1_000_000 + 999_999, "price": "1", "size": "1", "side": "buy"},
        {"ts": (ROLL + 1) * 1_000_000, "price": "1", "size": "1", "side": "buy"}]})
    at, after = c.tick_row_trades(page, root="NQ", epochs=[OLD, NEW], received_at_ns=_ns(ROLL + 60))
    assert at.meta.identity.status is c.EpochStatus.AMBIGUOUS
    assert after.meta.identity.contract == "NQH7"


def test_the_shared_event_keeps_second_resolution_and_the_record_keeps_the_rest():
    t = c.trade(_tick(ROLL + 60), epochs=[OLD, NEW], received_at_ns=_ns(ROLL + 60) + 400_000_000)
    ev = t.to_event(data_state=DataState.REPLAY)
    assert ev.ts.exchange_ts_ns % 1_000_000_000 == 0            # a whole second, as sent
    assert t.meta.event_at.unit is c.TimeUnit.SECONDS and t.meta.data_through_s == ROLL + 60
    assert not hasattr(ev, "quality")                            # quality lives on the record only


def test_only_the_nq_collector_and_the_feed_runtime_import_the_module():
    """The first user is the NQ collector (records beside its own reading); a later step adds the
    shared feed runtime (`dataservices/ → providers/`, the approved direction)."""
    import pathlib
    import re

    root = pathlib.Path(__file__).resolve().parents[1]
    pattern = re.compile(r"tickstream\.canonical|tickstream import .*canonical")
    offenders = [f.relative_to(root).as_posix() for d in ("app", "services", "dataservices", "providers",
                                                          "marketdata")
                 for f in (root / d).rglob("*.py")
                 if f.name != "canonical.py" and pattern.search(f.read_text(encoding="utf-8"))]
    offenders += ["mcp_server.py"] if pattern.search((root / "mcp_server.py").read_text(encoding="utf-8")) else []
    assert sorted(offenders) == ["dataservices/tickstream_runtime.py"]
