"""TickStream frame and reference parsers — offline, network-free.

🔑 FIXTURE PROVENANCE. Nothing here was captured from a live feed: no key was read and no
authenticated call was made. Two kinds of fixture only:
  * `DOC_*` — copied from the examples on TickStream's official docs pages, read 2026-10-17
    (`tick-stream.xyz/docs/streaming`, `/docs/level2`, `/docs/rest`, `/docs/historical`).
  * everything else — SYNTHETIC, built from the documented field lists to exercise one rule.
"""
from __future__ import annotations

import json
from decimal import Decimal

import pytest

from providers.tickstream import frames as tf

NOW_S = 1749556900.0  # a fixed "now", 100 s after the docs' example timestamps

# --- documentation examples (verbatim from the docs pages, 2026-10-17) ----------------------- #
DOC_TICK = {"type": "tick", "symbol": "ES", "price": 5283.25, "size": 3, "side": "buy",
            "exch": "CME", "ts": 1749556800}                                  # /docs/streaming
DOC_BOOK = {"type": "book", "symbol": "ES",
            "bids": [[5283.00, 42], [5282.75, 88]],
            "asks": [[5283.25, 37], [5283.50, 61]],
            "imbalance": 0.18, "ts": 1749556800}                              # /docs/level2
DOC_QUOTE = {"symbol": "ES", "price": 5283.25, "bid": 5283.00, "ask": 5283.25,
             "ts": 1749556800, "price_ts": 1749556800, "quote_ts": 1749556800}  # /docs/rest
DOC_PING = {"type": "ping"}                                                    # /docs/streaming
DOC_PONG = {"type": "pong", "id": 1}                                           # /docs/streaming


def frame(obj) -> str:
    return json.dumps(obj)


# --- trades ---------------------------------------------------------------------------------- #

def test_documented_tick_is_a_trade_with_exact_decimals_and_seconds():
    out = tf.parse_ws_frame(frame(DOC_TICK), now_s=NOW_S)
    assert out == {"kind": "trade", "symbol": "ES", "price": Decimal("5283.25"),
                   "size": Decimal("3"), "side": "buy", "exch": "CME",
                   "ts_s": 1749556800, "flags": frozenset()}


@pytest.mark.parametrize("field", ["symbol", "price", "size", "side", "ts"])
def test_tick_missing_a_documented_field_is_rejected(field):
    bad = {k: v for k, v in DOC_TICK.items() if k != field}
    out = tf.parse_ws_frame(frame(bad))
    assert out["kind"] == "rejected" and out["frame_type"] == "tick"


@pytest.mark.parametrize("patch", [{"price": "abc"}, {"price": None}, {"price": True},
                                   {"price": float("inf")}, {"size": -1}, {"symbol": ""},
                                   {"ts": "1749556800"}, {"ts": 1749556800.5}, {"ts": 0}])
def test_tick_with_a_malformed_value_is_rejected(patch):
    out = tf.parse_ws_frame(frame({**DOC_TICK, **patch}))   # json.dumps writes inf as Infinity
    assert out["kind"] == "rejected"


def test_tick_stamped_in_microseconds_is_a_unit_mismatch_not_a_trade():
    out = tf.parse_ws_frame(frame({**DOC_TICK, "ts": 1749556800_000000}))
    assert out == {"kind": "rejected", "frame_type": "tick", "reason": "ts_unit"}


@pytest.mark.parametrize("patch", [{"size": 0}, {"side": "BUY"}, {"side": ""}])
def test_a_tick_that_is_not_a_trade_print_never_becomes_a_trade(patch):
    # A size-0 print with a buy/sell side, or a side outside the vendor's vocabulary, is not a trade.
    out = tf.parse_ws_frame(frame({**DOC_TICK, **patch}))
    assert out == {"kind": "unsupported", "frame_type": "tick", "reason": "not_a_trade_print"}


def test_a_print_with_side_unknown_is_a_trade_with_no_aggressor():
    # TickStream support, 2026-11-21: the socket sends a print with no exchange aggressor as
    # "side":"unknown", the same frame shape as REST. Live dropped it, so GC, SI and HG spans failed.
    out = tf.parse_ws_frame(frame({**DOC_TICK, "side": "unknown"}), now_s=NOW_S)
    assert out == {"kind": "trade", "symbol": "ES", "price": Decimal("5283.25"),
                   "size": Decimal("3"), "side": None, "exch": "CME",
                   "ts_s": 1749556800, "flags": frozenset()}


def test_differences_names_a_missing_print_with_no_aggressor():
    # The span evidence sorts keys with side None and names the REST stamp.
    from dataservices import tickstream_bars as tb
    rest = [{"ts_us": 1749556800_250000, "price": Decimal("5283.25"), "size": Decimal("3"), "side": None},
            {"ts_us": 1749556800_500000, "price": Decimal("5283.25"), "size": Decimal("3"), "side": "buy"}]
    live = [{"ts_s": 1749556800, "price": Decimal("5283.25"), "size": Decimal("3"), "side": "buy"}]
    out = tb.differences(live, rest)
    assert out == {"truncated": False, "entries": [
        {"second": 1749556800, "only_in": "rest", "price": "5283.25", "size": "3", "side": None,
         "count": 1, "rest_ts_us": [1749556800_250000]}]}


def test_a_side_unknown_print_agrees_with_its_rest_row():
    # The span check compares (price, size, side) per second. Both paths must give the same key.
    from dataservices import tickstream_bars as tb
    live = tf.parse_ws_frame(frame({**DOC_TICK, "side": "unknown"}), now_s=NOW_S)
    page = tf.parse_ticks_page({"symbol": "ES", "count": 1, "truncated": False, "ticks": [
        {"ts": 1749556800_250000, "price": 5283.25, "size": 3, "side": "unknown"}]})
    assert page["kind"] != "rejected", page
    out = tb.compare([live], page["rows"])
    assert out["agree"] and out["live_prints"] == out["rest_prints"] == 1


@pytest.mark.parametrize("side", [["buy"], {"x": 1}, 1, None])
def test_a_non_string_side_never_raises_and_never_becomes_a_trade(side):
    # review B1: membership was tested on an unhashable value and raised TypeError
    out = tf.parse_ws_frame(frame({**DOC_TICK, "side": side}))
    assert out == {"kind": "unsupported", "frame_type": "tick", "reason": "not_a_trade_print"}


def test_symbol_whitespace_is_stripped():
    out = tf.parse_ws_frame(frame({**DOC_TICK, "symbol": " ES "}))
    assert out["kind"] == "trade" and out["symbol"] == "ES"


def test_future_trade_timestamp_is_flagged_not_dropped():
    out = tf.parse_ws_frame(frame({**DOC_TICK, "ts": 1749557000}), now_s=NOW_S)
    assert out["kind"] == "trade" and out["flags"] == frozenset({"future_ts"})


def test_extra_fields_are_ignored_and_never_passed_through():
    out = tf.parse_ws_frame(frame({**DOC_TICK, "secret": "x", "seq": 7}))
    assert out["kind"] == "trade" and "secret" not in out and "seq" not in out


# --- L2 book (aggregated, full snapshot) ----------------------------------------------------- #

def test_documented_book_is_a_full_snapshot_of_aggregated_levels():
    out = tf.parse_ws_frame(frame(DOC_BOOK), now_s=NOW_S)
    assert out["kind"] == "book"
    assert out["snapshot"] is True
    assert out["bids"] == ((Decimal("5283.0"), Decimal("42")), (Decimal("5282.75"), Decimal("88")))
    assert out["asks"] == ((Decimal("5283.25"), Decimal("37")), (Decimal("5283.5"), Decimal("61")))
    assert out["imbalance"] == Decimal("0.18")
    assert out["ts_s"] == 1749556800 and out["flags"] == frozenset()
    # aggregated levels carry no order ids and no derived touch/BBO field is invented
    assert set(out) == {"kind", "symbol", "snapshot", "bids", "asks", "imbalance", "ts_s", "flags"}


@pytest.mark.parametrize("patch", [
    {"bids": [[5282.75, 88], [5283.00, 42]]},           # bids not descending
    {"asks": [[5283.50, 61], [5283.25, 37]]},           # asks not ascending
    {"bids": [[5283.00, 42], [5283.00, 10]]},           # duplicate price level
    {"bids": [[5283.00, 0]]},                           # size 0
    {"asks": [[5283.25, -5]]},                          # negative size
    {"bids": [[5283.00]]},                              # level is not a pair
    {"bids": [["x", 1]]},                               # non-numeric price
    {"bids": "nope"},                                   # not an array
    {"imbalance": 1.5},                                 # outside [-1, 1]
    {"ts": 1749556800_000000},                          # µs where seconds are documented
])
def test_malformed_book_is_rejected_whole(patch):
    out = tf.parse_ws_frame(frame({**DOC_BOOK, **patch}))
    assert out["kind"] == "rejected" and out["frame_type"] == "book"


def test_empty_side_and_crossed_or_locked_books_are_flagged_not_repaired():
    empty = tf.parse_ws_frame(frame({**DOC_BOOK, "asks": []}))
    assert empty["kind"] == "book" and empty["asks"] == () and "empty_asks" in empty["flags"]
    locked = tf.parse_ws_frame(frame({**DOC_BOOK, "asks": [[5283.00, 5]]}))
    assert "crossed_or_locked" in locked["flags"]
    crossed = tf.parse_ws_frame(frame({**DOC_BOOK, "asks": [[5282.50, 5]]}))
    assert "crossed_or_locked" in crossed["flags"]


def test_missing_imbalance_stays_missing():
    out = tf.parse_ws_frame(frame({k: v for k, v in DOC_BOOK.items() if k != "imbalance"}))
    assert out["kind"] == "book" and out["imbalance"] is None


# --- control, warning, error and unsupported frames ------------------------------------------ #

def test_ping_and_pong_are_control_frames():
    assert tf.parse_ws_frame(frame(DOC_PING)) == {"kind": "control", "frame_type": "ping"}
    assert tf.parse_ws_frame(frame(DOC_PONG)) == {"kind": "control", "frame_type": "pong"}


def test_welcome_and_feed_are_classified_without_inventing_their_fields():
    # The docs give no field list for either frame (2026-10-17).
    assert tf.parse_ws_frame(frame({"type": "welcome", "plan": "x"})) == {
        "kind": "control", "frame_type": "welcome"}
    assert tf.parse_ws_frame(frame({"type": "feed", "anything": 1})) == {
        "kind": "control", "frame_type": "feed", "upstream_state_changed": True}


def test_any_warning_marks_continuity_unproven_without_guessing_its_code():
    # `ticks_lagged` (prints dropped) is the docs' example; its field name is not documented.
    out = tf.parse_ws_frame(frame({"type": "warning", "code": "ticks_lagged"}))
    assert out == {"kind": "warning", "frame_type": "warning", "continuity": "unproven"}


def test_error_frame_keeps_the_code_and_drops_the_message():
    out = tf.parse_ws_frame(frame({"type": "error",
                                   "error": {"code": "plan_required", "message": "EVIL\nTEXT"}}))
    assert out == {"kind": "error", "frame_type": "error", "code": "plan_required"}
    assert "EVIL" not in repr(out)


def test_error_frame_without_a_string_code_keeps_code_none():
    out = tf.parse_ws_frame(frame({"type": "error", "error": {"message": "m"}}))
    assert out == {"kind": "error", "frame_type": "error", "code": None}


@pytest.mark.parametrize("code", ["EVIL\nCODE", "plan_required\n", "x" * 65, "Plan Required", ""])
def test_an_error_code_that_is_not_a_short_token_is_not_echoed(code):
    # review S3: vendor strings never leave the module unbounded
    out = tf.parse_ws_frame(frame({"type": "error", "error": {"code": code}}))
    assert out["code"] is None


@pytest.mark.parametrize("ftype", ["l3", "flash", "options", "option_trades"])
def test_documented_channels_outside_t1a_are_unsupported_not_parsed(ftype):
    out = tf.parse_ws_frame(frame({"type": ftype, "symbol": "ES"}))
    assert out == {"kind": "unsupported", "frame_type": ftype, "reason": "unsupported_type"}


@pytest.mark.parametrize("ftype", ["mystery", "EVIL\nTYPE", "x" * 500])
def test_an_unknown_type_is_never_echoed(ftype):
    # review S3
    out = tf.parse_ws_frame(frame({"type": ftype}))
    assert out == {"kind": "unsupported", "frame_type": None, "reason": "unknown_type"}


@pytest.mark.parametrize("raw", ["", "not json", "[1, 2]", "[]", "42", '"s"', b"\xff\xfe",
                                 json.dumps([DOC_TICK]), '{"no": "type"}', None])
def test_undecodable_or_untyped_frames_are_rejected_and_never_raise(raw):
    out = tf.parse_ws_frame(raw)
    assert out["kind"] == "rejected"


def test_a_pathologically_nested_frame_is_rejected_not_raised():
    # review S1: json.loads raises RecursionError on deep nesting
    assert tf.parse_ws_frame("[" * 200_000)["kind"] == "rejected"


# --- REST /quote: last trade and bid/ask kept apart ------------------------------------------ #

def test_documented_quote_keeps_last_price_and_bid_ask_separate():
    out = tf.parse_quote(DOC_QUOTE, now_s=NOW_S)
    assert out == {"kind": "quote", "symbol": "ES",
                   "last": {"price": Decimal("5283.25"), "ts_s": 1749556800},
                   "bid": Decimal("5283.0"), "ask": Decimal("5283.25"),
                   "quote_ts_s": 1749556800, "ts_s": 1749556800, "flags": frozenset()}


@pytest.mark.parametrize("drop", ["bid", "ask", "quote_ts"])
def test_missing_bid_ask_half_means_no_quote_never_filled_from_the_last_price(drop):
    out = tf.parse_quote({k: v for k, v in DOC_QUOTE.items() if k != drop})
    assert out["kind"] == "quote"
    assert out["bid"] is None and out["ask"] is None and out["quote_ts_s"] is None
    assert out["flags"] == frozenset({"no_quote", "quote_unreadable"})   # a partner is missing
    assert out["last"]["price"] == Decimal("5283.25")


def test_missing_last_price_keeps_the_quote():
    out = tf.parse_quote({k: v for k, v in DOC_QUOTE.items() if k not in ("price", "price_ts")})
    assert out["last"] is None and out["bid"] == Decimal("5283.0")
    assert out["flags"] == frozenset({"no_last"})


_NO_QUOTE_HALF = {k: v for k, v in DOC_QUOTE.items() if k not in ("bid", "ask", "quote_ts")}
_NO_LAST_HALF = {k: v for k, v in DOC_QUOTE.items() if k not in ("price", "price_ts")}


@pytest.mark.parametrize("payload, flags", [
    (_NO_QUOTE_HALF, {"no_quote"}),                                              # absent
    ({**_NO_QUOTE_HALF, "bid": "x", "ask": 5283.25, "quote_ts": 1749556800},
     {"no_quote", "quote_unreadable"}),                                          # malformed
    ({**DOC_QUOTE, "quote_ts": 1749556800_000000}, {"no_quote", "quote_unreadable"}),  # µs stamp
    ({**_NO_LAST_HALF, "price": None, "price_ts": 1749556800}, {"last_unreadable"}),   # malformed
    ({**DOC_QUOTE, "price_ts": 1749556800_000000}, {"last_unreadable"}),        # µs stamp
    ({**DOC_QUOTE, "price_ts": 1749556800.5}, {"last_unreadable"}),             # fractional
    ({**DOC_QUOTE, "ts": "now"}, {"ts_unreadable"}),
])
def test_quote_flags_tell_absent_from_unreadable(payload, flags):
    # review S2: a wrong-unit stamp must not read as a plain absence
    assert tf.parse_quote(payload)["flags"] == frozenset(flags)


def test_crossed_quote_is_flagged():
    out = tf.parse_quote({**DOC_QUOTE, "bid": 5284.00})
    assert "crossed_or_locked" in out["flags"]


@pytest.mark.parametrize("payload", [None, [], "x", {"price": 1}, {"symbol": ""}])
def test_unusable_quote_payload_is_rejected(payload):
    assert tf.parse_quote(payload)["kind"] == "rejected"


# --- REST /symbols row: contract identity, fail closed --------------------------------------- #

def _ref(**kw):
    # SYNTHETIC: the docs list these fields in prose but publish no response example.
    row = {"symbol": "ES", "name": "E-mini S&P 500", "exchange": "CME", "contract": "ESZ6",
           "contractSince": 1757000000, "subscribed": True, "streaming": True}
    row.update(kw)
    return row


def test_symbol_row_with_contract_and_epoch_is_declared_and_contract_stays_opaque():
    out = tf.parse_symbol_ref(_ref())
    assert out == {"kind": "symbol_ref", "symbol": "ES", "name": "E-mini S&P 500",
                   "exchange": "CME", "contract": "ESZ6", "contract_since_s": 1757000000,
                   "subscribed": True, "streaming": True, "identity": "declared"}


def test_iso_utc_contract_since_is_accepted():
    out = tf.parse_symbol_ref(_ref(contractSince="2025-09-04T15:33:20Z"))
    assert out["contract_since_s"] == 1757000000 and out["identity"] == "declared"


@pytest.mark.parametrize("patch", [{"contractSince": None}, {"contract": None},
                                   {"contract": ""}, {"contractSince": "2025-09-04T15:33:20"},
                                   {"contractSince": "yesterday"}, {"contractSince": 1757000000_000},
                                   {"contractSince": True},
                                   {"contractSince": "1969-12-31T00:00:00Z"},     # review N1
                                   {"contractSince": "0001-01-01T00:00:00+00:00"}])
def test_null_or_unreadable_identity_is_unverified(patch):
    out = tf.parse_symbol_ref(_ref(**patch))
    assert out["kind"] == "symbol_ref" and out["identity"] == "unverified"


def test_non_bool_flags_are_not_coerced():
    out = tf.parse_symbol_ref(_ref(subscribed="yes", streaming=1))
    assert out["subscribed"] is None and out["streaming"] is None


def test_roll_detection_needs_two_declared_references():
    a = tf.parse_symbol_ref(_ref())
    b = tf.parse_symbol_ref(_ref(contract="ESH7", contractSince=1765000000))
    unverified = tf.parse_symbol_ref(_ref(contractSince=None))
    assert tf.contract_changed(a, a) is False
    assert tf.contract_changed(a, b) is True
    assert tf.contract_changed(a, unverified) is None
    assert tf.contract_changed(unverified, b) is None
    assert tf.contract_changed(None, b) is None                     # review N2: never raises
    assert tf.contract_changed(a, tf.parse_symbol_ref({})) is None  # a rejected result


def test_symbol_row_without_symbol_is_rejected():
    assert tf.parse_symbol_ref({"contract": "ESZ6"})["kind"] == "rejected"


# --- REST /ticks and /history/ticks pages ---------------------------------------------------- #

def _row(ts_us, price=5283.25, size=1, side="buy"):
    # SYNTHETIC rows shaped like /docs/historical's tick row fields (ts, price, size, side).
    return {"ts": ts_us, "price": price, "size": size, "side": side}


def test_tick_rows_keep_microseconds_and_truncated_page_gives_the_documented_next_start():
    page = {"count": 2, "truncated": True,
            "ticks": [_row(1749556800_000001), _row(1749556801_250000, side="sell")]}
    out = tf.parse_ticks_page(page)
    assert [r["ts_us"] for r in out["rows"]] == [1749556800_000001, 1749556801_250000]
    assert out["rows"][1] == {"ts_us": 1749556801_250000, "price": Decimal("5283.25"),
                              "size": Decimal("1"), "side": "sell", "flags": frozenset()}
    assert out["truncated"] is True and out["count"] == 2
    assert out["next_start_s"] == 1749556801          # last_ts // 1_000_000
    assert out["rejected"] == 0 and out["flags"] == frozenset()


def test_untruncated_page_has_no_next_start():
    out = tf.parse_ticks_page({"count": 1, "truncated": False, "ticks": [_row(1749556800_000001)]})
    assert out["next_start_s"] is None


def test_clamped_history_page_is_reported():
    out = tf.parse_ticks_page({"count": 0, "truncated": False, "history_clamped": True,
                               "ticks": []})
    assert out["history_clamped"] is True and out["rows"] == []


def test_bad_rows_are_counted_out_and_seconds_rows_are_a_unit_mismatch():
    page = {"count": 3, "truncated": False,
            "ticks": [_row(1749556800_000001), _row(1749556800), {"ts": 1749556802_000000}]}
    out = tf.parse_ticks_page(page)
    assert len(out["rows"]) == 1 and out["rejected"] == 2


@pytest.mark.parametrize("side", ["?", ["buy"], {}, 1, None])
def test_unrecognised_row_side_is_kept_as_none_with_a_flag_and_never_raises(side):
    out = tf.parse_ticks_page({"count": 1, "truncated": False,
                               "ticks": [_row(1749556800_000001, side=side)]})
    assert out["rejected"] == 0
    assert out["rows"][0]["side"] is None and "side_unrecognised" in out["rows"][0]["flags"]


def test_out_of_order_page_is_flagged():
    page = {"count": 2, "truncated": False,
            "ticks": [_row(1749556801_000000), _row(1749556800_000000)]}
    out = tf.parse_ticks_page(page)
    assert {"out_of_order", "out_of_order_cross_second"} <= out["flags"]
    assert "out_of_order_in_second" not in out["rows"][1]["flags"]


def test_a_swap_inside_one_second_is_flagged_on_its_row_and_never_sorted():
    """NQ 2026-10-30: 28970.75 at .561621 then 28970.5 at .560996 — 625 µs back, same second."""
    page = {"count": 3, "truncated": False,
            "ticks": [_row(1749556800_561621), _row(1749556800_560996), _row(1749556801_000000)]}
    out = tf.parse_ticks_page(page)
    assert "out_of_order" in out["flags"] and "out_of_order_cross_second" not in out["flags"]
    assert [r["ts_us"] for r in out["rows"]] == [1749556800_561621, 1749556800_560996, 1749556801_000000]
    assert ["out_of_order_in_second" in r["flags"] for r in out["rows"]] == [False, True, False]


def test_only_the_row_that_steps_back_is_flagged_and_a_later_cross_second_step_still_refuses():
    chain = tf.parse_ticks_page({"ticks": [_row(1749556800_000500), _row(1749556800_000200),
                                           _row(1749556800_000300)]})
    assert ["out_of_order_in_second" in r["flags"] for r in chain["rows"]] == [False, True, False]
    assert "out_of_order_cross_second" not in chain["flags"]
    mixed = tf.parse_ticks_page({"ticks": [_row(1749556800_000500), _row(1749556800_000200),
                                           _row(1749556801_000000), _row(1749556800_999999)]})
    assert "out_of_order_cross_second" in mixed["flags"] and "out_of_order_in_second" in mixed["rows"][1]["flags"]


def test_a_flagged_row_repeated_by_the_next_page_is_neither_dropped_nor_duplicated():
    one = tf.parse_ticks_page({"ticks": [_row(1749556800_000500), _row(1749556800_000200)]})["rows"]
    two = tf.parse_ticks_page({"ticks": [_row(1749556800_000500), _row(1749556800_000200),
                                         _row(1749556801_000000)]})["rows"]
    held = one + tf.merge_tick_pages(one, two)
    assert [r["ts_us"] for r in held] == [1749556800_000500, 1749556800_000200, 1749556801_000000]
    assert ["out_of_order_in_second" in r["flags"] for r in held] == [False, True, False]


@pytest.mark.parametrize("payload", [None, [], {"ticks": "x"}, {"count": 1}])
def test_page_without_a_rows_array_is_rejected(payload):
    assert tf.parse_ticks_page(payload)["kind"] == "rejected"


def test_merge_drops_only_the_boundary_rows_already_held():
    prev = tf.parse_ticks_page({"truncated": True, "ticks": [
        _row(1749556800_100000), _row(1749556801_200000), _row(1749556801_200000, size=2)]})["rows"]
    # The next page restarts at second 1749556801, so it repeats that second's rows — and holds a
    # genuinely new print at the same microsecond as an old one (identical except size).
    nxt = tf.parse_ticks_page({"truncated": False, "ticks": [
        _row(1749556801_200000), _row(1749556801_200000, size=2), _row(1749556801_200000, size=5),
        _row(1749556802_000000)]})["rows"]
    merged = tf.merge_tick_pages(prev, nxt)
    assert [(r["ts_us"], r["size"]) for r in merged] == [
        (1749556801_200000, Decimal("5")), (1749556802_000000, Decimal("1"))]


def test_merge_drops_a_repeated_row_from_before_the_boundary_second():
    prev = tf.parse_ticks_page({"ticks": [_row(1749556799_900000), _row(1749556801_200000)]})["rows"]
    nxt = tf.parse_ticks_page({"ticks": [_row(1749556799_900000), _row(1749556801_200000),
                                         _row(1749556803_000000)]})["rows"]
    assert [r["ts_us"] for r in tf.merge_tick_pages(prev, nxt)] == [1749556803_000000]


def test_merge_accumulates_across_three_pages_without_loss_or_duplicates():
    all_rows = [_row(1749556800_000000 + i * 400_000, size=1 + i % 3) for i in range(9)]
    pages = [all_rows[0:4], all_rows[2:7], all_rows[5:9]]     # each page repeats some held rows
    held: list[dict] = []
    for page in pages:
        held += tf.merge_tick_pages(held, tf.parse_ticks_page({"ticks": page})["rows"])
    assert [r["ts_us"] for r in held] == [r["ts"] for r in all_rows]


def test_merge_with_no_previous_rows_keeps_everything():
    rows = tf.parse_ticks_page({"ticks": [_row(1749556800_000001)]})["rows"]
    assert tf.merge_tick_pages([], rows) == rows


# --- the tick map is resolved once per parse call ---------------------------------- #

@pytest.fixture
def tick_calls(monkeypatch):
    calls = []

    def counting(path):
        calls.append(path)
        return {"NQ": Decimal("0.25")}

    monkeypatch.setattr(tf, "master_ticks", counting)
    return calls


def test_book_frame_resolves_the_tick_map_once(tick_calls):
    bids = [[20000 - 0.25 * i, 5] for i in range(10)]
    asks = [[20000.25 + 0.25 * i, 5] for i in range(10)]
    frame = json.dumps({"type": "book", "symbol": "NQ", "ts": 1_700_000_000, "bids": bids, "asks": asks})
    result = tf.parse_ws_frame(frame)
    assert result["kind"] == "book"
    assert len(result["bids"]) == 10 and len(result["asks"]) == 10
    assert len(tick_calls) == 1


def test_tick_frame_resolves_the_tick_map_once(tick_calls):
    frame = json.dumps({"type": "tick", "symbol": "NQ", "price": 20000.25, "size": 2,
                        "side": "buy", "ts": 1_700_000_000})
    assert tf.parse_ws_frame(frame)["kind"] == "trade"
    assert len(tick_calls) == 1


def test_ticks_page_resolves_the_tick_map_once(tick_calls):
    rows = [{"ts": 1_700_000_000_000_000 + i, "price": 20000.25, "size": 1, "side": "buy"}
            for i in range(50)]
    page = tf.parse_ticks_page({"symbol": "NQ", "ticks": rows})
    assert len(page["rows"]) == 50
    assert len(tick_calls) == 1


def test_quote_resolves_the_tick_map_once(tick_calls):
    payload = {"symbol": "NQ", "price": 20000.25, "price_ts": 1_700_000_000,
               "bid": 20000.0, "ask": 20000.25, "quote_ts": 1_700_000_000}
    assert tf.parse_quote(payload)["kind"] == "quote"
    assert len(tick_calls) == 1


def test_next_frame_sees_a_changed_store_path(tick_calls, monkeypatch, tmp_path):
    frame = json.dumps({"type": "tick", "symbol": "NQ", "price": 20000.25, "size": 2,
                        "side": "buy", "ts": 1_700_000_000})
    tf.parse_ws_frame(frame)
    settings = tf.get_settings()
    monkeypatch.setattr(settings, "instruments_db_path", str(tmp_path / "other.db"), raising=False)
    tf.parse_ws_frame(frame)
    assert len(tick_calls) == 2
    assert tick_calls[0] != tick_calls[1]


def test_book_without_levels_reads_no_tick_map(tick_calls):
    frame = json.dumps({"type": "book", "symbol": "NQ", "ts": 1_700_000_000})
    assert tf.parse_ws_frame(frame) == {"kind": "rejected", "frame_type": "book", "reason": "bad_levels"}
    assert tick_calls == []


def test_empty_ticks_page_reads_no_tick_map(tick_calls):
    assert tf.parse_ticks_page({"symbol": "NQ", "ticks": []})["rows"] == []
    assert tick_calls == []


def test_bad_store_path_type_is_still_a_bad_number_reject(monkeypatch):
    # Old code built the path inside the try, so a TypeError from Path became this reject.
    monkeypatch.setattr(tf.get_settings(), "instruments_db_path", 123, raising=False)
    tick = json.dumps({"type": "tick", "symbol": "NQ", "price": 20000.25, "size": 2,
                       "side": "buy", "ts": 1_700_000_000})
    assert tf.parse_ws_frame(tick) == {"kind": "rejected", "frame_type": "tick", "reason": "bad_number"}
    book = json.dumps({"type": "book", "symbol": "NQ", "ts": 1_700_000_000,
                       "bids": [[20000.0, 1]], "asks": [[20000.25, 1]]})
    assert tf.parse_ws_frame(book) == {"kind": "rejected", "frame_type": "book", "reason": "bad_levels"}
