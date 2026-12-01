"""Per-root book and trade-tape state over the feed owner's events.

Network-free and SYNTHETIC: frames are built from the vendor's documented fields, parsed by the
real `frames` parser, and delivered as the feed owner's events. `FeedState` meets T3's fixtures:
duplicate, out-of-order, gap, reconnect, empty, malformed.
"""
from __future__ import annotations

import ast
import json
from pathlib import Path

from dataservices import tickstream_feed as tf
from dataservices import tickstream_state as tss
from providers.tickstream import frames as tsf

REPO = Path(__file__).resolve().parents[1]
S = 1_000_000_000
T0 = 1_760_700_000


def ns(sec: float) -> int:
    return int(round(sec * S))


def book(ts, bids=((21000.25, 5), (21000.0, 7)), asks=((21000.5, 3), (21000.75, 1)), symbol="NQ"):
    return json.dumps({"type": "book", "symbol": symbol, "bids": [list(b) for b in bids],
                       "asks": [list(a) for a in asks], "imbalance": 0.25, "ts": ts})


def tick(ts, price=21000.5, size=2, side="buy", symbol="NQ"):
    return json.dumps({"type": "tick", "symbol": symbol, "price": price, "size": size,
                       "side": side, "exch": "CME", "ts": ts})


def symbols(contract="NQZ6", since="2026-09-12T13:30:00Z"):
    return json.dumps({"futures": [{"symbol": "NQ", "name": "E-mini Nasdaq-100", "exchange": "CME",
                                    "contract": contract, "contractSince": since,
                                    "subscribed": True, "streaming": True}]})


PING = json.dumps({"type": "ping"})
WARNING = json.dumps({"type": "warning"})


# --- FeedState over the feed owner's events --------------------------------------------------- #

class Queue:
    """A subscription stand-in: `drain()` and `dropped`, as `tickstream_feed.Subscription`."""

    def __init__(self):
        self.events, self.dropped = [], 0

    def drain(self, limit=None):
        out, self.events = self.events, []
        return out


def connecting(gen, at):
    return {"event": "connecting", "generation": gen, "recv_ns": ns(at)}


def frame(raw, gen, recv_ns):
    return {"event": "frame", "generation": gen, "recv_ns": recv_ns, "raw": raw,
            "parsed": tsf.parse_ws_frame(raw, now_s=recv_ns / S)}


def feed(*events, roots=("NQ",)):
    q = Queue()
    st = tss.FeedState(list(roots), q)
    q.events = list(events)
    st.pump()
    return st, q


def test_a_fresh_snapshot_reads_live_only_with_a_declared_contract():
    st, _ = feed(connecting(1, T0), frame(book(T0), 1, ns(T0)))
    assert st.book_state("NQ", ns(T0 + 1), declared=True)[0] == "live"
    assert st.book_state("NQ", ns(T0 + 1), declared=False)[0] == "identity_unverified"


def test_a_duplicate_or_older_snapshot_never_refreshes_the_book():
    st, _ = feed(connecting(1, T0), frame(book(T0), 1, ns(T0)),
                 frame(book(T0), 1, ns(T0 + 4)), frame(book(T0 - 1), 1, ns(T0 + 5)))
    assert st.counts["book_ts_not_advanced"] == 2
    assert st.book_state("NQ", ns(T0 + 5) + 1, declared=True)[0] == "stale"


def test_a_heartbeat_never_revives_a_stale_book():
    st, q = feed(connecting(1, T0), frame(book(T0), 1, ns(T0)))
    q.events = [frame(PING, 1, ns(T0 + 6))]
    st.pump()
    assert st.book_state("NQ", ns(T0 + 6), declared=True)[0] == "stale"


def test_a_snapshot_replaces_the_book_whole_never_as_a_delta():
    st, _ = feed(connecting(1, T0), frame(book(T0), 1, ns(T0)),
                 frame(book(T0 + 1, bids=((20999.0, 1),), asks=((21001.0, 1),)), 1, ns(T0 + 1)))
    b = st.summary("NQ", ns(T0 + 1), declared=True)["book"]
    assert b["touch"]["bid"] == {"price": "20999", "size": "1"}
    assert len(st.tapes["NQ"].book["bids"]) == 1


def test_an_empty_or_crossed_snapshot_is_invalid_and_a_malformed_frame_changes_nothing():
    empty = json.dumps({"type": "book", "symbol": "NQ", "bids": [], "asks": [], "imbalance": 0,
                        "ts": T0})
    st, q = feed(connecting(1, T0), frame(empty, 1, ns(T0)))
    assert st.book_state("NQ", ns(T0), declared=True)[0] == "invalid_book"
    q.events = [frame("{not json", 1, ns(T0) + 1)]
    st.pump()
    assert st.counts["frame_rejected"] == 1 and st.book_state("NQ", ns(T0), declared=True)[0] == "invalid_book"


def test_a_reconnect_invalidates_the_book_until_a_fresh_snapshot_and_the_tape_stays_lossy():
    st, q = feed(connecting(1, T0), frame(book(T0), 1, ns(T0)), frame(tick(T0), 1, ns(T0)),
                 {"event": "disconnected", "generation": 1, "recv_ns": ns(T0 + 1),
                  "reason": "closed by server"},
                 connecting(2, T0 + 2))
    assert st.book_state("NQ", ns(T0 + 2), declared=True)[0] == "no_data"
    q.events = [frame(tick(T0 + 2), 2, ns(T0 + 2))]
    st.pump()
    assert st.book_state("NQ", ns(T0 + 2), declared=True)[0] == "no_data"   # a print is no book
    q.events = [frame(book(T0 + 2), 2, ns(T0 + 2))]
    st.pump()
    s = st.summary("NQ", ns(T0 + 2), declared=True)
    assert s["book"]["state"] == "live"
    assert s["trades"]["continuity"] == "lossy"                       # a new book restores no tape
    assert s["loss_signals"]["counts"] == {"disconnect": 1}


def test_a_book_from_an_earlier_generation_is_no_book():
    tape = tss.RootTape("NQ")
    tape.apply_book(tsf.parse_ws_frame(book(T0), now_s=T0), ns(T0), 1)
    assert tape.current_book(1) is not None and tape.current_book(2) is None
    assert tape.book_state(ns(T0), connected=True, generation=2, frames_this_connection=1,
                           declared=True)[0] == "no_data"


def test_a_roll_drops_the_book_until_a_fresh_snapshot_and_marks_that_root_lossy():
    st, q = feed(connecting(1, T0), frame(book(T0), 1, ns(T0)), roots=("NQ", "ES"))
    st.note_roll("NQ", ns(T0), "declared front contract changed")
    assert st.book_state("NQ", ns(T0), declared=True)[0] == "no_data"
    assert st.continuity("NQ") == "lossy" and st.continuity("ES") == "unproven"
    q.events = [frame(book(T0 + 1), 1, ns(T0 + 1))]
    st.pump()
    assert st.book_state("NQ", ns(T0 + 1), declared=True)[0] == "live"
    assert st.loss_counts["NQ"] == {"roll": 1}


def test_a_dropped_connecting_event_leaves_every_later_frame_unapplied():
    sub = tf.Subscription("t3", maxlen=1)
    st = tss.FeedState(["NQ"], sub)
    sub._offer(connecting(1, T0))
    st.pump()
    sub._offer({"event": "disconnected", "generation": 1, "recv_ns": ns(T0 + 1), "reason": "x"})
    sub._offer(connecting(2, T0 + 2))                 # dropped: the queue still holds one event
    st.pump()
    sub._offer(frame(book(T0 + 2), 2, ns(T0 + 2)))
    st.pump()
    assert st.counts["frame_outside_connection"] == 1 and st.tapes["NQ"].book is None
    assert st.loss_counts["NQ"]["consumer_dropped"] == 1


def test_a_frame_from_an_earlier_generation_is_never_applied():
    st, _ = feed(connecting(1, T0), connecting(2, T0 + 1), frame(book(T0 + 1), 1, ns(T0 + 1)))
    assert st.counts["frame_outside_connection"] == 1
    assert st.tapes["NQ"].book is None


def test_ticks_lagged_silence_and_a_consumer_drop_each_open_a_lossy_window():
    st, q = feed(connecting(1, T0), frame(tick(T0), 1, ns(T0)), frame(WARNING, 1, ns(T0 + 1)),
                 frame(tick(T0 + 50), 1, ns(T0 + 50)))
    q.dropped = 3
    st.pump()
    counts = st.summary("NQ", ns(T0 + 50), declared=True)["loss_signals"]["counts"]
    assert counts == {"consumer_dropped": 1, "silence": 1, "vendor_warning": 1}
    assert st.continuity("NQ") == "lossy"


def test_trades_are_counted_per_root_and_out_of_order_prints_never_advance_the_tape():
    st, _ = feed(connecting(1, T0), frame(tick(T0, side="sell"), 1, ns(T0)),
                 frame(tick(T0 - 1), 1, ns(T0) + 1), frame(tick(T0, symbol="ES"), 1, ns(T0) + 2),
                 frame(tick(T0, symbol="YM"), 1, ns(T0) + 3), roots=("NQ", "ES"))
    nq = st.summary("NQ", ns(T0), declared=True)["trades"]
    assert nq["counts"] == {"buy": 1, "count": 2, "sell": 1}
    assert st.tapes["NQ"].trade_max_ts_s == T0 and st.counts["trade_ts_not_advanced"] == 1
    assert st.tapes["ES"].trades["count"] == 1 and st.counts["foreign_root"] == 1
    assert nq["continuity"] == "unproven"                       # never "continuous"


def test_a_print_with_no_aggressor_counts_as_a_trade_and_adds_no_buy_or_sell_volume():
    # a print with "side":"unknown" is a trade with side None. It counts as a trade and
    # under "unknown". It adds to neither aggressor volume, and the summary still sorts its counts.
    st, _ = feed(connecting(1, T0), frame(tick(T0, side="unknown", size=4), 1, ns(T0)),
                 frame(tick(T0 + 1, side="buy", size=2), 1, ns(T0 + 1)))
    nq = st.summary("NQ", ns(T0 + 1), declared=True)["trades"]
    assert nq["counts"] == {"buy": 1, "count": 2, "unknown": 1}
    assert nq["volume"] == {"buy": "2", "sell": "0"}


def test_a_real_subscription_feeds_the_state_and_its_overflow_is_lossy():
    sub = tf.Subscription("t3", maxlen=2)
    st = tss.FeedState(["NQ"], sub)
    for e in (connecting(1, T0), frame(book(T0), 1, ns(T0)), frame(tick(T0), 1, ns(T0))):
        sub._offer(e)
    st.pump()
    assert st.continuity("NQ") == "lossy" and st.loss_counts["NQ"]["consumer_dropped"] == 1


def test_only_the_feed_runtime_builds_a_feed_state():
    """The runtime (`dataservices/tickstream_runtime.py`) is the ONE
    builder (starting it is the operator's `tickstream_feed_roots`)."""
    skip = {".venv", ".git", "node_modules", ".claude", "web", "tests"}
    users = []
    for p in REPO.rglob("*.py"):
        if set(p.relative_to(REPO).parts) & skip or p.relative_to(REPO).as_posix() == "dataservices/tickstream_state.py":
            continue
        for node in ast.walk(ast.parse(p.read_text(encoding="utf-8"))):
            name = node.attr if isinstance(node, ast.Attribute) else getattr(node, "id", None)
            if name == "FeedState":
                users.append(p.relative_to(REPO).as_posix())
    # The runtime consumes the live feed; the T5 replay rebuilds one from a recording (history).
    assert set(users) == {"dataservices/tickstream_runtime.py", "dataservices/tickstream_recording.py"}
