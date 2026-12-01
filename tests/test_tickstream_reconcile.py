"""Loss windows bounded in vendor seconds, and their reconciliation from REST `/ticks`.

Network-free: `fetch` is a fake vendor (`Vendor`) answering the documented `/ticks` contract —
`start` whole seconds, `limit`, ascending rows with µs `ts`, no cursor.
"""
from __future__ import annotations

import ast
import json
from pathlib import Path

from dataservices import tickstream_reconcile as rec
from dataservices import tickstream_state as tss
from providers.tickstream import frames as tsf
from providers.tickstream.transport import TransportError

REPO = Path(__file__).resolve().parents[1]
S = 1_000_000_000
US = 1_000_000
T0 = 1_760_700_000


def ns(sec: float) -> int:
    return int(round(sec * S))


def tick(ts, symbol="NQ"):
    return json.dumps({"type": "tick", "symbol": symbol, "price": 21000.5, "size": 2,
                       "side": "buy", "exch": "CME", "ts": ts})


def connecting(gen, at):
    return {"event": "connecting", "generation": gen, "recv_ns": ns(at)}


def disconnected(gen, at):
    return {"event": "disconnected", "generation": gen, "recv_ns": ns(at), "reason": "closed"}


def frame(raw, gen, at):
    return {"event": "frame", "generation": gen, "recv_ns": ns(at), "raw": raw,
            "parsed": tsf.parse_ws_frame(raw, now_s=at)}


class Queue:
    def __init__(self):
        self.events, self.dropped = [], 0

    def drain(self, limit=None):
        out, self.events = self.events, []
        return out


def feed(*events, roots=("NQ",)):
    q = Queue()
    st = tss.FeedState(list(roots), q)
    q.events = list(events)
    st.pump()
    return st, q


class Vendor:
    """`/ticks` over a fixed tape: rows at or after `start`, first `limit`, ascending."""

    def __init__(self, ts_us, **overrides):
        self.rows = [{"ts": t, "price": 21000.25, "size": 1, "side": "sell"} for t in ts_us]
        self.overrides = overrides
        self.calls = []

    def __call__(self, symbol, start_s, *, limit):
        self.calls.append((symbol, start_s, limit))
        page = [r for r in self.rows
                if not isinstance(r["ts"], int) or r["ts"] >= start_s * US][:limit]
        return json.dumps({"ticks": page, **self.overrides})


# --- windows are bounded in vendor seconds ---------------------------------------------------- #

def test_a_disconnect_window_runs_from_the_last_print_before_to_the_first_after():
    st, q = feed(connecting(1, T0), frame(tick(T0), 1, T0), frame(tick(T0 + 3), 1, T0 + 3),
                 disconnected(1, T0 + 4), connecting(2, T0 + 9))
    (w,) = st.losses["NQ"]
    assert (w["kind"], w["from_ts_s"]) == ("disconnect", T0 + 3)
    assert w["to_ts_s"] is None and w["reconcilable"] is True and w["reconciliation"] is None
    assert st.reconcilable_windows("NQ") == []                        # still open: no print after
    q.events = [frame(tick(T0 + 10), 2, T0 + 10)]
    st.pump()
    assert w["to_ts_s"] == T0 + 10 and st.reconcilable_windows("NQ") == [w]


def test_a_silence_window_is_closed_by_the_print_that_ends_it():
    st, _ = feed(connecting(1, T0), frame(tick(T0), 1, T0), frame(tick(T0 + 50), 1, T0 + 50))
    (w,) = st.losses["NQ"]
    assert (w["kind"], w["from_ts_s"], w["to_ts_s"]) == ("silence", T0, T0 + 50)


def test_a_consumer_drop_is_bounded_from_the_tape_before_the_drain():
    st, q = feed(connecting(1, T0), frame(tick(T0), 1, T0))
    q.events, q.dropped = [frame(tick(T0 + 5), 1, T0 + 5)], 2
    st.pump()
    (w,) = st.losses["NQ"]
    assert (w["kind"], w["from_ts_s"], w["to_ts_s"]) == ("consumer_dropped", T0, None)
    q.events = [frame(tick(T0 + 6), 1, T0 + 6)]
    st.pump()
    assert w["to_ts_s"] == T0 + 6 and w["reconcilable"]


def test_a_warning_an_upstream_change_a_roll_or_no_earlier_print_is_never_reconcilable():
    upstream = json.dumps({"type": "feed"})
    st, q = feed(connecting(1, T0), frame(tick(T0), 1, T0),
                 frame(json.dumps({"type": "warning"}), 1, T0 + 1), frame(upstream, 1, T0 + 2),
                 roots=("NQ", "ES"))
    st.note_roll("NQ", ns(T0 + 3), "declared front contract changed")
    q.events = [frame(tick(T0 + 4), 1, T0 + 4), frame(tick(T0 + 4, symbol="ES"), 1, T0 + 4)]
    st.pump()
    kinds = {w["kind"]: w["reconcilable"] for w in st.losses["NQ"]}
    assert kinds == {"vendor_warning": False, "upstream_feed_changed": False, "roll": False}
    assert all(w["to_ts_s"] == T0 + 4 for w in st.losses["NQ"])      # closed, still not reconcilable
    assert st.reconcilable_windows("NQ") == []
    assert all(w["from_ts_s"] is None and not w["reconcilable"] for w in st.losses["ES"])
    assert st.reconcilable_windows("ES") == []


def test_an_out_of_order_print_before_the_window_start_does_not_close_it():
    st, q = feed(connecting(1, T0), frame(tick(T0 + 3), 1, T0 + 3), disconnected(1, T0 + 4),
                 connecting(2, T0 + 5), frame(tick(T0 + 1), 2, T0 + 5))
    assert st.losses["NQ"][0]["to_ts_s"] is None


# --- reconciliation ---------------------------------------------------------------------------- #

def test_paging_drops_the_repeated_boundary_second_and_keeps_only_the_window():
    tape = [(T0 + s) * US + k for s in range(0, 8) for k in (0, 500_000)]   # 2 prints a second
    vendor = Vendor(tape)
    r = rec.reconcile_window("NQ", T0 + 2, T0 + 4, fetch=vendor, limit=3)
    assert r["status"] == "reconciled", r["reason"]
    assert [row["ts_us"] for row in r["rows"]] == [t for t in tape if (T0 + 2) * US <= t < (T0 + 5) * US]
    assert [c[1] for c in vendor.calls] == [T0 + 2, T0 + 3, T0 + 4]   # restart at the newest second
    assert r["pages"] == 3 and r["rejected"] == 0


def test_a_duplicate_print_inside_a_second_is_kept_not_deduplicated():
    tape = [T0 * US, T0 * US, (T0 + 1) * US, (T0 + 2) * US]
    r = rec.reconcile_window("NQ", T0, T0 + 1, fetch=Vendor(tape), limit=10)
    assert r["status"] == "reconciled" and len(r["rows"]) == 3


def test_no_print_past_the_window_end_yet_is_incomplete_not_reconciled():
    r = rec.reconcile_window("NQ", T0, T0 + 5, fetch=Vendor([T0 * US, (T0 + 5) * US]), limit=10)
    assert r["status"] == "incomplete" and "no print past the window end" in r["reason"]
    assert len(r["rows"]) == 2                                          # what was read, labelled


def test_a_full_page_then_a_short_one_without_the_window_end_is_incomplete():
    vendor = Vendor([(T0 + s) * US for s in range(5)])
    r = rec.reconcile_window("NQ", T0, T0 + 9, fetch=vendor, limit=3)
    # pages start at T0, T0+2 (full, restarted at the newest second), T0+4 (short)
    assert r["status"] == "incomplete" and r["pages"] == 3 and len(r["rows"]) == 5


def test_rest_without_a_print_in_a_bound_second_the_live_tape_printed_in_is_not_whole():
    gap_at_start = [(T0 + s) * US for s in (1, 2, 3)]                  # nothing in second T0
    r = rec.reconcile_window("NQ", T0, T0 + 2, fetch=Vendor(gap_at_start))
    assert r["status"] == "incomplete" and "bound second" in r["reason"]
    past_end_only = [(T0 + 9) * US]
    assert rec.reconcile_window("NQ", T0, T0 + 2, fetch=Vendor(past_end_only))["status"] == "incomplete"


def test_a_page_full_of_one_second_is_a_stall_not_progress():
    tape = [T0 * US + k for k in range(5)] + [(T0 + 1) * US]
    r = rec.reconcile_window("NQ", T0, T0, fetch=Vendor(tape), limit=3)
    assert r["status"] == "incomplete" and "added no new print" in r["reason"]


def test_the_page_cap_ends_a_window_as_incomplete():
    tape = [(T0 + s) * US for s in range(100)]
    r = rec.reconcile_window("NQ", T0, T0 + 90, fetch=Vendor(tape), limit=2, max_pages=3)
    assert r["status"] == "incomplete" and r["pages"] == 3 and "page cap" in r["reason"]


def test_a_clamped_out_of_order_or_unreadable_page_fails_closed():
    ok = [(T0 + s) * US for s in range(4)]
    assert rec.reconcile_window("NQ", T0, T0 + 1, fetch=Vendor(ok, history_clamped=True))["reason"] == (
        "the vendor clamped the history window")
    backwards = Vendor(ok)
    backwards.rows.reverse()
    assert "out of ascending order" in rec.reconcile_window("NQ", T0, T0 + 1, fetch=backwards)["reason"]
    in_second = Vendor([T0 * US + 900, T0 * US + 200, (T0 + 1) * US, (T0 + 2) * US])
    assert rec.reconcile_window("NQ", T0, T0 + 1, fetch=in_second)["reason"] == (
        "a /ticks page was out of ascending order")             # #1801 does not relax reconciliation
    bad = Vendor(ok)
    bad.rows.insert(1, {"ts": "yesterday", "price": 1, "size": 1, "side": "buy"})
    r = rec.reconcile_window("NQ", T0, T0 + 1, fetch=bad)
    assert r["status"] == "incomplete" and r["rejected"] == 1
    for body in ("<html>", json.dumps({"error": "nope"})):
        r = rec.reconcile_window("NQ", T0, T0 + 1, fetch=lambda *a, body=body, **k: body)
        assert r["status"] == "incomplete" and r["rows"] == []


def test_a_failed_read_keeps_a_fixed_reason_and_never_the_exception_text():
    def refused(*a, **k):
        raise TransportError("ticks read refused (HTTP 401)", status=401)

    def broken(*a, **k):
        raise OSError("https://api.example/v1/ticks?key=SECRET timed out")

    assert rec.reconcile_window("NQ", T0, T0, fetch=refused)["reason"] == "ticks read refused (HTTP 401)"
    r = rec.reconcile_window("NQ", T0, T0, fetch=broken)
    assert r["reason"] == "ticks read failed (OSError)" and "SECRET" not in json.dumps(r, default=str)


def test_bounds_that_are_not_whole_seconds_in_order_are_refused_before_any_read():
    vendor = Vendor([T0 * US])
    for a, b in ((T0 + 1, T0), (None, T0), (T0, 1.5), (True, T0)):
        assert rec.reconcile_window("NQ", a, b, fetch=vendor)["status"] == "not_reconcilable"
    assert vendor.calls == []


def test_closed_windows_are_reconciled_once_and_the_tape_stays_lossy():
    st, q = feed(connecting(1, T0), frame(tick(T0), 1, T0), disconnected(1, T0 + 1),
                 connecting(2, T0 + 2), frame(tick(T0 + 3), 2, T0 + 3))
    vendor = Vendor([(T0 + s) * US for s in range(6)])
    (res,) = rec.reconcile_closed_windows(st, "NQ", fetch=vendor, limit=100)
    assert res["status"] == "reconciled" and len(res["rows"]) == 4
    recent = st.summary("NQ", ns(T0 + 3), declared=True)["loss_signals"]["recent"]
    assert recent[0]["reconciliation"] == {"status": "reconciled", "reason": res["reason"], "rows": 4,
                                           "attempts": 1, "exhausted": False,
                                           "next_attempt_ns": None}
    assert st.continuity("NQ") == "lossy"                              # recorded, not promoted
    assert rec.reconcile_closed_windows(st, "NQ", fetch=vendor) == [] and len(vendor.calls) == 1


def test_an_incomplete_window_is_offered_again_until_it_reconciles():
    st, _ = feed(connecting(1, T0), frame(tick(T0), 1, T0), disconnected(1, T0 + 1),
                 connecting(2, T0 + 2), frame(tick(T0 + 3), 2, T0 + 3))
    early = Vendor([(T0 + s) * US for s in range(4)])                  # nothing past T0+3 yet
    (first,) = rec.reconcile_closed_windows(st, "NQ", fetch=early)
    assert first["status"] == "incomplete"
    (w,) = st.reconcilable_windows("NQ")
    assert w["reconciliation"]["attempts"] == 1
    (second,) = rec.reconcile_closed_windows(st, "NQ", fetch=Vendor([(T0 + s) * US for s in range(6)]))
    assert second["status"] == "reconciled"
    assert w["reconciliation"]["status"] == "reconciled" and w["reconciliation"]["attempts"] == 2
    assert st.reconcilable_windows("NQ") == []


def test_nothing_in_the_app_reconciles():
    """Reading REST `/ticks` from the app is activation: nothing outside tests
    and the module itself names the reconciler."""
    skip = {".venv", ".git", "node_modules", ".claude", "web", "tests"}
    users = []
    for p in REPO.rglob("*.py"):
        if set(p.relative_to(REPO).parts) & skip or p.name == "tickstream_reconcile.py":
            continue
        for node in ast.walk(ast.parse(p.read_text(encoding="utf-8"))):
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                names = [a.name for a in node.names] + [getattr(node, "module", None) or ""]
                if any("tickstream_reconcile" in n for n in names):
                    users.append(p.relative_to(REPO).as_posix())
            name = node.attr if isinstance(node, ast.Attribute) else getattr(node, "id", None)
            if name in ("reconcile_window", "reconcile_closed_windows"):
                users.append(p.relative_to(REPO).as_posix())
    assert users == []


def test_an_incomplete_window_is_retried_on_a_widening_schedule_and_then_exhausted():
    """#1742 review: retries are spaced and capped — bounded, and visible when they run out."""
    st, _ = feed(connecting(1, T0), frame(tick(T0), 1, T0), disconnected(1, T0 + 1),
                 connecting(2, T0 + 2), frame(tick(T0 + 3), 2, T0 + 3))
    early = Vendor([(T0 + s) * US for s in range(4)])                  # never a print past T0+3
    now = (T0 + 10) * S
    calls = 0
    for attempt in range(1, tss.RECONCILE_MAX_ATTEMPTS + 1):
        (res,) = rec.reconcile_closed_windows(st, "NQ", fetch=early, now_ns=now)
        calls += 1
        assert res["status"] == "incomplete"
        (w,) = st.losses["NQ"]
        wait = tss.RECONCILE_RETRY_BASE_S * 2 ** (attempt - 1) * S
        assert w["reconciliation"]["next_attempt_ns"] == now + wait
        assert w["reconciliation"]["exhausted"] is (attempt >= tss.RECONCILE_MAX_ATTEMPTS)
        assert rec.reconcile_closed_windows(st, "NQ", fetch=early, now_ns=now + wait - 1) == []
        now += wait
    assert calls == tss.RECONCILE_MAX_ATTEMPTS and w["reconciliation"]["exhausted"] is True
    assert st.reconcilable_windows("NQ", now + 10**15) == [] and st.continuity("NQ") == "lossy"


def test_a_reconciled_window_is_never_exhausted_or_rescheduled():
    st, _ = feed(connecting(1, T0), frame(tick(T0), 1, T0), disconnected(1, T0 + 1),
                 connecting(2, T0 + 2), frame(tick(T0 + 3), 2, T0 + 3))
    (res,) = rec.reconcile_closed_windows(st, "NQ", fetch=Vendor([(T0 + s) * US for s in range(6)]),
                                          now_ns=(T0 + 10) * S)
    (w,) = st.losses["NQ"]
    assert res["status"] == "reconciled"
    assert (w["reconciliation"]["exhausted"], w["reconciliation"]["next_attempt_ns"]) == (False, None)


def test_without_a_clock_the_cap_still_holds_and_nothing_is_scheduled():
    st, _ = feed(connecting(1, T0), frame(tick(T0), 1, T0), disconnected(1, T0 + 1),
                 connecting(2, T0 + 2), frame(tick(T0 + 3), 2, T0 + 3))
    early = Vendor([(T0 + s) * US for s in range(4)])
    for _ in range(tss.RECONCILE_MAX_ATTEMPTS):
        (res,) = rec.reconcile_closed_windows(st, "NQ", fetch=early)
        assert res["status"] == "incomplete"
        assert st.losses["NQ"][0]["reconciliation"]["next_attempt_ns"] is None
    assert st.losses["NQ"][0]["reconciliation"]["exhausted"] is True
    assert rec.reconcile_closed_windows(st, "NQ", fetch=early) == []
    assert len(early.calls) == tss.RECONCILE_MAX_ATTEMPTS
