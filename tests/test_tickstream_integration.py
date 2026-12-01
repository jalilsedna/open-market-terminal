"""The merged TickStream pieces chained end to end, network-free.

feed owner (fake transport, two connections) → `FeedState` and `FeedRecorder` subscribers →
replay equals the live state → the disconnect hole reconciled from a fake REST `/ticks` →
canonical records → T4 candles. It proves the pieces compose; it is no evidence about the vendor,
an open session or the display (an owner-approved run is, §6)."""
from __future__ import annotations

import json

from dataservices import tickstream_candles as tc
from dataservices import tickstream_feed as tf
from dataservices import tickstream_reconcile as rec
from dataservices import tickstream_recording as tr
from dataservices import tickstream_state as tss
from marketdata.recorder import GiB, Recorder
from providers.tickstream import canonical as tsc
from providers.tickstream import frames as tsf
from providers.tickstream import transport as tst

S = 1_000_000_000
US = 1_000_000
T = 1_793_212_800                      # 2026-10-28 20:00:00 UTC = 15:00 CT, inside the trading day


class Disk:
    def __call__(self, path):
        return type("U", (), {"total": 100 * GiB, "used": 10 * GiB, "free": 90 * GiB})()


def tick(ts):
    return json.dumps({"type": "tick", "symbol": "NQ", "price": 21000.5, "size": 1, "side": "buy",
                       "exch": "CME", "ts": ts})


class Transport:
    """Two connections: prints at T..T+1, a vendor close, then T+10..T+11; then stop."""

    NOT_CONFIGURED = tst.NOT_CONFIGURED

    def __init__(self):
        self.sessions = [[T, T + 1], [T + 10, T + 11]]

    def client_installed(self):
        return True

    def configured(self):
        return True

    def run_session(self, symbols, channels, *, on_message, on_tick, stop):
        if not self.sessions:
            stop.set()
            return tst.STOPPED
        for ts in self.sessions.pop(0):
            on_message(tick(ts), ts * S + 200_000_000)        # received 0.2 s after the stamp
        return "connection closed by the vendor"


class Backoff:
    def next_delay(self):
        return 0.0

    def reset(self):
        pass


def rest(symbol, start_s, *, limit):
    rows = [{"ts": t * US + 500, "price": 21000.25, "size": 1, "side": "sell"}
            for t in range(T + 1, T + 12)]
    return json.dumps({"ticks": [r for r in rows if r["ts"] >= start_s * US][:limit]})


def test_the_merged_tickstream_pieces_compose_end_to_end(tmp_path):
    owner = tf.FeedOwner(["NQ"], transport=Transport(), budget=tf.ConnectionBudget(),
                         clock_ns=lambda: T * S, backoff=Backoff(), wait=lambda d: False)
    state_sub, rec_sub = owner.subscribe("state"), owner.subscribe("recorder")
    frames_sub = owner.subscribe("records")
    owner.start()
    owner.thread.join(timeout=10)
    assert not owner.thread.is_alive() and owner.generation == 3     # two sessions, then stopped

    state = tss.FeedState(["NQ"], state_sub)
    state.pump()
    recorder = Recorder(tmp_path, tr.lineage(["NQ"], "run1"), disk_usage=Disk()).open()
    fr = tr.FeedRecorder(recorder, rec_sub)
    fr.pump()
    fr.close()

    # replay rebuilds the live state from the recording
    replay = tr.replay_feed(recorder.feed_dir, ["NQ"], run_id="run1")
    assert replay["ok"] and replay["ended_by"] == "stop" and replay["digest"] == fr.status()["digest"]
    hole = [w for w in state.losses["NQ"] if w["to_ts_s"] is not None]
    assert [(w["kind"], w["from_ts_s"], w["to_ts_s"]) for w in hole] == [("disconnect", T + 1, T + 10)]
    assert [dict(w) for w in hole] == [w for w in replay["roots"]["NQ"]["losses"]
                                       if w["to_ts_s"] is not None]

    # the hole is reconciled from REST, inside the retry policy
    (res,) = rec.reconcile_closed_windows(state, "NQ", fetch=rest, now_ns=(T + 60) * S)
    assert res["status"] == "reconciled" and state.continuity("NQ") == "lossy"

    # canonical records: identity declared, observed by receipt
    epochs = [tsc.ContractEpoch("NQ", "NQZ6", T - 86_400, observed_at_s=T + 1)]
    live = []
    for e in frames_sub.drain():
        if e["event"] == "frame":
            r = tsc.trade(e["parsed"], epochs=epochs, received_at_ns=e["recv_ns"],
                          connection_generation=e["generation"])
            if r is not None:
                live.append(r)
    assert len(live) == 4
    page = tsf.parse_ticks_page({"ticks": json.loads(rest("NQ", T + 1, limit=100))["ticks"]})
    rest_records = tsc.tick_row_trades({**page, "rows": res["rows"]}, root="NQ", epochs=epochs,
                                       received_at_ns=(T + 60) * S)

    # T4: the live tape never closes a candle, even with the hole reconciled
    built = tc.build_live_candles("NQ", live, "1m", now_s=T + 3600, loss_windows=state.losses["NQ"],
                                  reconciliations=[{**res, "records": rest_records}])
    # only the still-open closes: the second session's end and the third connection, which stops
    assert built["losses"] == [(T + 11, None), (T + 11, None)]
    assert tc.usable_candles(built) == []
    # a REST-proven span closes the windows inside it; prints after the identity's last
    # observation are counted unconfirmed, so nothing is usable until /symbols is re-read
    span = tc.build_rest_span_candles("NQ", {**res, "records": rest_records}, "1m", now_s=T + 3600)
    entry = span["candles"][0]
    assert entry["candle"].contract == "NQZ6"
    # REST rows T+1 .. T+10, one per second, one 1m window: only the T+1 row is covered by the
    # declaration observed at T+1
    assert entry["candle"].trades == 10 and entry["quality"]["declaration_not_reconfirmed"] == 9
    assert entry["usable"] is False

