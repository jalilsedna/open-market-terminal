"""Tests for the in-process background-job registry (services/jobs.py) — no network.

The registry backs the web "System Progress" area. These pin the behaviour the UI relies
on: a runner advances progress and reaches `done`; a raising runner degrades to `error`
(never crashes); single-flight collapses a duplicate start; and a finished job's summary
persists to kv so it survives a redeploy (empty memory → still listed).
"""
from __future__ import annotations

import threading
import time

import pytest

from services import jobs


@pytest.fixture
def clean_registry(monkeypatch):
    """Isolate the module-level registry + back kv with an in-memory dict per test."""
    store: dict = {}
    monkeypatch.setattr(jobs, "kv_get", lambda k, default=None: store.get(k, default))
    monkeypatch.setattr(jobs, "kv_set", lambda k, v: store.__setitem__(k, v))
    with jobs._LOCK:
        jobs._JOBS.clear()
    yield store
    with jobs._LOCK:
        jobs._JOBS.clear()


def _wait_terminal(job_id, timeout=3.0, *, owner=jobs.LOCAL_DATA_OWNER):
    """Poll until the job reaches a terminal state (or time out)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        job = jobs.get(job_id, owner=owner)
        if job and job["state"] in ("done", "error"):
            return job
        time.sleep(0.01)
    return jobs.get(job_id, owner=owner)


def test_runner_runs_reports_progress_and_finishes(clean_registry):
    seen = []

    def runner(progress):
        progress(0, "starting", total=2)
        progress(1, "halfway")
        progress(2, "wrapping up")
        seen.append("ran")
        return {"answer": 42}

    started = jobs.start("demo", "Demo job", runner, total=2)
    assert started["state"] in ("queued", "running")
    job = _wait_terminal(started["id"])
    assert seen == ["ran"]
    assert job["state"] == "done"
    assert job["result"] == {"answer": 42}
    assert job["current"] == job["total"] == 2       # done snaps current→total
    assert job["finished_at"]


def test_raising_runner_degrades_to_error(clean_registry):
    def runner(progress):
        raise RuntimeError("boom")

    started = jobs.start("demo", "Bad job", runner)
    job = _wait_terminal(started["id"])
    assert job["state"] == "error"
    # A fixed, internals-free reason — never the exception text (CLAUDE.md § Error handling).
    assert job["error"] == "provider unavailable"
    assert job["finished_at"]


def test_single_flight_returns_running_job(clean_registry):
    release = {"go": False}

    def runner(progress):
        while not release["go"]:
            time.sleep(0.005)
        return "ok"

    first = jobs.start("sweep", "Sweep A", runner)
    second = jobs.start("sweep", "Sweep B", runner)   # same kind, still running
    assert second["id"] == first["id"]
    assert second.get("already_running") is True
    release["go"] = True
    job = _wait_terminal(first["id"])
    assert job["state"] == "done"


def test_finished_job_persists_across_empty_memory(clean_registry):
    def runner(progress):
        return {"ok": True}

    started = jobs.start("demo", "Persist me", runner)
    done = _wait_terminal(started["id"])
    assert done["state"] == "done"

    # Simulate a redeploy: in-memory registry is wiped, kv survives.
    with jobs._LOCK:
        jobs._JOBS.clear()
    listed = jobs.list_jobs()
    assert any(j["id"] == started["id"] and j["state"] == "done" for j in listed)
    # get() also falls back to the persisted history.
    assert jobs.get(started["id"])["result"] == {"ok": True}


def test_list_orders_running_before_finished(clean_registry):
    def quick(progress):
        return "done"

    done = jobs.start("q", "Quick", quick)
    _wait_terminal(done["id"])

    release = {"go": False}

    def slow(progress):
        while not release["go"]:
            time.sleep(0.005)
        return "ok"

    running = jobs.start("s", "Slow", slow)
    listed = jobs.list_jobs()
    assert listed[0]["id"] == running["id"]           # running floats to the top
    release["go"] = True
    _wait_terminal(running["id"])


def test_jobs_are_owner_scoped_and_single_flight_is_per_owner(clean_registry):
    release = {"go": False}

    def slow(progress):
        while not release["go"]:
            time.sleep(0.005)
        return "ok"

    alice = jobs.start("master:AAPL", "Alice", slow, owner="alice")
    duplicate = jobs.start("master:AAPL", "Alice duplicate", slow, owner="alice")
    bob = jobs.start("master:AAPL", "Bob", slow, owner="bob")

    assert duplicate["id"] == alice["id"]
    assert duplicate["already_running"] is True
    assert bob["id"] != alice["id"]
    assert jobs.get(alice["id"], owner="bob") is None
    assert [job["id"] for job in jobs.list_jobs(owner="alice")] == [alice["id"]]
    assert [job["id"] for job in jobs.list_jobs(owner="bob")] == [bob["id"]]

    release["go"] = True
    assert _wait_terminal(alice["id"], owner="alice")["state"] == "done"
    assert _wait_terminal(bob["id"], owner="bob")["state"] == "done"


def test_simultaneous_duplicate_launches_are_atomic(clean_registry):
    launch = threading.Barrier(3)
    release = threading.Event()
    results: list[dict] = []

    def runner(progress):
        release.wait(1.0)
        return "ok"

    def start_one():
        launch.wait()
        results.append(jobs.start("master:AAPL", "Master", runner, owner="alice"))

    threads = [threading.Thread(target=start_one) for _ in range(2)]
    for thread in threads:
        thread.start()
    launch.wait()
    for thread in threads:
        thread.join(0.5)

    assert len(results) == 2
    assert results[0]["id"] == results[1]["id"]
    assert sum(bool(result.get("already_running")) for result in results) == 1
    release.set()
    assert _wait_terminal(results[0]["id"], owner="alice")["state"] == "done"


def test_large_personal_result_is_not_persisted(clean_registry):
    started = jobs.start(
        "master:AAPL",
        "Master",
        lambda progress: {"private": "large result"},
        owner="alice",
        persist_result=False,
    )
    done = _wait_terminal(started["id"], owner="alice")
    assert done["result"] == {"private": "large result"}
    assert jobs.list_jobs(owner="alice")[0]["result"] is None

    with jobs._LOCK:
        jobs._JOBS.clear()
    restored = jobs.get(started["id"], owner="alice")
    assert restored is not None
    assert restored["result"] is None
    assert restored["persist_result"] is False
