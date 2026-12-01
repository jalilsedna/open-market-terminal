"""A tiny owner-scoped in-process background-job registry.

Long operator diagnostics and heavy single-symbol research should not hold an HTTP
request open. This module runs them on daemon threads and exposes owner-scoped,
JSON-serialisable progress/results for web polling.

Design notes / guardrails:
  * **Transport only.** Jobs do not contain signal math. A runner calls the same
    owner-aware service used by other surfaces; moving work here must never change
    a verdict, permission boundary, or execution guardrail.
  * **Tenant-safe.** Memory, history, lookup, pruning, and single-flight are scoped
    by owner. Large personal results may be memory-only.
  * **In-process + single-process.** The app runs as one process, so a module-level
    dict guarded by one `threading.Lock` is enough. Live progress lives only in memory
    (a redeploy kills the thread anyway).
  * **Finished summaries persist.** On terminal state we mirror a compact summary to the
    volume-backed `kv` table (`jobs:history`), so the UI still shows the *last* result
    after a redeploy — without keeping the (dead) in-flight rows around.
  * **Single-flight per kind.** Re-running a job kind while one is in flight returns the
    running job instead of spawning a duplicate (the sweep is expensive; don't stack it).
  * **Admission can be CLOSED for a deployment.** `services/deployment.py` holds a *barrier*
    while the box is being replaced, so no new job is admitted into a process that is about to
    be killed. The barrier lives in the volume-backed `kv` table, and it is read and written
    under the SAME `_LOCK` that admits a job — which is the whole point: a router-level
    pre-check can be overtaken between the check and the insert, and an admission that races a
    drain is exactly the ghost this exists to prevent. See `admission_txn`.
"""

from __future__ import annotations

import contextlib
import logging
import threading
import uuid
from collections import OrderedDict
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from typing import Any

from app.db import LOCAL_DATA_OWNER, kv_get, kv_set
from services import degrade

log = logging.getLogger(__name__)

# ── in-memory registry ────────────────────────────────────────────────────────
_LOCK = threading.Lock()
_JOBS: OrderedDict[str, dict] = OrderedDict()   # id → job dict (JSON-serialisable)
_MAX_MEMORY = 20                                  # bounded per owner
_MAX_HISTORY = 20                                 # bounded kv mirror per owner
_HISTORY_KEY = "jobs:history"

# terminal (finished) states — used for pruning + persistence
_TERMINAL = ("done", "error")

#: The kv row that carries the deployment barrier across a container replacement. Its PRESENCE
#: is what closes admission — absent row = admission open. Read under `_LOCK` on every admission
#: decision rather than cached in a module global, so a process that boots into an unresolved
#: deployment starts CLOSED without any lazy-load state machine to get wrong.
ADMISSION_KEY = "deployment:barrier"

#: Monotonic deployment counter. A SEPARATE row from the barrier so a released deployment's
#: number can never be handed out again — a repeated generation would let a stale deploy.sh
#: mistake a NEW barrier for its own and release someone else's.
_GENERATION_KEY = "deployment:generation"

#: The message a refused submission carries. One string, so every surface says the same thing.
ADMISSION_REFUSED = (
    "the terminal is not accepting new background work right now — a deployment is in "
    "progress. Existing jobs keep running and stay pollable; try again in a few minutes."
)

#: States that occupy a slot in the drain. A QUEUED reservation counts even though its thread has
#: not started: `start()` inserts under `_LOCK` and launches the thread afterwards, so a drain
#: that only counted "running" would report ready with work about to begin.
_ACTIVE = ("queued", "running")


class AdmissionClosed(RuntimeError):
    """Raised by `start()` when a deployment barrier is held.

    Deliberately an exception rather than a sentinel return: `start()` has eight call sites and
    a sentinel is a value each of them can forget to check, which would hand a caller a job dict
    with no id and produce the false-202 this is meant to rule out. An exception cannot be
    ignored, and `app/main.py` maps it to one HTTP 503 for every caller — including callers that
    do not exist yet.
    """


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


def _history_key(owner: str) -> str:
    return f"{_HISTORY_KEY}:{owner}"


def _prune_locked(owner: str) -> None:
    """Keep at most `_MAX_MEMORY` terminal jobs per owner. Running jobs are never
    pruned, and one tenant cannot evict another tenant's recent results."""
    owned_terminal = [
        jid
        for jid, job in _JOBS.items()
        if job.get("owner") == owner and job["state"] in _TERMINAL
    ]
    while len(owned_terminal) > _MAX_MEMORY:
        del _JOBS[owned_terminal.pop(0)]


def _persist_locked(job: dict) -> None:
    """Mirror a finished job's compact summary to kv so it survives a redeploy.
    Caller holds `_LOCK` (kv is its own sqlite txn; the lock just serialises our RMW)."""
    summary = {k: job.get(k) for k in
               ("id", "owner", "kind", "label", "state", "current", "total", "message",
                "started_at", "finished_at", "error", "persist_result")}
    summary["result"] = job.get("result") if job.get("persist_result", True) else None
    key = _history_key(job["owner"])
    hist = kv_get(key, []) or []
    hist = [h for h in hist if h.get("id") != job["id"]]   # de-dupe by id
    hist.insert(0, summary)
    kv_set(key, hist[:_MAX_HISTORY])


def _running_of_kind_locked(kind: str, owner: str) -> dict | None:
    for job in _JOBS.values():
        if (
            job["owner"] == owner
            and job["kind"] == kind
            and job["state"] in _ACTIVE
        ):
            return dict(job)
    return None


def running_of_kind(kind: str, *, owner: str = LOCAL_DATA_OWNER) -> dict | None:
    """The owner's in-flight job of this kind, if any (single-flight guard)."""
    with _LOCK:
        return _running_of_kind_locked(kind, owner)


def get(job_id: str, *, owner: str = LOCAL_DATA_OWNER) -> dict | None:
    """One owner-scoped job snapshot (memory first, then persisted history)."""
    with _LOCK:
        job = _JOBS.get(job_id)
        if job is not None and job.get("owner") == owner:
            return dict(job)
    for h in (kv_get(_history_key(owner), []) or []):
        if h.get("id") == job_id:
            return dict(h)
    return None


def list_jobs(*, owner: str = LOCAL_DATA_OWNER) -> list[dict]:
    """The owner's known jobs, newest first, with no cross-tenant visibility.

    Memory-only heavy results are omitted from the collection response; clients poll
    `get(id)` for one full result instead of repeatedly downloading every analysis.
    """
    with _LOCK:
        mem = []
        for job in _JOBS.values():
            if job.get("owner") != owner:
                continue
            snapshot = dict(job)
            if not snapshot.get("persist_result", True):
                snapshot["result"] = None
            mem.append(snapshot)
    seen = {j["id"] for j in mem}
    hist = [
        dict(h)
        for h in (kv_get(_history_key(owner), []) or [])
        if h.get("id") not in seen
    ]
    allj = mem + hist
    # running first, then by started_at desc
    allj.sort(key=lambda j: (j.get("state") not in ("queued", "running"),
                             j.get("started_at") or ""), reverse=False)
    running = [j for j in allj if j.get("state") in ("queued", "running")]
    rest = sorted((j for j in allj if j.get("state") not in ("queued", "running")),
                  key=lambda j: j.get("started_at") or "", reverse=True)
    return running + rest


# ── deployment admission barrier ──────────────────────────────────────────────
#
# 🔑 **THE BARRIER AND THE ADMISSION SHARE ONE LOCK, AND THAT IS THE WHOLE DESIGN.** A router can
# ask "is a deployment running?" and be told no, then be descheduled for a second while a drain
# opens, and insert a reservation into a process that is already being replaced. Every check that
# lives outside `_LOCK` has that window. So the *authoritative* admission decision is made inside
# the same critical section that inserts the job, and a deployment closes the barrier inside that
# same section before it counts anything. The router-level pre-checks that exist elsewhere are a
# COST optimisation (refuse before charging a quota), never the guarantee.


def _barrier_locked() -> dict | None:
    """The held deployment barrier, or None when admission is open. Caller holds `_LOCK`.

    Read from `kv` every time rather than cached: the row is the only thing that survives a
    container replacement, and a process that boots while a deployment is unresolved must start
    CLOSED. A module-level cache would make that depend on remembering to initialise it.
    """
    rec = kv_get(ADMISSION_KEY, None)
    return rec if isinstance(rec, dict) and rec else None


def _active_count_locked() -> int:
    """Queued + running jobs across EVERY owner. Caller holds `_LOCK`.

    Deliberately not owner-scoped, and deliberately a COUNT: a deployment has to know whether
    anyone's work is in flight, and nothing about whose work it is may leave this function.
    """
    return sum(1 for job in _JOBS.values() if job.get("state") in _ACTIVE)


class AdmissionView:
    """The only handle a deployment gets on the registry, valid inside `admission_txn` only.

    It exposes an aggregate count and the barrier row — never a job, an owner, an id, a label or
    a result. `services/deployment.py` is an operator control over a SHARED resource; giving it a
    view of tenant jobs would turn a maintenance switch into a cross-tenant read.
    """

    __slots__ = ()

    @property
    def barrier(self) -> dict | None:
        """The currently held barrier record, or None."""
        return _barrier_locked()

    def active_count(self) -> int:
        """Queued + running jobs across all owners, as a bare integer."""
        return _active_count_locked()

    def set_barrier(self, record: dict) -> None:
        """Persist (or replace) the barrier. Admission is closed from this instant."""
        kv_set(ADMISSION_KEY, record)

    def clear_barrier(self) -> None:
        """Release the barrier. Admission is open from this instant."""
        kv_set(ADMISSION_KEY, None)

    def next_generation(self) -> int:
        """Allocate a monotonic deployment generation. Never reused, even after a release."""
        current = kv_get(_GENERATION_KEY, 0)
        nxt = (current if isinstance(current, int) else 0) + 1
        kv_set(_GENERATION_KEY, nxt)
        return nxt



@contextlib.contextmanager
def admission_txn() -> Iterator[AdmissionView]:
    """Hold the registry lock so a barrier change and a job admission cannot interleave.

    **Idempotency / locking / persistence / refusal, in one place:**

      * *Locking* — the caller runs inside `_LOCK`. It must not call any other function in this
        module from inside the block (`_LOCK` is a plain `threading.Lock`, not reentrant); the
        yielded `AdmissionView` is the complete surface.
      * *Persistence* — the barrier is a `kv` row on the mounted volume, so it outlives the
        process. `set_barrier` closes admission for THIS process the moment it returns, because
        `start()` reads the row under this same lock.
      * *Refusal* — while the row exists, `start()` raises `AdmissionClosed` for every caller.
      * *Idempotency* — this helper does not interpret the record; `services/deployment.py` owns
        the fencing token and decides what a repeat means. It only guarantees that whatever that
        module decides, it decides atomically with respect to admission.
    """
    with _LOCK:
        yield AdmissionView()


def admission_closed() -> bool:
    """Is a deployment barrier held right now?

    ⚠️ **A PRE-CHECK, NOT THE GUARANTEE.** By the time a caller acts on this answer it may be
    stale. Routers use it to refuse *before* charging a quota; the binding decision is the one
    `start()` makes under `_LOCK`.
    """
    with _LOCK:
        return _barrier_locked() is not None


def _set_locked(job_id: str, **fields: Any) -> None:
    job = _JOBS.get(job_id)
    if job is None:
        return
    job.update(fields)
    job["updated_at"] = _now()


def start(kind: str, label: str,
          runner: Callable[[Callable[..., None]], Any],
          *, total: int | None = None, single_flight: bool = True,
          owner: str = LOCAL_DATA_OWNER, persist_result: bool = True) -> dict:
    """Start `runner` on a daemon thread and return the initial job snapshot.

    `runner(progress)` is called with a `progress(current, message=None, total=None)`
    callback it should invoke as it advances; whatever it returns becomes the job's
    `result` summary. An exception marks the job `error` with `degrade.reason(exc)` — a fixed,
    internals-free note; the detail goes to the log — and a job never crashes the app.

    Single-flight is scoped to `(owner, kind)`, so duplicate clicks collapse without
    one account blocking another. Large/personal results can set `persist_result=False`;
    they remain pollable in memory but are omitted from the restart history.

    **Raises `AdmissionClosed`** when a deployment barrier is held — checked inside `_LOCK`,
    so it cannot be overtaken by a drain that opens a microsecond after a router's pre-check.
    A caller that has already charged a quota must settle it back (`app.quota.UNSTARTED`)
    before letting the refusal out; `app/main.py` turns the exception into one HTTP 503.
    """
    job_id = uuid.uuid4().hex[:12]
    job: dict = {
        "id": job_id, "owner": owner, "kind": kind, "label": label,
        "state": "queued", "current": 0, "total": total,
        "message": "queued…", "result": None, "error": None,
        "started_at": _now(), "finished_at": None, "updated_at": _now(),
        "persist_result": persist_result,
    }
    with _LOCK:
        # THE authoritative admission decision. Before single-flight, because a duplicate click
        # during a deployment should be told the truth ("we are not taking work") rather than
        # handed back a job that is about to be killed with the process.
        if _barrier_locked() is not None:
            raise AdmissionClosed(ADMISSION_REFUSED)
        if single_flight:
            existing = _running_of_kind_locked(kind, owner)
            if existing is not None:
                existing["already_running"] = True
                return existing
        _JOBS[job_id] = job
        _prune_locked(owner)
        snapshot = dict(job)

    def _progress(current: int | None = None, message: str | None = None,
                  total: int | None = None) -> None:
        with _LOCK:
            fields: dict[str, Any] = {"state": "running"}
            if current is not None:
                fields["current"] = current
            if message is not None:
                fields["message"] = message
            if total is not None:
                fields["total"] = total
            _set_locked(job_id, **fields)

    def _finalize_locked(state: str, **fields: Any) -> None:
        """Reach a TERMINAL state, whatever the volume does. Caller holds `_LOCK`.

        🔑 **THE STATE TRANSITION HAPPENS FIRST AND UNCONDITIONALLY; PERSISTENCE IS BEST-EFFORT.**
        `_persist_locked` writes to the mounted `kv`, which can fail (full disk, a volume that
        did not mount). If that failure escaped, the job would stay non-terminal, hold its
        single-flight slot, and — since the deployment drain counts `queued`/`running` — hold the
        barrier closed forever. Losing the history mirror is a small, visible loss; a job that can
        never finish is an unbounded one.
        """
        _set_locked(job_id, state=state, **fields)
        cur = _JOBS.get(job_id)
        if cur is None:
            return
        if state == "done" and cur.get("total") is not None:
            cur["current"] = cur["total"]
        try:
            _persist_locked(cur)
        except Exception:  # noqa: BLE001 — the mirror is a convenience; the terminal state is not
            log.warning("jobs: could not mirror %s to history — the job is still %s", job_id, state)
        _prune_locked(owner)

    def _run() -> None:
        try:
            result = runner(_progress)
            with _LOCK:
                _finalize_locked("done", message="done", finished_at=_now(), result=result)
        except Exception as exc:  # noqa: BLE001 — a job never crashes the app; it degrades to error
            with _LOCK:
                _finalize_locked("error", message="failed", finished_at=_now(), error=degrade.reason(exc, label=f"job {kind}"))

    try:
        threading.Thread(target=_run, name=f"job-{kind}-{job_id}", daemon=True).start()
    except BaseException:
        # A thread that never started leaves a QUEUED reservation nobody will ever finish: it
        # would count against the drain forever and hold the single-flight slot shut. Drop the
        # reservation and re-raise the ORIGINAL failure — the caller settles its own charge, and
        # swallowing the error here would turn "could not start a thread" into a silent hang.
        with _LOCK:
            _JOBS.pop(job_id, None)
        raise
    return snapshot
