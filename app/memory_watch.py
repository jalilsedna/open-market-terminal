"""Log what the process holds when its RSS jumps (MAR-266).

The backend reaches 3 to 5 GiB RSS in steps of 1 to 4 GiB, with no request and no log line. A thread dump
after the step shows idle threads, and the container has no CAP_SYS_PTRACE, so py-spy cannot attach.
This watch samples RSS every few seconds. When it rises by `jump_mib` or more inside `window_s`, it writes
ONE block to the container log (`docker compose logs app | grep memory-watch`):

* RSS before and after, and the split into anonymous heap, file-backed and shared memory;
* the stack of every thread (hypothesis: a background thread allocates);
* the most numerous object types and the largest numpy / pandas objects, and the bytes the census saw
  (hypothesis: the heap is retained by the allocator, so RSS is high while live objects are few);
* the time of the jump, which the reader matches with the access log (hypothesis: a request allocates).

It costs one small `/proc` read per interval while idle. It writes nothing to the database, never raises and
never blocks a request. `jump_mib` 0 disarms it. Design: docs/superpowers/specs/2026-11-26-memory-step-watch-design.md.
"""

from __future__ import annotations

import gc
import logging
import os
import sys
import threading
import time
import traceback
from collections import Counter
from collections.abc import Callable

_log = logging.getLogger("uvicorn.error")
_MIB = 1024 * 1024
_lock = threading.Lock()
_state: dict = {"thread": None, "stop": None, "jump_mib": None}


def detect_jump(samples: list[tuple[float, int]], jump_mib: int, window_s: float) -> tuple[int, int] | None:
    """`samples` are (monotonic seconds, RSS bytes), oldest first. Returns (lowest RSS in the last
    `window_s` seconds, newest RSS) when their difference is at least `jump_mib` MiB, else None."""
    if len(samples) < 2:
        return None
    now, newest = samples[-1]
    inside = [rss for t, rss in samples if 0 <= now - t <= window_s]
    if len(inside) < 2:
        return None
    lowest = min(inside)
    if newest - lowest >= jump_mib * _MIB:
        return lowest, newest
    return None


def detect_slow(samples: list[tuple[float, int]], slow_mib: int, window_s: float, *, started_at: float,
                low_since: float) -> tuple[int, int] | None:
    """The slow trigger. `samples` are (monotonic seconds, RSS bytes), oldest first. Only samples at or after
    `low_since` (the last fire) and inside `window_s` of the newest count. Returns (lowest, newest) when the
    newest is `slow_mib` MiB or more above the lowest and the newest is at or after `started_at` (the end of
    the warm-up), else None."""
    if len(samples) < 2:
        return None
    now, newest = samples[-1]
    if now < started_at:
        return None
    inside = [rss for t, rss in samples if t >= low_since and 0 <= now - t <= window_s]
    if len(inside) < 2:
        return None
    lowest = min(inside)
    if newest - lowest >= slow_mib * _MIB:
        return lowest, newest
    return None


class SlowCap:
    """At most `per_day` slow blocks per UTC day. `allow(day)` gives True for a block, None once for the cap
    line, then False until the day changes."""

    def __init__(self, per_day: int):
        self.per_day = per_day
        self.day: str | None = None
        self.count = 0

    def allow(self, day: str) -> bool | None:
        if day != self.day:
            self.day, self.count = day, 0
        self.count += 1
        if self.count <= self.per_day:
            return True
        return None if self.count == self.per_day + 1 else False


_REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _read_thread_cpu(native_id: int) -> int | None:
    """utime + stime clock ticks of one thread, or None where /proc is missing."""
    try:
        with open(f"/proc/self/task/{native_id}/stat", encoding="ascii") as fh:
            fields = fh.read().rsplit(")", 1)[1].split()
        return int(fields[11]) + int(fields[12])
    except (OSError, ValueError, IndexError):
        return None


def _where(frame) -> str:
    """`rel/path.py:function` of the innermost frame inside the repository, else of the innermost frame."""
    f = frame
    while f is not None:
        path = f.f_code.co_filename
        if path.startswith(_REPO) and "site-packages" not in path:
            return f"{os.path.relpath(path, _REPO).replace(os.sep, '/')}:{f.f_code.co_name}"
        f = f.f_back
    return f"{os.path.basename(frame.f_code.co_filename)}:{frame.f_code.co_name}"


class BusyTracker:
    """Names the threads that used CPU since the previous `sample()`. A thread is busy when its own CPU time
    rose. A frame test cannot tell a sleep from work, because `time.sleep` is C code under a project frame."""

    def __init__(self, read_cpu: Callable[[int], int | None] = _read_thread_cpu):
        self.read_cpu = read_cpu
        self.last: dict[int, int] = {}

    def sample(self) -> set[str]:
        busy: set[str] = set()
        seen: dict[int, int] = {}
        frames = sys._current_frames()
        for t in threading.enumerate():
            nid = getattr(t, "native_id", None)
            if nid is None:
                continue
            ticks = self.read_cpu(nid)
            if ticks is None:
                continue
            seen[nid] = ticks
            before = self.last.get(nid)
            if before is not None and ticks > before:
                frame = frames.get(t.ident)
                busy.add(f"{t.name}@{_where(frame) if frame is not None else '?'}")
        self.last = seen
        return busy


def _malloc_mib() -> tuple[str, str]:
    """(in use, free) MiB from glibc `mallinfo2()`, or ("n/a", "n/a")."""
    line = _malloc_line()
    try:
        return line.split("in use ")[1].split(" MiB")[0], line.split("free ")[1].split(" MiB")[0]
    except IndexError:
        return "n/a", "n/a"


def timeline_line(now_utc: str, rss: int, prev_rss: int | None, busy: set[str], limit: int = 12) -> str:
    """One timeline line. `d` is the change in MiB since the previous line. `busy` is cut at `limit` names."""
    delta = "n/a" if prev_rss is None else f"{(rss - prev_rss) // _MIB:+d}"
    used, free = _malloc_mib()
    names = sorted(busy)
    shown = ",".join(names[:limit]) or "none"
    if len(names) > limit:
        shown += f",+{len(names) - limit} more"
    return (f"{_PREFIX}t={now_utc} rss={rss // _MIB} d={delta} anon={_status_mib('RssAnon')} "
            f"malloc_used={used} malloc_free={free} busy={shown}")


def _read_proc(path: str, max_lines: int | None = None) -> list[str]:
    """Lines of a /proc file, or [] when it cannot be read."""
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            lines = fh.read().splitlines()
    except OSError:
        return []
    return lines[:max_lines] if max_lines else lines


def _read_rss() -> int | None:
    """Resident set size in bytes from /proc/self/statm, or None where /proc is missing."""
    try:
        with open("/proc/self/statm", encoding="ascii") as fh:
            pages = int(fh.read().split()[1])
        return pages * os.sysconf("SC_PAGE_SIZE")
    except (OSError, ValueError, IndexError, AttributeError):
        return None


def _status_mib(key: str) -> str:
    try:
        for line in _read_proc("/proc/self/status"):
            if line.startswith(key + ":"):
                return f"{int(line.split()[1]) // 1024}"
    except Exception:  # noqa: BLE001 — a bad line is "n/a", never an error
        pass
    return "n/a"


_PREFIX = "memory-watch: "


def _object_size(o) -> tuple[int, str] | None:
    """(bytes, "module.Class") for a numpy / pandas object that reports its own size, else None."""
    mod = getattr(type(o), "__module__", "")
    if not isinstance(mod, str) or not (mod.startswith("numpy") or mod.startswith("pandas")):
        return None
    try:
        if isinstance(getattr(o, "nbytes", None), int):
            size = o.nbytes
        elif hasattr(o, "memory_usage"):
            m = o.memory_usage(deep=False)
            size = int(m.sum()) if hasattr(m, "sum") else int(m)
        else:
            return None
    except Exception:  # noqa: BLE001
        return None
    return size, f"{mod.split('.')[0]}.{type(o).__name__}"


def _malloc_line() -> str:
    """glibc `mallinfo2()`: bytes the allocator hands out versus bytes it holds free. A large free part next to
    a high RssAnon means the allocator keeps freed memory (retention), not that the program holds it."""
    try:
        import ctypes

        class _Mallinfo2(ctypes.Structure):
            _fields_ = [(n, ctypes.c_size_t) for n in (
                "arena", "ordblks", "smblks", "hblks", "hblkhd", "usmblks", "fsmblks",
                "uordblks", "fordblks", "keepcost")]

        fn = ctypes.CDLL(None).mallinfo2
        fn.restype = _Mallinfo2
        mi = fn()
        return (f"malloc arena {mi.arena // _MIB} MiB, in use {mi.uordblks // _MIB} MiB, free {mi.fordblks // _MIB} MiB, "
                f"mmapped {mi.hblkhd // _MIB} MiB, top releasable {mi.keepcost // _MIB} MiB")
    except Exception:  # noqa: BLE001 — not glibc, or glibc older than 2.33
        return "malloc unavailable (mallinfo2 not found)"


def build_report(rss_before: int, rss_after: int, *, top: int = 30, budget_s: float = 10.0) -> str:
    """The text block written at a jump. Every line starts with `memory-watch:` so that
    `docker compose logs app | grep memory-watch` keeps the whole block. Every section is independent: one
    that fails says so and the rest still print. The object census stops after `budget_s` seconds."""
    lines = [f"RSS {rss_before // _MIB} -> {rss_after // _MIB} MiB at {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}",
             f"RssAnon {_status_mib('RssAnon')} MiB, RssFile {_status_mib('RssFile')} MiB, "
             f"RssShmem {_status_mib('RssShmem')} MiB",
             _malloc_line()]
    try:
        rollup = _read_proc("/proc/self/smaps_rollup", 40)
    except Exception:  # noqa: BLE001
        rollup = []
    if rollup:
        lines.append("smaps_rollup")
        lines.extend("  " + line for line in rollup)
    try:
        names = {t.ident: t.name for t in threading.enumerate()}
        lines.append("threads")
        for ident, frame in sys._current_frames().items():
            lines.append(f"Thread {names.get(ident, '?')} ({ident}):")
            for chunk in traceback.format_stack(frame, limit=12):
                lines.extend("  " + ln.rstrip() for ln in chunk.splitlines())
    except Exception as exc:  # noqa: BLE001
        lines.append(f"threads failed ({type(exc).__name__})")
    try:
        deadline = time.monotonic() + budget_s
        census: Counter = Counter()
        big: list[tuple[int, str]] = []
        seen = 0
        truncated = False
        for n, o in enumerate(gc.get_objects()):
            if n % 50_000 == 0 and time.monotonic() >= deadline:
                truncated = True
                break
            census[type(o).__name__] += 1
            sized = _object_size(o)
            if sized is not None:
                big.append(sized)
                if len(big) > 10_000:
                    big.sort(reverse=True)
                    del big[top:]
            seen = n + 1
        big.sort(reverse=True)
        lines.append(f"{seen} tracked objects looked at" + ("; census truncated at its time budget" if truncated else ""))
        lines.append("most numerous types: " + ", ".join(f"{k} x{v}" for k, v in census.most_common(top)))
        lines.append("largest numpy/pandas objects: " + (", ".join(f"{name} {size // _MIB} MiB" for size, name in big[:top]) or "none"))
        lines.append("note: gc does not track str, bytes, int, float or float arrays; compare RssAnon with the malloc line")
    except Exception as exc:  # noqa: BLE001
        lines.append(f"census failed ({type(exc).__name__})")
    return "\n".join(_PREFIX + ln for ln in lines)


def _on(value) -> bool:
    return bool(value) and value > 0


def start(jump_mib: int | None, window_s: float = 120.0, *, slow_mib: int | None = 0,
          slow_window_s: float = 1800.0, warmup_s: float = 300.0, slow_blocks_per_day: int = 6,
          timeline_s: float | None = 0, interval_s: float = 5.0, cooldown_s: float = 600.0,
          read_rss: Callable[[], int | None] = _read_rss,
          busy_tracker: BusyTracker | None = None) -> bool:
    """Arm the watch (idempotent). It has three parts: the fast trigger (`jump_mib` in `window_s`), the slow
    trigger (`slow_mib` in `slow_window_s`, after `warmup_s`, at most `slow_blocks_per_day`) and the timeline
    line every `timeline_s`. A part with 0 is off. False, and nothing armed, when every part is off or when
    RSS cannot be read (no /proc)."""
    fast, slow, timeline = _on(jump_mib), _on(slow_mib), _on(timeline_s)
    if not (fast or slow or timeline):
        return False
    if read_rss() is None:
        return False
    with _lock:
        if _state["thread"] is not None:
            return True
        stop = threading.Event()
        keep_s = max(window_s if fast else 0.0, slow_window_s if slow else 0.0)
        tracker = busy_tracker or BusyTracker()

        def _loop() -> None:
            samples: list[tuple[float, int]] = []
            started = time.monotonic()
            last_block = -cooldown_s
            low_since = started
            cap = SlowCap(slow_blocks_per_day)
            minute_busy: set[str] = set()
            recent_busy: list[tuple[float, set[str]]] = []
            last_line = started
            prev_line_rss: int | None = None
            while not stop.wait(interval_s):
                try:
                    now = time.monotonic()
                    rss = read_rss()
                    if rss is None:
                        continue
                    samples.append((now, rss))
                    samples[:] = [s for s in samples if now - s[0] <= keep_s]
                    busy = tracker.sample() if (timeline or slow) else set()
                    minute_busy |= busy
                    recent_busy.append((now, busy))
                    recent_busy[:] = [b for b in recent_busy if now - b[0] <= 120.0]
                    if fast:
                        hit = detect_jump(samples, jump_mib, window_s)
                        if hit and now - last_block >= cooldown_s:
                            last_block = now
                            _log.warning("%s", build_report(*hit))
                    if slow:
                        hit = detect_slow(samples, slow_mib, slow_window_s, started_at=started + warmup_s,
                                          low_since=low_since)
                        if hit:
                            low_since = now
                            allowed = cap.allow(time.strftime("%Y-%m-%d", time.gmtime()))
                            if allowed:
                                names = sorted(set().union(*(b for _, b in recent_busy))) or ["none"]
                                _log.warning("%s\n%sslow trigger, busy in the last 2 min: %s",
                                             build_report(*hit), _PREFIX, ",".join(names[:24]))
                            elif allowed is None:
                                _log.warning("%sslow block cap reached (%d today)", _PREFIX, slow_blocks_per_day)
                    if timeline and now - last_line >= timeline_s:
                        last_line = now
                        stamp = time.strftime("%Y-%m-%dT%H:%MZ", time.gmtime())
                        _log.info("%s", timeline_line(stamp, rss, prev_line_rss, minute_busy))
                        prev_line_rss = rss
                        minute_busy = set()
                except Exception as exc:  # noqa: BLE001 — the loop must survive one bad step
                    _log.warning("memory-watch: step failed (%s)", type(exc).__name__)

        thread = threading.Thread(target=_loop, name="memory-watch", daemon=True)
        _state.update(thread=thread, stop=stop, jump_mib=int(jump_mib) if fast else None)
        thread.start()
    _log.info("memory-watch: armed (fast %s MiB in %.0f s, slow %s MiB in %.0f s, timeline every %s s)",
              jump_mib if fast else "off", window_s, slow_mib if slow else "off", slow_window_s,
              timeline_s if timeline else "off")
    return True


def stop() -> None:
    """Disarm (shutdown and tests)."""
    with _lock:
        stop_event, thread = _state["stop"], _state["thread"]
        _state.update(thread=None, stop=None, jump_mib=None)
    if stop_event is not None:
        stop_event.set()
    if thread is not None:
        thread.join(timeout=5)


def status() -> dict:
    with _lock:
        return {"armed": _state["thread"] is not None, "jump_mib": _state["jump_mib"]}
