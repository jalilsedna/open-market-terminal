"""Raw recorder — append-only, crash-safe, checksummed, with retention and a disk guard.

The design and every crash case are in `docs/data-upgrade/architecture.md` §6. In short:

    <root>/<provider>/<percent-encoded feed key>/<UTC date>/
        <run>-<seq>.jsonl.part   the one open chunk: uncompressed JSON lines, append-only
        <run>-<seq>.jsonl.gz     a closed chunk
        <run>-<seq>.torn         bytes of a torn last line, kept as evidence (rare)
        manifest.jsonl           append-only: one `chunk` line per closed chunk, `deleted`
                                 tombstones from retention

Each chunk's first line is the `lineage` header; then `raw` records (the vendor message exactly as
received, bytes as base64, with its local receipt time) and `mark` records (snapshot, gap, roll,
stop … with a sanitized detail mapping).

What this module never does: overwrite a file, rewrite a manifest line, delete anything except
through `apply_retention` in delete mode, or open a socket. The caller (a `services/` collector in
brief 42/44) owns paths, scheduling and the on/off switch; this is library code.
"""

from __future__ import annotations

import base64
import gzip
import json
import math
import os
import shutil
import stat
import time
import zlib
from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote

from marketdata.lineage import Lineage, Mark, chunk_digest, sanitize_metadata

MANIFEST = "manifest.jsonl"
PART = ".jsonl.part"
CHUNK = ".jsonl.gz"
TORN = ".torn"
TMP = ".tmp"
GiB = 1 << 30
#: `gzip.compress`'s default, kept explicit: the streamed close and the recovery close must write
#: the same format at the same level, so bytes per day stay comparable across both paths.
GZIP_LEVEL = 9


def dir_name(key: str) -> str:
    """A feed key as a directory name: percent-encoded, reversible, legal on Linux and Windows."""
    return quote(key, safe="")


def key_from_dir(name: str) -> str:
    return unquote(name)


def utc_date(ns: int) -> str:
    return datetime.fromtimestamp(ns // 1_000_000_000, tz=UTC).strftime("%Y-%m-%d")


def _line(obj: dict[str, Any]) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False).encode("utf-8") + b"\n"


def encode_payload(payload: Any) -> Any:
    """Raw bytes go in as `{"b64": …}`; anything JSON-serializable goes in unchanged."""
    if isinstance(payload, (bytes, bytearray, memoryview)):
        return {"b64": base64.b64encode(bytes(payload)).decode("ascii")}
    return payload


def decode_payload(payload: Any) -> Any:
    if isinstance(payload, dict) and set(payload) == {"b64"}:
        return base64.b64decode(payload["b64"])
    return payload


def _fsync_file(fh) -> None:
    fh.flush()
    os.fsync(fh.fileno())


def _fsync_dir(path: Path) -> None:
    """Persist a rename. Not possible on every OS (Windows refuses to open a directory)."""
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _append_manifest(date_dir: Path, entry: dict[str, Any]) -> None:
    """Append one line. If a crash tore the previous line (no trailing newline), start on a new
    line first, so this entry is never glued onto the torn one and lost with it."""
    path = date_dir / MANIFEST
    with open(path, "ab") as fh:
        size = fh.tell()
        if size:
            with open(path, "rb") as rd:
                rd.seek(size - 1)
                if rd.read(1) != b"\n":
                    fh.write(b"\n")
        fh.write(_line(entry))
        _fsync_file(fh)


def read_manifest(date_dir: Path) -> list[dict[str, Any]]:
    """Every manifest line in order (chunks and tombstones). A torn last line is ignored."""
    p = date_dir / MANIFEST
    if not p.exists():
        return []
    out = []
    for raw in p.read_bytes().split(b"\n"):
        if not raw.strip():
            continue
        try:
            out.append(json.loads(raw))
        except ValueError:
            continue    # a manifest append torn by a crash; the chunk is re-indexed on recovery
    return out


def live_chunks(date_dir: Path) -> list[dict[str, Any]]:
    """Chunk entries with retention tombstones folded in (a deleted chunk is gone).

    An entry repeated with the same digest (a re-index after a torn manifest line) appears once.
    The same file under two DIFFERENT digests is kept twice on purpose: replay then verifies
    each, so the mismatch fails loudly instead of one version being silently chosen."""
    entries = read_manifest(date_dir)
    deleted = {e["file"] for e in entries if e.get("kind") == "deleted"}
    seen: set[tuple[str, str]] = set()
    out = []
    for e in entries:
        if e.get("kind") != "chunk" or e["file"] in deleted:
            continue
        ident = (e["file"], e.get("sha256", ""))
        if ident in seen:
            continue
        seen.add(ident)
        out.append(e)
    return out


def _run_event(o: dict[str, Any]) -> tuple[str, dict[str, Any]] | None:
    """A recording run's end (`stop`, with its reason) or a resume after a guard halt (a `start`
    mark carrying `resumed_after`) — kept in the manifest, so a halt stays readable after the
    run that saw it is gone (brief 47: two halts on the box were found only by reading chunks)."""
    if o.get("kind") != "mark":
        return None
    detail = o.get("detail") if isinstance(o.get("detail"), dict) else {}
    if o.get("mark") == str(Mark.STOP):
        return "stops", {"at_ns": o.get("local_ns"), "reason": detail.get("reason")}
    if o.get("mark") == str(Mark.START) and "resumed_after" in detail:
        return "resumes", {"at_ns": o.get("local_ns"), "after": detail.get("resumed_after")}
    return None


def _scan(lines: list[bytes]) -> dict[str, Any]:
    kinds: Counter[str] = Counter()
    events: dict[str, list[dict[str, Any]]] = {}
    objs = [json.loads(b) for b in lines]
    recv = []
    for o in objs:
        if isinstance(o, dict):
            kinds[str(o.get("kind", "?"))] += 1
            recv.append(o.get("recv_ns"))
            ev = _run_event(o)
            if ev is not None:
                events.setdefault(ev[0], []).append(ev[1])
        else:
            kinds["?"] += 1
    stamps = [r for r in recv if isinstance(r, int) and not isinstance(r, bool)]
    return {"records": len(lines), "kinds": dict(sorted(kinds.items())),
            "first_recv_ns": min(stamps) if stamps else None,
            "last_recv_ns": max(stamps) if stamps else None, **events}


class _StreamedChunk:
    """The open chunk's gzip stream and manifest counts, built line by line as they are written.

    Closing a chunk used to re-read the 64 MiB `.part`, parse every line twice and gzip it all at
    once on the writer's thread — 12.7 s mean, 14.0 s max per close on the box (brief 47 Stage A,
    2026-10-08), with the live collector's socket thread and its status read waiting. Streaming
    spreads the same level-9 compression over the writes, so a close only flushes and publishes.
    `scan()` has `_scan`'s shape; tests pin the two equal."""

    def __init__(self) -> None:
        self._z = zlib.compressobj(GZIP_LEVEL, zlib.DEFLATED, 31)     # 31 = gzip container
        self._out: list[bytes] = []
        self.raw_bytes = 0
        self.records = 0
        self.kinds: Counter[str] = Counter()
        self.first_recv_ns: int | None = None
        self.last_recv_ns: int | None = None
        self.events: dict[str, list[dict[str, Any]]] = {}

    def add(self, data: bytes, rec: dict[str, Any]) -> None:
        out = self._z.compress(data)
        if out:
            self._out.append(out)
        self.raw_bytes += len(data)
        self.records += 1
        self.kinds[str(rec.get("kind", "?"))] += 1
        r = rec.get("recv_ns")
        if isinstance(r, int) and not isinstance(r, bool):
            self.first_recv_ns = r if self.first_recv_ns is None else min(self.first_recv_ns, r)
            self.last_recv_ns = r if self.last_recv_ns is None else max(self.last_recv_ns, r)
        ev = _run_event(json.loads(data)) if rec.get("kind") == "mark" else None
        if ev is not None:                  # rare (a run's start or end): parse the written line
            self.events.setdefault(ev[0], []).append(ev[1])

    def finish(self) -> bytes:
        return b"".join(self._out) + self._z.flush()

    def scan(self) -> dict[str, Any]:
        return {"records": self.records, "kinds": dict(sorted(self.kinds.items())),
                "first_recv_ns": self.first_recv_ns, "last_recv_ns": self.last_recv_ns,
                **self.events}


def _split_complete(data: bytes) -> tuple[list[bytes], bytes]:
    """Complete, parseable JSON lines — and every other byte, kept verbatim as the torn part."""
    cut = data.rfind(b"\n") + 1
    complete, torn = data[:cut], data[cut:]
    good, bad = [], []
    for raw in complete.split(b"\n")[:-1]:
        try:
            json.loads(raw)
            good.append(raw)
        except ValueError:
            bad.append(raw + b"\n")
    return good, b"".join(bad) + torn


def _free_stem(date_dir: Path, stem: str) -> str:
    """`stem`, or `stem.r1`, `stem.r2` … — the first name with no chunk, part or torn file."""
    candidate, n = stem, 0
    while any((date_dir / (candidate + ext)).exists() for ext in (CHUNK, TORN, CHUNK + TMP)):
        n += 1
        candidate = f"{stem}.r{n}"
    return candidate


def _write_new(path: Path, data: bytes) -> None:
    with open(path, "xb") as fh:       # "x": never overwrite
        fh.write(data)
        _fsync_file(fh)


def _close_lines(date_dir: Path, stem: str, lines: list[bytes], torn: bytes,
                 **flags: Any) -> dict[str, Any]:
    """Compress `lines` into `<stem>.jsonl.gz` (atomically, never over an existing file), keep
    `torn` in `<stem>.torn`, append the manifest line. Returns the manifest entry."""
    raw = b"".join(line + b"\n" for line in lines)
    gz = gzip.compress(raw, compresslevel=GZIP_LEVEL, mtime=0)
    return _publish(date_dir, stem, gz, raw_bytes=len(raw), scan=_scan(lines), torn=torn,
                    **flags)


def _publish(date_dir: Path, stem: str, gz: bytes, *, raw_bytes: int, scan: dict[str, Any],
             torn: bytes, **flags: Any) -> dict[str, Any]:
    """Write an already-compressed chunk as `<stem>.jsonl.gz` (atomically, never over an existing
    file), keep `torn` in `<stem>.torn`, append the manifest line. Returns the manifest entry."""
    final, tmp = date_dir / (stem + CHUNK), date_dir / (stem + CHUNK + TMP)
    if final.exists():
        raise FileExistsError(final.name)
    if tmp.exists():
        tmp.unlink()                    # an earlier interrupted compression: a copy, not evidence
    _write_new(tmp, gz)
    os.replace(tmp, final)
    _fsync_dir(date_dir)
    entry: dict[str, Any] = {"kind": "chunk", "file": final.name, "sha256": chunk_digest(gz),
                             "bytes": len(gz), "raw_bytes": raw_bytes, **scan, **flags}
    if torn:
        _write_new(date_dir / (stem + TORN), torn)
        entry.update(torn_file=stem + TORN, torn_bytes=len(torn), torn_sha256=chunk_digest(torn))
    _append_manifest(date_dir, entry)
    return entry


def _gz_lines(path: Path) -> list[bytes] | None:
    """The JSON lines inside a closed chunk, or None if it does not decompress."""
    try:
        return gzip.decompress(path.read_bytes()).split(b"\n")[:-1]
    except (OSError, EOFError, ValueError, zlib.error):
        return None


def _index_existing(date_dir: Path, gz: Path, **flags: Any) -> dict[str, Any]:
    """Append a manifest line for a closed chunk that has none (`reindexed`)."""
    blob = gz.read_bytes()
    entry: dict[str, Any] = {"kind": "chunk", "file": gz.name, "sha256": chunk_digest(blob),
                             "bytes": len(blob), "reindexed": True, **flags}
    data = _gz_lines(gz)
    if data is None:
        entry["unreadable"] = True
    else:
        try:
            entry.update(raw_bytes=sum(len(x) + 1 for x in data), **_scan(data))
        except ValueError:
            entry["unreadable"] = True
    _append_manifest(date_dir, entry)
    return entry


def _family(date_dir: Path, stem: str, ext: str) -> list[Path]:
    """`<stem><ext>` and every `<stem>.rN<ext>` that exists."""
    first = date_dir / (stem + ext)
    rest = sorted(date_dir.glob(f"{stem}.r*{ext}"))
    return ([first] if first.exists() else []) + [p for p in rest if p.exists()]


def _keep_torn(date_dir: Path, stem: str, torn: bytes) -> dict[str, Any] | None:
    """Keep `torn` as `<stem…>.torn` unless an identical copy is already kept (a repeat
    recovery after a second crash). Indexed with a `torn` manifest line."""
    if any(p.read_bytes() == torn for p in _family(date_dir, stem, TORN)):
        return None
    stem2, n = stem, 0
    while (date_dir / (stem2 + TORN)).exists():
        n += 1
        stem2 = f"{stem}.r{n}"
    _write_new(date_dir / (stem2 + TORN), torn)
    entry = {"kind": "torn", "file": stem2 + TORN, "bytes": len(torn),
             "sha256": chunk_digest(torn)}
    _append_manifest(date_dir, entry)
    return entry


def recover(feed_dir: Path) -> list[dict[str, Any]]:
    """Bring every date directory under `feed_dir` back to a consistent state after a crash.

    ⚠️ The caller must hold the feed's single-writer lock (`Recorder.open` does): run against a
    LIVE writer this would close its open chunk underneath it.

    Returns the manifest entries it wrote. Never overwrites a file, never discards a raw byte, and
    is idempotent across repeated crashes (a second recovery of the same `.part` finds the copy
    the first one made). The cases are listed in `architecture.md` §6 "Recovery".
    """
    written: list[dict[str, Any]] = []
    if not feed_dir.exists():
        return written
    for date_dir in sorted(p for p in feed_dir.iterdir() if p.is_dir()):
        indexed = {e["file"] for e in read_manifest(date_dir) if e.get("kind") == "chunk"}
        for tmp in sorted(date_dir.glob("*" + CHUNK + TMP)):
            part = date_dir / (tmp.name[: -len(CHUNK + TMP)] + PART)
            if part.exists():
                tmp.unlink()            # an incomplete compression of a part that still exists
        for part in sorted(date_dir.glob("*" + PART)):
            stem = part.name[: -len(PART)]
            lines, torn = _split_complete(part.read_bytes())
            raw = b"".join(x + b"\n" for x in lines)
            family = _family(date_dir, stem, CHUNK)
            kept = False
            for gz in family:
                content = _gz_lines(gz)
                same = content is not None and b"".join(x + b"\n" for x in content) == raw
                kept = kept or (same and bool(lines))
                if gz.name not in indexed:
                    flags = {} if same else {"conflict": True}
                    written.append(_index_existing(date_dir, gz, **flags))
                    indexed.add(gz.name)
            if lines and not kept:
                stem2 = _free_stem(date_dir, stem)
                flags = {"conflict": True, "conflict_with": family[0].name} if family else {}
                written.append(_close_lines(date_dir, stem2, lines, b"", recovered=True,
                                            **flags))
                indexed.add(stem2 + CHUNK)
            if torn:
                entry = _keep_torn(date_dir, stem, torn)
                if entry is not None:
                    written.append(entry)
            part.unlink()
        for gz in sorted(date_dir.glob("*" + CHUNK)):
            if gz.name not in indexed:
                written.append(_index_existing(date_dir, gz))
                indexed.add(gz.name)
    return written


@dataclass(frozen=True)
class DiskGuard:
    """Stop recording at hostcare's CRITICAL line (docs/hostcare.md "Capacity checks"):
    used >= 85 % (rounded UP, as df prints it) or available < 10 GiB — and at an optional byte
    budget for this recorder's own tree. It never deletes anything."""

    max_used_pct: int = 85
    min_free_bytes: int = 10 * GiB
    budget_bytes: int | None = None

    def check(self, path: Path, *, recorder_bytes: int,
              disk_usage: Callable[[Path], Any] = shutil.disk_usage) -> str | None:
        """None when recording may continue, else the reason it must stop."""
        try:
            u = disk_usage(path)
        except OSError as exc:
            return f"disk usage unreadable ({type(exc).__name__})"   # fail closed
        denom = u.used + u.free
        pct = math.ceil(u.used * 100 / denom) if denom else 100
        if pct >= self.max_used_pct:
            return f"disk used {pct}% >= {self.max_used_pct}%"
        if u.free < self.min_free_bytes:
            return f"disk free {u.free / GiB:.1f} GiB < {self.min_free_bytes / GiB:.1f} GiB"
        if self.budget_bytes is not None and recorder_bytes >= self.budget_bytes:
            return f"recorder budget {recorder_bytes} >= {self.budget_bytes} bytes"
        return None


def tree_bytes(path: Path) -> int:
    """Bytes of every regular file under `path`. A file that vanishes during the walk (the writer
    closing a chunk removes its `.part`) is skipped, so a reader never fails on a live tree."""
    total = 0
    if not path.exists():
        return 0
    for p in path.rglob("*"):
        try:
            st = p.stat()
        except FileNotFoundError:
            continue
        if stat.S_ISREG(st.st_mode):
            total += st.st_size
    return total


def storage_report(feed_dir: str | Path) -> dict[str, Any]:
    """What one feed holds on disk, per UTC date, read from its manifests (closed chunks, with
    retention tombstones folded in) — plus the whole tree's bytes, which is what a `DiskGuard`
    budget counts. Pure read: no path in the result, nothing written. An open `.part` chunk is
    not in a manifest yet; it counts in `tree_bytes` only (the caller adds its live size)."""
    feed = Path(feed_dir)
    days: dict[str, dict[str, Any]] = {}
    for date_dir in sorted(feed.glob("*")) if feed.is_dir() else []:
        if not date_dir.is_dir():
            continue
        try:
            date.fromisoformat(date_dir.name)
        except ValueError:
            continue
        chunks = live_chunks(date_dir)
        firsts = [c["first_recv_ns"] for c in chunks if isinstance(c.get("first_recv_ns"), int)]
        lasts = [c["last_recv_ns"] for c in chunks if isinstance(c.get("last_recv_ns"), int)]
        days[date_dir.name] = {
            "chunks": len(chunks),
            "bytes": sum(int(c.get("bytes") or 0) for c in chunks),
            "raw_bytes": sum(int(c.get("raw_bytes") or 0) for c in chunks),
            "records": sum(int(c.get("records") or 0) for c in chunks),
            "first_recv_ns": min(firsts) if firsts else None,
            "last_recv_ns": max(lasts) if lasts else None,
            # How each run that recorded here ended, and every resume after a guard halt. A halt
            # that came at a chunk rotation leaves no `stop` (no chunk was open); its resume does.
            "stops": [x for c in chunks for x in c.get("stops", [])],
            "resumes": [x for c in chunks for x in c.get("resumes", [])],
        }
    return {"tree_bytes": tree_bytes(feed), "closed_by_utc_date": days}


class RecorderBusy(RuntimeError):
    """Another recorder holds this feed's single-writer lock."""


LOCK = ".lock"


class _FeedLock:
    """An exclusive, non-blocking lock on `<feed_dir>/.lock`, held for a recorder's lifetime.

    Two writers on one feed would interleave chunks, and the second one's recovery would close the
    first one's OPEN chunk underneath it — so a second `open()` fails closed instead. The OS
    releases the lock if the process dies, so a crashed writer never blocks its successor.
    `flock` on POSIX (per open file, so it also excludes a second recorder in the same process),
    `msvcrt.locking` on Windows.
    """

    def __init__(self, path: Path) -> None:
        self.path = path
        self._fh = None

    def acquire(self) -> None:
        fh = open(self.path, "a+b")
        try:
            try:
                import fcntl
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except ImportError:
                import msvcrt
                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError as exc:
            fh.close()
            raise RecorderBusy(f"another recorder is writing this feed ({self.path.parent.name})"
                               ) from exc
        self._fh = fh

    def release(self) -> None:
        fh, self._fh = self._fh, None
        if fh is None:
            return
        try:
            try:
                import fcntl
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
            except ImportError:
                import msvcrt
                fh.seek(0)
                msvcrt.locking(fh.fileno(), msvcrt.LK_UNLCK, 1)
        except OSError:
            pass                        # closing the handle releases it anyway
        finally:
            fh.close()


class Recorder:
    """Append raw vendor messages and marks for ONE feed. Use as a context manager.

    One writer per feed: `open()` takes the feed's lock BEFORE recovering, and raises
    `RecorderBusy` when another recorder holds it."""

    def __init__(self, root: str | Path, lineage: Lineage, *, rotate_bytes: int = 64 << 20,
                 flush_every: int = 100, guard: DiskGuard | None = None,
                 guard_every: int = 1000,
                 disk_usage: Callable[[Path], Any] = shutil.disk_usage,
                 clock_ns: Callable[[], int] = time.time_ns,
                 duration_ns: Callable[[], int] = time.perf_counter_ns,
                 resume_every_ns: int | None = 60 * 1_000_000_000) -> None:
        if rotate_bytes < 1 or flush_every < 1 or guard_every < 1:
            raise ValueError("rotate_bytes, flush_every and guard_every must be positive")
        if resume_every_ns is not None and resume_every_ns < 1:
            raise ValueError("resume_every_ns must be positive, or None to never resume")
        self.root = Path(root)
        self.lineage = lineage
        self.feed_dir = self.root / dir_name(lineage.source) / dir_name(lineage.instrument_key)
        self.rotate_bytes = rotate_bytes
        self.flush_every = flush_every
        self.guard = guard or DiskGuard()
        self.guard_every = guard_every
        self.disk_usage = disk_usage
        self.clock_ns = clock_ns
        self.duration_ns = duration_ns      # monotonic: for how long a write blocked, never a stamp
        self.halted: str | None = None
        #: How often `try_resume` re-reads the guard while it holds a halt (monotonic clock);
        #: None = a guard halt lasts the whole run, as before brief 47.
        self.resume_every_ns = resume_every_ns
        self._guard_halt = False
        self._resume_check_at: int | None = None
        self.stats: Counter[str] = Counter()
        self.recovered: list[dict[str, Any]] = []
        self._fh = None
        self._stream: _StreamedChunk | None = None
        self._date_dir: Path | None = None
        self._stem: str | None = None
        self._date: str | None = None
        self._part_bytes = 0
        self._seq = 0
        self._since_guard = 0
        self._lock = _FeedLock(self.feed_dir / LOCK)

    # --- lifecycle --------------------------------------------------------------------------

    def open(self) -> Recorder:
        self.feed_dir.mkdir(parents=True, exist_ok=True)
        self._lock.acquire()
        try:
            self.recovered = recover(self.feed_dir)
        except BaseException:
            self._lock.release()
            raise
        self.stats["recovered_entries"] += len(self.recovered)
        return self

    def __enter__(self) -> Recorder:
        return self.open()

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self, reason: str = "close") -> None:
        """Close the open chunk cleanly and release the feed lock."""
        try:
            self._finish(reason)
        finally:
            self._lock.release()

    @property
    def open_chunk_bytes(self) -> int:
        """Bytes written to the open `.part` chunk (0 when none is open)."""
        return self._part_bytes if self._fh is not None else 0

    def halt(self, reason: str) -> None:
        """Stop recording (an operator, a caller). Closes the chunk and refuses new ones; keeps the
        lock until `close()`, so no other writer starts. A halt made here never resumes; one the
        disk guard or the byte budget made can (`try_resume`). Called while a guard halt already
        holds, it changes nothing: that halt stays the one in force, and stays resumable."""
        if self.halted is None:
            self.halted = reason
            self.stats["halts"] += 1
            self._finish(f"halted: {reason}")

    def try_resume(self) -> bool:
        """While the disk guard or the byte budget holds a halt, re-read them at most every
        `resume_every_ns` and lift the halt once they clear. True = recording resumed: the next
        write opens a new chunk, and the caller marks the hole it left (live data went
        unrecorded, so a book rebuilt from the record must reset there).

        The guard still fails closed: nothing is written while it reads critical. Before brief 47
        a guard halt lasted the whole run, so a deploy build that dipped the disk under the line
        for a minute stopped recording for 9.6 h on the box (2026-10-09)."""
        if self.halted is None or not self._guard_halt or self.resume_every_ns is None:
            return False
        now = self.duration_ns()
        if self._resume_check_at is not None and now < self._resume_check_at:
            return False
        self._resume_check_at = now + self.resume_every_ns
        if self._guard_reason() is not None:
            return False
        self.halted, self._guard_halt, self._resume_check_at = None, False, None
        self.stats["resumes"] += 1
        return True

    def _halt_by_guard(self, reason: str) -> None:
        if self.halted is None:
            self.halt(reason)
        self._guard_halt = True
        if self.resume_every_ns is not None:
            self._resume_check_at = self.duration_ns() + self.resume_every_ns

    def _finish(self, reason: str) -> None:
        if self._fh is not None:
            self._write_line({"kind": "mark", "mark": str(Mark.STOP), "local_ns": self.clock_ns(),
                              "detail": {"reason": reason}})
            self._close_chunk()

    # --- writes -----------------------------------------------------------------------------

    def write_raw(self, payload: Any, recv_ns: int) -> bool:
        """Append one vendor message exactly as received. False (and counted) when halted."""
        return self._record({"kind": "raw", "recv_ns": recv_ns,
                             "payload": encode_payload(payload)}, recv_ns)

    def write_mark(self, mark: Mark, *, recv_ns: int | None = None, **detail: Any) -> bool:
        rec = {"kind": "mark", "mark": str(Mark(mark)), "local_ns": self.clock_ns(),
               "detail": sanitize_metadata(detail)}
        if recv_ns is not None:
            rec["recv_ns"] = recv_ns
        return self._record(rec, recv_ns)

    def _record(self, rec: dict[str, Any], recv_ns: int | None) -> bool:
        if self.halted is not None:
            self.stats["dropped_halted"] += 1
            return False
        day = utc_date(recv_ns if recv_ns is not None else self.clock_ns())
        if self._fh is None or day != self._date or self._part_bytes >= self.rotate_bytes:
            if self._fh is not None:
                self._close_chunk()
            if not self._open_chunk(day):
                self.stats["dropped_halted"] += 1
                return False
        elif self._since_guard >= self.guard_every:
            reason = self._guard_reason()
            if reason is not None:
                self._halt_by_guard(reason)
                self.stats["dropped_halted"] += 1
                return False
        self._write_line(rec)
        self.stats[rec["kind"]] += 1
        return True

    # --- internals --------------------------------------------------------------------------

    def _guard_reason(self) -> str | None:
        self._since_guard = 0
        used = tree_bytes(self.feed_dir)
        if self._fh is not None:            # the open chunk: count what was written, not what
            part = self._date_dir / (self._stem + PART)     # the OS buffer has flushed yet
            used += self._part_bytes - (part.stat().st_size if part.exists() else 0)
        return self.guard.check(self.root if self.root.exists() else self.root.parent,
                                recorder_bytes=used, disk_usage=self.disk_usage)

    def _open_chunk(self, day: str) -> bool:
        reason = self._guard_reason()
        if reason is not None:
            self._halt_by_guard(reason)     # no chunk is open: nothing to mark or close
            return False
        self._date_dir = self.feed_dir / day
        self._date_dir.mkdir(parents=True, exist_ok=True)
        while True:
            self._seq += 1
            stem = f"{self.lineage.run_id}-{self._seq:06d}"
            if not any((self._date_dir / (stem + ext)).exists() for ext in (PART, CHUNK, TORN)):
                break
        self._stem, self._date, self._part_bytes = stem, day, 0
        self._fh = open(self._date_dir / (stem + PART), "xb")
        self._stream = _StreamedChunk()
        self._write_line({"kind": "lineage", **self.lineage.to_record(), "chunk_seq": self._seq,
                          "opened_ns": self.clock_ns()})
        return True

    def _write_line(self, rec: dict[str, Any]) -> None:
        rec["persisted_ns"] = self.clock_ns()
        data = _line(rec)
        self._fh.write(data)
        self._part_bytes += len(data)
        started = self.duration_ns()        # only bytes that reached the file join the stream
        self._stream.add(data, rec)
        self.stats["compress_ns_total"] += max(0, self.duration_ns() - started)
        self._since_guard += 1
        self.stats["lines"] += 1
        if self.stats["lines"] % self.flush_every == 0:
            _fsync_file(self._fh)

    def _close_chunk(self) -> None:
        started = self.duration_ns()
        fh, self._fh = self._fh, None
        stream, self._stream = self._stream, None
        _fsync_file(fh)
        fh.close()
        part = self._date_dir / (self._stem + PART)
        if part.stat().st_size == self._part_bytes == stream.raw_bytes:
            # The file holds exactly the bytes that were streamed: publish the stream.
            _publish(self._date_dir, self._stem, stream.finish(), raw_bytes=stream.raw_bytes,
                     scan=stream.scan(), torn=b"")
        else:
            # Something else wrote to the part, or a write failed part-way: read it back, so
            # every byte on disk is kept exactly as recovery would keep it.
            self.stats["close_readback"] += 1
            lines, torn = _split_complete(part.read_bytes())
            _close_lines(self._date_dir, self._stem, lines, torn)
        part.unlink()
        self.stats["chunks_closed"] += 1
        # How long the writer was blocked closing (fsync + flush + publish + manifest): the
        # caller's thread stalls this long, so a live collector reports the worst case. The
        # compression itself is spread over the writes (`compress_ns_total`). A floor of the
        # stall: the guard's disk read when the next chunk opens is not in it.
        took = max(0, self.duration_ns() - started)
        self.stats["close_ns_total"] += took
        self.stats["close_ns_max"] = max(self.stats["close_ns_max"], took)


# --- retention (owner decision Q7: 30 days rolling) ------------------------------------------

def plan_retention(root: str | Path, today: date, keep_days: int = 30) -> list[Path]:
    """Closed chunks (and `.torn` files) whose UTC date directory is older than `keep_days`.

    Pure listing: deletes nothing. Never lists a `.part` (an open chunk) or the manifest."""
    if keep_days < 1:
        raise ValueError("keep_days must be at least 1")
    cutoff = today - timedelta(days=keep_days)
    out: list[Path] = []
    for date_dir in sorted(Path(root).glob("*/*/*")):
        if not date_dir.is_dir():
            continue
        try:
            d = date.fromisoformat(date_dir.name)
        except ValueError:
            continue
        if d >= cutoff:
            continue
        live = {e["file"] for e in live_chunks(date_dir)}
        for e in live_chunks(date_dir):
            if e.get("torn_file"):
                live.add(e["torn_file"])
        for p in sorted(date_dir.iterdir()):
            if p.name in live or (p.name.endswith(TORN) and p.is_file()):
                out.append(p)
    return out


def apply_retention(plan: Iterable[Path], *, mode: str = "dry-run", reason: str = "retention",
                    clock_ns: Callable[[], int] = time.time_ns) -> dict[str, Any]:
    """Delete the planned files — only in `mode="delete"`. Each deletion first appends a
    tombstone to its directory's manifest (append-only), then removes the file."""
    if mode not in ("dry-run", "delete"):
        raise ValueError("mode is 'dry-run' or 'delete'")
    files = list(plan)
    summary = {"mode": mode, "files": [p.name for p in files], "deleted": 0, "bytes": 0}
    if mode == "dry-run":
        summary["bytes"] = sum(p.stat().st_size for p in files if p.exists())
        return summary
    for p in files:
        if not p.exists() or p.name.endswith(PART) or p.name == MANIFEST:
            continue
        size = p.stat().st_size
        _append_manifest(p.parent, {"kind": "deleted", "file": p.name,
                                    "sha256": chunk_digest(p.read_bytes()),
                                    "deleted_ns": clock_ns(), "reason": reason})
        p.unlink()
        summary["deleted"] += 1
        summary["bytes"] += size
    return summary
