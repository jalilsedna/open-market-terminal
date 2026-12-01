"""Owner research data sources (Gate A) — a bounded, local, read-only inventory and session reader.

What a research snapshot may be built from is what this deployment ALREADY recorded. Nothing here
fetches a provider, opens a socket, starts a feed, schedules work or writes a file:

  * `tickstream_verified_bars` — the verified-bar store of `dataservices/tickstream_bars.py`
    (`marketdata/tickstream_bars.sqlite`). A 5-minute window is `closed` only when every span in it
    was verified: one live connection and REST `/ticks` agree per second and `/symbols` re-confirmed
    the contract after the end. A `closed_rest_only` window (REST alone) is NOT upgraded: it stays a
    distinct, refused state. This is the one source kind a session can be admitted from.
  * `tickstream_recording` — a raw TickStream recording (`marketdata/recorder.py`). The live tape
    proves no continuity (no sequence numbers are documented), so the closed-candle contract
    (`marketdata/candles.py`, `dataservices/tickstream_candles.py`) never closes a candle from it.
    It is listed with its integrity facts and refused as `continuity_unproven`.
  * `tickstream_rest_history_research` — the same stored rows as a SEPARATE opt-in source for private
    exploratory research (`dataservices/research_rest_history.py`). It admits REST-only spans with
    no live agreement and labels them. It never changes the verified source above.

🔑 Rules:
  * **Opaque ids, confined paths.** A source id is `tsvb:<ROOT>`, `tsrh:<ROOT>` or
    `tsrec:<hash of the feed key>`.
    It is resolved only by listing the configured roots. No request text becomes a path. A symlink,
    or a directory that resolves outside its root, is skipped. No answer holds a filesystem path.
  * **No accidental files.** An absent store or recording root is reported `ABSENT`. It is never
    created (`tickstream_bars.read_snapshot` opens `mode=ro`).
  * **Bounded.** The inventory reads SQL aggregates and manifest lines only. It never decompresses
    a chunk. A manifest above `MAX_MANIFEST_BYTES`, more than `MAX_DATE_DIRS` dates, or a store above
    `MAX_STORE_BYTES` is a typed refusal, not a partial answer.
  * **Evidence states.** `MEASURED` (read from the store), `DECLARED` (said by someone, not checked),
    `UNVERIFIED`, `ABSENT`, `UNAVAILABLE` — never promoted. Private-use rights for TickStream are
    `UNVERIFIED` here: only an explicit owner declaration in the snapshot request moves a snapshot to
    `DECLARED`. Publication rights are always `UNVERIFIED` and the scope is private.

Layering: `dataservices/` — the standard library, `marketdata/`, `config` and `dataservices/`.
"""
from __future__ import annotations

import hashlib
import re
from collections import Counter
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from dataservices import tickstream_bars as tsb
from marketdata.lineage import chunk_digest
from marketdata.recorder import CHUNK, MANIFEST, PART, TORN, dir_name, key_from_dir, live_chunks

PROVIDER = "tickstream"
KIND_VERIFIED = "tickstream_verified_bars"
KIND_RECORDING = "tickstream_recording"
#: Private exploratory research over the same stored rows (`dataservices/research_rest_history.py`).
#: A separate opt-in source class. It never upgrades a stored status or a `tsvb:` snapshot.
KIND_REST_HISTORY = "tickstream_rest_history_research"
REST_HISTORY_LABEL = "Historical REST research source (exploratory)"
REST_HISTORY_WARNING = ("Historical REST research only. Ticks can be missing. No live cross-verification "
                        "was done. Use this data only for exploratory, in-sample research. It gives no "
                        "strategy approval and no live permission.")
ROOTS = ("NQ", "MNQ")
#: The session template the registered strategy uses (`futures_sim/orb_close.py`), restated here
#: because `dataservices/` does not import `futures_sim/`. `tests/test_strategy_studio.py` pins them equal.
SESSION_TEMPLATE = "cme_equity_rth_v1"
SESSION_TZ = ZoneInfo("America/New_York")
SESSION_OPEN, SESSION_CLOSE = time(9, 30), time(16, 0)
BAR_S = 300
CALENDAR_SOURCE = ("cme_equity_rth_v1 weekday template, server-declared. No exchange calendar is "
                   "integrated (a holiday or early close reads as missing data)")

MAX_STORE_BYTES = 2 << 30
MAX_DATE_DIRS = 400
MAX_MANIFEST_BYTES = 4 << 20
MAX_FEEDS = 32
#: Compressed bytes a recording snapshot may verify against its manifest digests.
MAX_RECORDING_VERIFY_BYTES = 256 << 20

_ID = re.compile(r"(tsvb:(NQ|MNQ))|(tsrh:(NQ|MNQ))|(tsrec:[0-9a-f]{20})")
_NS = 1_000_000_000


def _root_dir() -> Path:
    """`<db dir>/marketdata` — where the bar store and the raw recordings live."""
    from config import get_settings
    return Path(get_settings().db_path).parent / "marketdata"


def _store_path() -> Path:
    return tsb.default_path()


def _recording_root() -> Path:
    """`<db dir>/marketdata/raw/tickstream` — the recorder root of the removed NQ collector (MAR-230).

    Its recordings stay on the box, and the Studio still lists them."""
    return _root_dir() / "raw" / dir_name(PROVIDER)


def _iso_s(s: int | None) -> str | None:
    if s is None:
        return None
    return datetime.fromtimestamp(s, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _iso_ns(ns: Any) -> str | None:
    return _iso_s(ns // _NS) if isinstance(ns, int) and not isinstance(ns, bool) else None


def recording_id(feed_key: str) -> str:
    return "tsrec:" + hashlib.sha256(feed_key.encode("utf-8")).hexdigest()[:20]


def valid_source_id(source_id: object) -> bool:
    return isinstance(source_id, str) and _ID.fullmatch(source_id) is not None


# --- the recordings (metadata only) -------------------------------------------------------------- #

def _feed_dirs() -> tuple[list[tuple[str, Path]], str | None]:
    """(feed key, directory) of every recorded TickStream feed, confined to the recorder root."""
    base = _recording_root()
    if not base.is_dir():
        return [], None
    real = base.resolve()
    out = []
    for p in sorted(base.iterdir()):
        if p.is_symlink() or not p.is_dir():
            continue
        try:
            if not p.resolve().is_relative_to(real):
                continue
        except OSError:
            continue
        out.append((key_from_dir(p.name), p))
        if len(out) > MAX_FEEDS:
            return out[:MAX_FEEDS], f"more than {MAX_FEEDS} recorded feeds. The rest are not listed"
    return out, None


def _roots_of(feed_key: str) -> list[str]:
    """The roots a feed key names: `…:future-root:NQ` or `…:feed:MNQ+NQ`."""
    tail = feed_key.rsplit(":", 1)[-1]
    return sorted(r for r in tail.split("+") if r in ROOTS)


def _date_dirs(feed: Path) -> tuple[list[Path], str | None]:
    dirs = []
    real = feed.resolve()
    for p in sorted(feed.iterdir()):
        if p.is_symlink() or not p.is_dir() or not p.resolve().is_relative_to(real):
            continue
        try:
            date.fromisoformat(p.name)
        except ValueError:
            continue
        dirs.append(p)
    if len(dirs) > MAX_DATE_DIRS:
        return dirs, f"more than {MAX_DATE_DIRS} recorded dates"
    return dirs, None


def _recording_facts(feed_key: str, feed: Path) -> dict[str, Any]:
    """Manifest-level facts of one feed: no chunk is decompressed, no path is returned."""
    dirs, too_many = _date_dirs(feed)
    facts: dict[str, Any] = {"dates": [], "active_chunks": 0, "torn_files": 0, "conflicts": 0,
                             "unreadable": 0, "chunks": 0, "records": 0, "compressed_bytes": 0,
                             "blockers": []}
    if too_many:
        facts["blockers"].append({"state": "UNAVAILABLE", "code": "source_too_large", "reason": too_many})
        return facts
    for d in dirs:
        man = d / MANIFEST
        try:
            size = man.stat().st_size if man.is_file() else 0
        except OSError:
            size = 0
        if size > MAX_MANIFEST_BYTES:
            facts["blockers"].append({"state": "UNAVAILABLE", "code": "manifest_too_large",
                                      "reason": f"the {d.name} manifest exceeds {MAX_MANIFEST_BYTES} bytes"})
            continue
        chunks = live_chunks(d) if size else []
        parts = sum(1 for _ in d.glob("*" + PART))
        torn = sum(1 for _ in d.glob("*" + TORN))
        stops = [s.get("reason") for c in chunks for s in c.get("stops", [])]
        facts["active_chunks"] += parts
        facts["torn_files"] += torn
        facts["conflicts"] += sum(1 for c in chunks if c.get("conflict"))
        facts["unreadable"] += sum(1 for c in chunks if c.get("unreadable"))
        facts["chunks"] += len(chunks)
        facts["records"] += sum(int(c.get("records") or 0) for c in chunks)
        facts["compressed_bytes"] += sum(int(c.get("bytes") or 0) for c in chunks)
        firsts = [c["first_recv_ns"] for c in chunks if isinstance(c.get("first_recv_ns"), int)]
        lasts = [c["last_recv_ns"] for c in chunks if isinstance(c.get("last_recv_ns"), int)]
        facts["dates"].append({
            "utc_date": d.name, "chunks": len(chunks), "active_chunks": parts, "torn_files": torn,
            "records": sum(int(c.get("records") or 0) for c in chunks),
            "first_receipt_at": _iso_ns(min(firsts) if firsts else None),
            "last_receipt_at": _iso_ns(max(lasts) if lasts else None),
            "halted_stops": sum(1 for r in stops if str(r or "").startswith("halted"))})
    return facts


def _recording_entry(feed_key: str, feed: Path) -> dict[str, Any]:
    """One feed's entry. A manifest this code cannot read makes THAT feed `UNAVAILABLE` with a typed
    blocker. It never fails the inventory or another source."""
    try:
        facts = _recording_facts(feed_key, feed)
    except Exception as exc:  # noqa: BLE001 — a malformed manifest is unreadable evidence, not a 500
        return {"source_id": recording_id(feed_key), "kind": KIND_RECORDING, "provider": PROVIDER,
                "feed_key": feed_key, "roots": _roots_of(feed_key), "interval": None,
                "admissible": False, "evidence": "UNAVAILABLE", "facts": None, "coverage": None,
                "use_scope": _use_scope(),
                "blockers": [{"state": "UNAVAILABLE", "code": "source_unreadable",
                              "reason": f"a recorder manifest could not be read ({type(exc).__name__})"}]}
    blockers = list(facts.pop("blockers"))
    blockers.append({"state": "UNVERIFIED", "code": "continuity_unproven",
                     "reason": "a live TickStream recording proves no continuity (no sequence numbers are "
                               "documented), so no 5-minute candle from it can be closed"})
    return {"source_id": recording_id(feed_key), "kind": KIND_RECORDING, "provider": PROVIDER,
            "feed_key": feed_key, "roots": _roots_of(feed_key), "interval": None,
            "admissible": False, "evidence": "UNVERIFIED", "facts": facts,
            "coverage": {"first": next((x["first_receipt_at"] for x in facts["dates"] if x["first_receipt_at"]), None),
                         "last": next((x["last_receipt_at"] for x in reversed(facts["dates"])
                                       if x["last_receipt_at"]), None),
                         "basis": "receipt times from the recorder manifests (MEASURED)"},
            "use_scope": _use_scope(), "blockers": blockers}


# --- the verified-bar store (SQL aggregates only) ------------------------------------------------ #

def _use_scope() -> dict[str, Any]:
    return {"scope": "private_owner_research",
            "private_use": {"state": "UNVERIFIED",
                            "reason": "no recorded evidence of TickStream private-use terms. A snapshot needs an "
                                      "explicit owner declaration (DECLARED)"},
            "publication": {"state": "UNVERIFIED", "allowed": False,
                            "reason": "disclosure rights are not verified. Results stay private"}}


def _store_entries() -> list[dict[str, Any]]:
    path = _store_path()
    entries = []
    try:
        present = path.is_file()
        size = path.stat().st_size if present else 0
    except OSError:
        present, size = True, None                   # unreadable metadata: refused below, never absent
    if not present:
        for root in ROOTS:
            entries.append({"source_id": f"tsvb:{root}", "kind": KIND_VERIFIED, "provider": PROVIDER,
                            "roots": [root], "interval": "5m", "admissible": False, "evidence": "ABSENT",
                            "coverage": None, "facts": None, "use_scope": _use_scope(),
                            "blockers": [{"state": "ABSENT", "code": "source_absent",
                                          "reason": "no verified TickStream bar store is recorded on this "
                                                    "deployment (the verified-bar feed is OFF or never ran)"}]})
        return entries
    by_root: dict[str, dict[str, Any]] = {r: {"spans": Counter(), "first": None, "last": None,
                                             "contracts": [], "bars_1m": 0} for r in ROOTS}
    error = None
    if size is None:
        error = ("source_unreadable", "the bar store's file metadata could not be read")
    elif size > MAX_STORE_BYTES:
        error = ("source_too_large", f"the bar store exceeds {MAX_STORE_BYTES} bytes")
    else:
        try:
            with tsb.read_snapshot(path) as store:
                conn = store._connect().conn
                for root, status, n, lo, hi in conn.execute(
                        "SELECT root, status, COUNT(*), MIN(start_s), MAX(end_s) FROM spans "
                        "GROUP BY root, status"):
                    if root not in by_root:
                        continue
                    r = by_root[root]
                    r["spans"][status] = n
                    r["first"] = lo if r["first"] is None else min(r["first"], lo)
                    r["last"] = hi if r["last"] is None else max(r["last"], hi)
                for root in ROOTS:
                    rows = conn.execute("SELECT DISTINCT contract FROM spans WHERE root=? AND contract IS "
                                        "NOT NULL ORDER BY contract LIMIT 12", (root,)).fetchall()
                    by_root[root]["contracts"] = [c for (c,) in rows]
                    by_root[root]["bars_1m"] = conn.execute(
                        "SELECT COUNT(*) FROM bars_1m WHERE root=?", (root,)).fetchone()[0]
        except Exception as exc:  # noqa: BLE001 — a corrupt or foreign file is unavailable, never empty
            error = ("source_unreadable", f"the bar store could not be read ({type(exc).__name__})")
    for root in ROOTS:
        r = by_root[root]
        blockers = []
        if error:
            blockers.append({"state": "UNAVAILABLE", "code": error[0], "reason": error[1]})
        elif not r["spans"]:
            blockers.append({"state": "ABSENT", "code": "no_observations",
                             "reason": f"the bar store holds no decided span for {root}"})
        else:
            if r["spans"].get("failed"):
                blockers.append({"state": "MEASURED", "code": "known_gaps",
                                 "reason": f"{r['spans']['failed']} span(s) failed verification (loss windows)"})
            if r["spans"].get("rest_only"):
                blockers.append({"state": "MEASURED", "code": "rest_only_evidence",
                                 "reason": f"{r['spans']['rest_only']} span(s) are REST-only. A session that "
                                           "needs one is refused, never upgraded"})
        entries.append({
            "source_id": f"tsvb:{root}", "kind": KIND_VERIFIED, "provider": PROVIDER, "roots": [root],
            "interval": "5m", "admissible": not error and bool(r["spans"].get("verified")),
            "evidence": "UNAVAILABLE" if error else "MEASURED" if r["spans"] else "ABSENT",
            "coverage": None if error or not r["spans"] else {
                "first": _iso_s(r["first"]), "last": _iso_s(r["last"]),
                "basis": "decided span bounds read from the bar store (MEASURED). Coverage is not completeness"},
            "facts": None if error else {
                "spans": dict(sorted(r["spans"].items())), "bars_1m": r["bars_1m"],
                "contracts": r["contracts"], "contract_basis": "vendor /symbols declaration re-confirmed "
                                                              "after each verified span"},
            "use_scope": _use_scope(), "blockers": blockers})
    return entries


def _rest_history_entry(verified: dict[str, Any]) -> dict[str, Any]:
    """The REST research view of one root's bar-store entry. It reuses the same SQL aggregates and
    keeps every state distinct. Inventory coverage is metadata. Admission judges the rows later."""
    root = verified["roots"][0]
    facts = verified["facts"]
    spans = facts["spans"] if facts else {}
    return {**verified, "source_id": f"tsrh:{root}", "kind": KIND_REST_HISTORY,
            "admissible": verified["evidence"] == "MEASURED" and bool(spans.get("rest_only") or spans.get("verified")),
            "label": REST_HISTORY_LABEL, "warning": REST_HISTORY_WARNING, "cross_verified": False,
            "facts": facts and {**facts, "contract_basis": "the stored contract and epoch of each span"},
            "blockers": [b for b in verified["blockers"] if b["code"] != "rest_only_evidence"]}


def _research_entries() -> list[dict[str, Any]]:
    verified = _store_entries()
    return verified + [_rest_history_entry(e) for e in verified]


def inventory() -> dict[str, Any]:
    """Every local research source, metadata only. Free, bounded, read-only."""
    sources = _research_entries()
    feeds, more = _feed_dirs()
    for key, path in feeds:
        sources.append(_recording_entry(key, path))
    notes = [more] if more else []
    if not _recording_root().is_dir():
        notes.append("no TickStream recording root on this deployment")
    return {"sources": sources, "notes": notes,
            "basis": "local metadata only: SQL aggregates of the bar store and recorder manifest lines. "
                     "no provider call, no chunk decompressed"}


def resolve(source_id: str) -> dict[str, Any] | None:
    """The inventory entry of `source_id`, by listing — never by building a path from it."""
    if not valid_source_id(source_id):
        return None
    if source_id.startswith(("tsvb:", "tsrh:")):
        return next((e for e in _research_entries() if e["source_id"] == source_id), None)
    for key, path in _feed_dirs()[0]:
        if recording_id(key) == source_id:
            return {**_recording_entry(key, path), "_dir": path}
    return None


# --- snapshot reads ------------------------------------------------------------------------------ #

def session_bounds(day: date) -> tuple[int, int]:
    open_t = datetime.combine(day, SESSION_OPEN, tzinfo=SESSION_TZ)
    close_t = datetime.combine(day, SESSION_CLOSE, tzinfo=SESSION_TZ)
    return int(open_t.timestamp()), int(close_t.timestamp())


def _sha_rows(h: Any, rows: list[dict[str, Any]]) -> None:
    for r in rows:
        h.update(repr(sorted((k, str(v)) for k, v in r.items())).encode("utf-8"))
        h.update(b"\n")


def read_verified_sessions(root: str, days: list[date], *, now_s: int) -> dict[str, Any]:
    """5-minute windows of `root` for each session in `days`, with each window's status from the
    store (`tickstream_bars.read_bars`: closed / closed_rest_only / lossy / ended_unproven /
    roll_partial / forming). All reads share ONE read transaction. `source_revision` hashes every
    span and 1-minute row read, so a later change to the store changes it."""
    path = _store_path()
    if not path.is_file():
        return {"ok": False, "code": "source_absent", "reason": "no verified TickStream bar store is recorded"}
    try:
        size = path.stat().st_size
    except OSError:
        return {"ok": False, "code": "source_unreadable", "reason": "the bar store's file metadata could not be read"}
    if size > MAX_STORE_BYTES:
        return {"ok": False, "code": "source_too_large", "reason": f"the bar store exceeds {MAX_STORE_BYTES} bytes"}
    rev = hashlib.sha256()
    out = []
    try:
        with tsb.read_snapshot(path) as store:
            for day in days:
                lo, hi = session_bounds(day)
                spans = store.spans(root, lo, hi)
                minutes = store.bars(root, lo, hi)
                _sha_rows(rev, spans)
                _sha_rows(rev, minutes)
                windows = tsb.read_bars(store, root, "5m", lo, hi, now_s=now_s)
                out.append({"day": day, "open_s": lo, "close_s": hi, "windows": windows,
                            "spans_read": len(spans), "bars_1m_read": len(minutes)})
    except Exception as exc:  # noqa: BLE001 — a corrupt or foreign file is unavailable, never empty
        return {"ok": False, "code": "source_unreadable",
                "reason": f"the bar store could not be read ({type(exc).__name__})"}
    return {"ok": True, "sessions": out, "source_revision": rev.hexdigest()}


def verify_recording(entry: dict[str, Any]) -> dict[str, Any]:
    """Integrity of a recorded feed before any use: an open chunk (`active`), torn bytes, and every
    closed chunk's digest against its manifest — compressed bytes only, bounded. A recording that
    passes is still refused for research (`continuity_unproven`), but the refusal says which."""
    feed: Path = entry["_dir"]
    facts = entry["facts"]
    if facts is None:
        return {"ok": False, "code": "source_unreadable", "reason": "a recorder manifest could not be read"}
    if facts["active_chunks"]:
        return {"ok": False, "code": "recording_active",
                "reason": f"{facts['active_chunks']} chunk(s) are still open. An active recording is never read"}
    if facts["torn_files"]:
        return {"ok": False, "code": "recording_torn",
                "reason": f"{facts['torn_files']} torn file(s) were kept by crash recovery. The recording is not whole"}
    if facts["conflicts"] or facts["unreadable"]:
        return {"ok": False, "code": "recording_corrupt",
                "reason": "a chunk is indexed as unreadable or in conflict after a crash"}
    if facts["compressed_bytes"] > MAX_RECORDING_VERIFY_BYTES:
        return {"ok": False, "code": "source_too_large",
                "reason": f"the recording exceeds {MAX_RECORDING_VERIFY_BYTES} compressed bytes"}
    try:
        checked = _verify_chunks(feed)
    except Exception as exc:  # noqa: BLE001 — an unreadable manifest or chunk is corrupt evidence
        return {"ok": False, "code": "recording_corrupt",
                "reason": f"a manifest or chunk could not be read ({type(exc).__name__})"}
    if isinstance(checked, str):
        return {"ok": False, "code": "recording_corrupt", "reason": checked}
    return {"ok": True, "chunks_verified": checked}


def _verify_chunks(feed: Path) -> int | str:
    """Every closed chunk's digest against its manifest: the count, or the first fixed reason."""
    dirs, _ = _date_dirs(feed)
    checked = 0
    for d in dirs:
        for e in live_chunks(d):
            name = e.get("file")
            if not isinstance(name, str) or "/" in name or "\\" in name or not name.endswith(CHUNK):
                return "a manifest names an invalid chunk"
            p = d / name
            if p.is_symlink() or not p.is_file():
                return "a chunk named by its manifest is missing"
            if p.stat().st_size != e.get("bytes"):
                return "a chunk's size does not match its manifest"
            if chunk_digest(p.read_bytes()) != e.get("sha256"):
                return "a chunk's sha256 does not match its manifest"
            checked += 1
    return checked


def weekdays(first: date, last: date) -> list[date]:
    out, d = [], first
    while d <= last:
        if d.weekday() < 5:
            out.append(d)
        d += timedelta(days=1)
    return out
