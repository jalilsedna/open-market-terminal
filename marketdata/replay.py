"""Replay — read a recording back, verified, and rebuild the same book states.

`iter_records` walks a feed directory's closed chunks in receipt order, checks each chunk's
`sha256` against its manifest line BEFORE using a byte of it, and yields the records. A digest
mismatch, a missing file, an unreadable chunk, or a chunk recovery flagged as a `conflict` (two
different versions of one chunk after a crash) raises `ChunkCorrupt`; nothing is skipped or chosen
silently. A conflict can be replayed deliberately with `allow_conflicts=True`.

`apply_raw` is the ONE step both paths share: a live collector calls it on each received message,
and `replay` calls it on each recorded one. A message the adapter cannot normalize is reported as
`Outcome.MALFORMED` and leaves the book untouched — the same on both paths, so one bad vendor
message never makes a recording unreplayable. A message that is not a book message at all (a trade
or BBO recorded in the same ordered stream, a definition, a control frame) is one the adapter
returns `None` for: `Outcome.SKIPPED`, book untouched. Replayed events are labelled
`DataState.REPLAY` (the recorded state stays in the lineage header).

A recorded `start` or `disconnect` mark RESETS the book on replay, because the live collector
resets it at the same point: a book cannot be trusted across a lost connection, whatever the next
message's sequence says, and a new recording run starts from an empty book — so a run that ended
without a `disconnect` mark (a crash, an OOM kill) still replays like the live path did.
`reset_at_mark` is that one shared step. No other mark changes the book — a venue reset arrives
as a vendor message and is replayed as one.
"""

from __future__ import annotations

import gzip
import json
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from marketdata.book import BookView
from marketdata.lineage import Mark, chunk_digest
from marketdata.recorder import decode_payload, live_chunks
from marketdata.sequencer import Delta, Outcome, Reset, Sequencer, Snapshot
from marketdata.states import BookState, DataState

Normalizer = Callable[..., Snapshot | Delta | Reset | None]


class ChunkCorrupt(RuntimeError):
    """A recorded chunk does not match its manifest, or is ambiguous. It is never used."""


def chunk_entries(feed_dir: Path) -> list[tuple[Path, dict[str, Any]]]:
    """Every live (non-deleted) chunk of a feed, in receipt order."""
    out = []
    for date_dir in sorted(p for p in Path(feed_dir).iterdir() if p.is_dir()):
        for e in live_chunks(date_dir):
            out.append((date_dir, e))
    out.sort(key=lambda de: (de[1].get("first_recv_ns") or 0, de[0].name, de[1]["file"]))
    return out


def iter_records(feed_dir: Path, *, verify: bool = True, allow_conflicts: bool = False,
                 run_id: str | None = None) -> Iterator[dict[str, Any]]:
    """`run_id` limits the walk to one recording run's chunks (`<run>-<seq>…`, recorder)."""
    for date_dir, entry in chunk_entries(feed_dir):
        name = entry["file"]
        if run_id is not None and not name.startswith(f"{run_id}-"):
            continue
        if entry.get("unreadable"):
            raise ChunkCorrupt(f"{name}: indexed as unreadable")
        if entry.get("conflict") and not allow_conflicts:
            raise ChunkCorrupt(f"{name}: two versions of this chunk survived a crash; "
                               "replay with allow_conflicts=True only after reading both")
        try:
            blob = (date_dir / name).read_bytes()
        except FileNotFoundError as exc:
            raise ChunkCorrupt(f"{name}: missing") from exc
        if verify and chunk_digest(blob) != entry["sha256"]:
            raise ChunkCorrupt(f"{name}: sha256 does not match the manifest")
        try:
            lines = gzip.decompress(blob).split(b"\n")[:-1]
        except (OSError, EOFError) as exc:
            raise ChunkCorrupt(f"{name}: not a readable gzip") from exc
        for raw in lines:
            yield json.loads(raw)


def apply_raw(seq: Sequencer, normalize: Normalizer, raw: Any, *, recv_ns: int | None,
              data_state: DataState) -> Outcome:
    """Normalize one vendor message and feed it to the sequencer — the live and replay step."""
    try:
        item = normalize(raw, recv_ns=recv_ns, data_state=data_state)
    except ValueError:
        seq.stats[Outcome.MALFORMED] += 1
        return Outcome.MALFORMED
    if item is None:
        seq.stats[Outcome.SKIPPED] += 1
        return Outcome.SKIPPED
    return seq.feed(item)


#: Marks at which the book is reset — live, and on replay at the recorded mark.
RESET_MARKS = frozenset({str(Mark.START), str(Mark.DISCONNECT)})


def reset_at_mark(seq: Sequencer, mark: Mark | str, *,
                  recv_ns: int | None = None) -> Outcome:
    """A run started or the connection was lost: the book is reset (live and replay)."""
    if str(mark) not in RESET_MARKS:
        raise ValueError(f"mark {mark!r} does not reset a book")
    return seq.on_reset(Reset(reason=str(mark), recv_ns=recv_ns))


def on_disconnect(seq: Sequencer, *, recv_ns: int | None = None) -> Outcome:
    """The connection was lost: the book is reset (live and replay, at the recorded mark)."""
    return reset_at_mark(seq, Mark.DISCONNECT, recv_ns=recv_ns)


@dataclass(frozen=True)
class Step:
    """One replayed raw message: what the sequencer did, and the book afterwards."""

    recv_ns: int | None
    outcome: Outcome
    state: BookState
    digest: str


def replay(feed_dir: Path, *, book: BookView, rules: Any, normalize: Normalizer,
           sequencer_kwargs: dict[str, Any] | None = None,
           allow_conflicts: bool = False) -> Iterator[Step]:
    """Rebuild `book` from a recording; yield one `Step` per raw record and per `start` /
    `disconnect` mark (the reset the live path made at that point)."""
    seq = Sequencer(book, rules, **(sequencer_kwargs or {}))
    for rec in iter_records(feed_dir, allow_conflicts=allow_conflicts):
        if rec.get("kind") == "mark" and rec.get("mark") in RESET_MARKS:
            outcome = reset_at_mark(seq, rec["mark"], recv_ns=rec.get("recv_ns"))
            yield Step(rec.get("recv_ns"), outcome, seq.state, book.digest())
            continue
        if rec.get("kind") != "raw":
            continue
        outcome = apply_raw(seq, normalize, decode_payload(rec["payload"]),
                            recv_ns=rec.get("recv_ns"), data_state=DataState.REPLAY)
        yield Step(rec.get("recv_ns"), outcome, seq.state, book.digest())
