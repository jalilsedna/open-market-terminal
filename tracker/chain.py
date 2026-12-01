"""Tamper-evident hash chain for the outcome ledger.

**Why this exists.** The track record is the product (`docs/vision.md` §3): what is sold is
not predictions but an honest, unbroken record. A ledger that could have been edited after
the fact is worth nothing the moment a customer — or a regulator — asks. So every lifecycle
event is appended with a hash over (its own content + the previous event's hash). Changing
any historical row, or deleting one from the middle, breaks every hash after it and
`verify()` reports the first break by sequence number.

**What this does and does not prove.** It proves *internal consistency*: nobody edited a row
in place, dropped one, or reordered the log without also rewriting everything downstream. It
does NOT prove the chain was not rebuilt wholesale by someone with write access to the whole
table. Third-party notarization (publishing the head hash somewhere append-only) is the
upgrade that closes that gap, and the head hash is exposed precisely so it can be published
later — but do not overclaim this in customer-facing copy. It is "the ledger has not been
edited", not "the ledger cannot be forged".

Pure and I/O-free: the caller supplies rows and persists them.
"""
from __future__ import annotations

import hashlib
import json

# The chain's origin. A first event links to this, so an empty ledger has a well-defined head
# and "the chain starts here" is itself verifiable rather than implicit.
GENESIS = "0" * 64


def canonical(payload: dict) -> str:
    """Deterministic JSON for hashing: sorted keys, no incidental whitespace, non-JSON values
    stringified. The same logical payload must always produce the same bytes on every Python
    version and every machine — otherwise a re-verification of an untouched ledger would fail
    and the tamper signal would be worthless."""
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str,
                      ensure_ascii=True)


def event_hash(seq: int, prev_hash: str, body: dict) -> str:
    """The hash for one event: sha256 over its sequence, the previous hash, and its canonical
    body. `seq` and `prev_hash` are inside the digest (not merely alongside it) so neither a
    reorder nor a re-link can be hidden."""
    material = f"{int(seq)}|{prev_hash or GENESIS}|{canonical(body)}"
    return hashlib.sha256(material.encode("utf-8")).hexdigest()


def link(seq: int, prev_hash: str | None, body: dict) -> dict:
    """Build the persistable chain fields for the next event. The caller stores `prev_hash`
    and `hash` beside the body it already keeps."""
    prev = prev_hash or GENESIS
    return {"seq": int(seq), "prev_hash": prev, "hash": event_hash(seq, prev, body)}


def verify(rows: list[dict], *, body_of=None) -> dict:
    """Walk an ordered event list and re-derive every hash.

    `rows` must be in ascending `seq` order, each carrying `seq`, `prev_hash`, `hash` and the
    fields the body is built from. `body_of(row) -> dict` extracts the hashed body; the
    default treats the row's `body` key as the body.

    Returns `{ok, length, head, broken_at, reason}`. `broken_at` is the **first** offending
    `seq` (None when clean) — first, not all, because everything after a break is
    unverifiable by construction and listing it as separately broken would overstate the
    damage. An empty ledger is `ok` with `head = GENESIS`: no events is a valid state, and
    reporting it as broken would cry wolf on every fresh install.
    """
    extract = body_of or (lambda r: r.get("body") or {})
    prev = GENESIS
    expected_seq = 1
    for row in rows:
        seq = row.get("seq")
        if seq != expected_seq:
            return {"ok": False, "length": len(rows), "head": prev, "broken_at": seq,
                    "reason": f"sequence gap: expected {expected_seq}, found {seq}"}
        if (row.get("prev_hash") or GENESIS) != prev:
            return {"ok": False, "length": len(rows), "head": prev, "broken_at": seq,
                    "reason": "prev_hash does not match the previous event's hash"}
        recomputed = event_hash(seq, prev, extract(row))
        if recomputed != row.get("hash"):
            return {"ok": False, "length": len(rows), "head": prev, "broken_at": seq,
                    "reason": "content does not match its recorded hash (row was altered)"}
        prev = row["hash"]
        expected_seq += 1
    return {"ok": True, "length": len(rows), "head": prev, "broken_at": None, "reason": None}
