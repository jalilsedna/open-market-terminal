"""Lineage — where a recorded byte came from, and proof it was not changed since.

Every recorded chunk starts with a `Lineage` header (`marketdata.recorder`), so a file found on
disk alone says which source, which code, which contract version, which run and which data state
produced it. Control marks (`Mark`) are written INTO the record stream at the moment they happen
— a snapshot, a reset, a gap, a roll — so a replay sees the same discontinuities the live
process saw, in the same order.

`sanitize_metadata` is applied to every subscription/request description before it is stored or
logged: a recorded file is evidence that may be shared, and it must never carry a credential.
"""

from __future__ import annotations

import hashlib
import re
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from marketdata.identity import CONTRACT_VERSION
from marketdata.states import DataState

REDACTED = "[redacted]"

#: Words that make a key name a credential. A key is split into words (`vendor_api_key` →
#: vendor/api/key, `X-API-KEY` → x/api/key, `sessionToken` → session/token) and redacted when
#: ANY word is here — so `instrument_key` is redacted too unless it is in `_SAFE_KEYS`. Matching
#: whole words, not substrings, keeps `session: "RTH"` and `keys_per_level` readable.
_SECRET_WORDS = frozenset({
    "key", "apikey", "secret", "token", "password", "passwd", "pwd", "passphrase", "auth",
    "authorization", "signature", "sig", "cookie", "credential", "credentials", "bearer",
    "sessionid", "otp", "pin"})

#: Key names that contain a secret word but are known not to be secrets.
_SAFE_KEYS = frozenset({"instrument_key", "instrument_keys"})

_WORD = re.compile(r"[A-Z]+(?![a-z])|[A-Z]?[a-z]+|\d+")

#: A secret-shaped query parameter inside a URL value (`?apiKey=…`, `&token=…`). Substring
#: matching here: a URL parameter is rarely a field we need to read back.
_SECRET_QUERY = re.compile(
    r"([?&][^=&#]*(?:key|secret|token|passw|pwd|auth|signature|sig)[^=&#]*=)[^&#]*",
    re.IGNORECASE)


def _is_secret_key(key: str) -> bool:
    if key.lower() in _SAFE_KEYS:
        return False
    words = [w.lower() for w in _WORD.findall(key)]
    if any(w in _SECRET_WORDS for w in words):
        return True
    return "session" in words and "id" in words


class Mark(StrEnum):
    """A discontinuity written into the record stream when it happens."""

    START = "start"            # a recording run began
    SNAPSHOT = "snapshot"      # a full book snapshot follows / was applied
    RESET = "reset"            # the venue reset the book (IBKR error 317, Bybit reset)
    GAP = "gap"                # a sequence gap was detected; the book is invalid until resync
    RESYNC = "resync"          # the book is valid again after a snapshot
    ROLL = "roll"              # the front contract changed; the old book was closed
    DISCONNECT = "disconnect"
    RECONNECT = "reconnect"
    IDENTITY_UNVERIFIED = "identity_unverified"  # an identity read failed; contract unverified
    STOP = "stop"              # a recording run ended cleanly


def new_run_id() -> str:
    """A random run id. Not derived from time or host, so it leaks neither."""
    return uuid.uuid4().hex


#: A credential inside a free-text value: `Bearer <tok>`, `Basic <b64>`, `Authorization: <x>`,
#: `--api-key <x>` / `--token=<x>`, `apiKey=<x>` outside a URL.
_SECRET_VALUE = re.compile(
    r"((?:\bbearer|\bbasic)\s+|\bauthorization\s*[:=]\s*(?:bearer\s+|basic\s+)?|"
    r"--?[\w-]*(?:key|token|secret|password|passwd)[\w-]*(?:\s+|=)|"
    r"\b[\w-]*(?:api_?key|token|secret|password|passwd)[\w-]*\s*[:=]\s*)[^\s&#,;\"']+",
    re.IGNORECASE)


def _scrub_string(value: str) -> str:
    try:
        parts = urlsplit(value)
    except ValueError:
        parts = None
    if parts is not None and parts.scheme and parts.netloc and ("@" in parts.netloc):
        host = parts.netloc.rsplit("@", 1)[1]
        value = urlunsplit((parts.scheme, f"{REDACTED}@{host}", parts.path, parts.query,
                            parts.fragment))
    value = _SECRET_QUERY.sub(lambda m: m.group(1) + REDACTED, value)
    return _SECRET_VALUE.sub(lambda m: m.group(1) + REDACTED, value)


def sanitize_metadata(meta: Any) -> Any:
    """A copy of `meta` with every credential-shaped value replaced by `[redacted]`.

    Recurses through mappings and lists. Redacts by KEY name (any word of the key in
    `_SECRET_WORDS`) and, inside string values, URL user-info, secret-shaped query parameters and
    credential-shaped text (`Bearer …`, `Authorization: …`, `--api-key …`, `token=…`).

    ⚠️ It recognises SHAPES, so it is a safety net, not a guarantee: a bare secret under an
    innocuous key with no tell-tale prefix (`{"x": "abc123"}`) is not detected. Callers pass the
    subscription DESCRIPTION (instruments, rows, schema), never a credential, and this catches the
    mistakes. A key that merely looks like a secret is redacted too (fail closed on names).
    """
    if isinstance(meta, Mapping):
        out: dict[str, Any] = {}
        for k, v in meta.items():
            ks = str(k)
            out[ks] = REDACTED if _is_secret_key(ks) else sanitize_metadata(v)
        return out
    if isinstance(meta, (list, tuple)):
        return [sanitize_metadata(v) for v in meta]
    if isinstance(meta, str):
        return _scrub_string(meta)
    if meta is None or isinstance(meta, (bool, int, float)):
        return meta
    return _scrub_string(str(meta))


def chunk_digest(data: bytes) -> str:
    """`sha256:<hex>` of `data` — the per-chunk integrity check written to the index."""
    return "sha256:" + hashlib.sha256(data).hexdigest()


@dataclass(frozen=True)
class Lineage:
    """The header of every recorded chunk. `subscription` is sanitized on construction.

    `contract_version` is None for a record that never stated one — it is NOT assumed current.
    A record written by a NEWER contract than this code knows is refused, not half-read.
    """

    source: str                          # provider, as in `Instrument.provider`
    instrument_key: str
    data_state: DataState
    run_id: str
    source_version: str | None = None    # vendor SDK / API version, when known
    code_version: str | None = None      # this repo's commit, when known
    contract_version: int | None = CONTRACT_VERSION
    subscription: Mapping[str, Any] = field(default_factory=dict)

    # Holds a dict, so it is deliberately unhashable (equality still works).
    __hash__ = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        if not self.source or not self.instrument_key or not self.run_id:
            raise ValueError("source, instrument_key and run_id are required")
        if self.contract_version is not None and self.contract_version > CONTRACT_VERSION:
            raise ValueError(f"contract_version {self.contract_version} is newer than this "
                             f"code's {CONTRACT_VERSION}")
        object.__setattr__(self, "data_state", DataState(self.data_state))
        object.__setattr__(self, "subscription", sanitize_metadata(dict(self.subscription)))

    def to_record(self) -> dict[str, Any]:
        return {
            "source": self.source,
            "instrument_key": self.instrument_key,
            "data_state": str(self.data_state),
            "run_id": self.run_id,
            "source_version": self.source_version,
            "code_version": self.code_version,
            "contract_version": self.contract_version,
            "subscription": dict(self.subscription),
        }

    @classmethod
    def from_record(cls, rec: Mapping[str, Any]) -> Lineage:
        return cls(
            source=rec["source"],
            instrument_key=rec["instrument_key"],
            data_state=DataState(rec["data_state"]),
            run_id=rec["run_id"],
            source_version=rec.get("source_version"),
            code_version=rec.get("code_version"),
            contract_version=(None if rec.get("contract_version") is None
                              else int(rec["contract_version"])),
            subscription=rec.get("subscription") or {},
        )
