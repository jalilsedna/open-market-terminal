"""Scrub credentials out of log records before anything writes them.

🔴 THIS IS A REAL LEAK THAT HAPPENED, NOT A PRECAUTION. `httpx` logs every request URL at INFO,
and providers put API keys in the QUERY STRING (`?apikey=`, FRED `?api_key=`,
`?apiKey=`). So each provider call wrote a live key into the container logs — where the operator
found it, pasted a log excerpt into a chat to debug something unrelated, and disclosed the key.
Nothing in our code chose to log a secret; the leak was a side effect of a dependency's INFO
logging, which is exactly why nobody noticed.

Two layers, because either alone is insufficient:

  * **Quiet the HTTP client loggers** (`app.main`) — removes the noisy URL lines at source.
  * **This filter** — because a level change only moves the problem: anything logging a URL at
    WARNING/ERROR, a new dependency, or a traceback containing a request would leak again. The
    redaction is the guarantee; the level is the tidiness.

The repo already holds the matching rule for responses ("never expose internals — a `reason` is a
short human note, not a stack trace, a file path, or a secret"). A log line deserves the same rule.
"""

from __future__ import annotations

import logging
import re

#: Query-string parameter names whose VALUE is a credential. Matched case-insensitively.
#:
#: `key` is included even though it is generic: under-redaction discloses a live credential, while
#: over-redaction costs a debugging detail. When those are the two errors available, take the
#: second one.
_SECRET_PARAMS = (
    "apikey", "api_key", "apiKey", "key",
    "token", "access_token", "auth_token", "authtoken",
    "secret", "client_secret", "password", "pwd", "passwd",
)

_QUERY_RE = re.compile(
    r"(?i)\b(" + "|".join(re.escape(p) for p in _SECRET_PARAMS) + r")=([^&\s\"'>\\]+)"
)

#: `Authorization: Bearer <token>` — our own per-user API keys travel this way, so a logged
#: request header would disclose one.
_BEARER_RE = re.compile(r"(?i)\b(bearer|basic)\s+([A-Za-z0-9._\-+/=]{6,})")

_REDACTED = "***REDACTED***"


def redact(text: str) -> str:
    """Replace credential VALUES in `text`, keeping the parameter name so the line stays useful.

    `…?apikey=abc123&symbol=EURUSD` → `…?apikey=***REDACTED***&symbol=EURUSD`. The symbol, the
    endpoint and the status code all survive — only the secret goes.
    """
    if not text:
        return text
    text = _QUERY_RE.sub(lambda m: f"{m.group(1)}={_REDACTED}", text)
    return _BEARER_RE.sub(lambda m: f"{m.group(1)} {_REDACTED}", text)


#: Written instead of text that could not be formatted, rendered or redacted. The record keeps its
#: place in the log; the raw text it carried is never written.
_WITHHELD_MESSAGE = "[log message withheld: it could not be formatted for redaction]"
_WITHHELD_TRACEBACK = "[traceback withheld: it could not be rendered or redacted]"
_WITHHELD_STACK = "[stack withheld: it could not be redacted]"

#: The stdlib's own rendering, the one a handler's Formatter would produce, so a traceback without
#: a secret is unchanged. Checked 2026-10-15 for every handler `install()` covers: no formatter in
#: this repo overrides `formatException`, and uvicorn 0.40.0 (the pinned version) overrides only
#: `formatMessage`. openbb-core 1.6.13's `FormatterWithExceptions` does override it, but its
#: handlers sit on the non-propagating `openbb.logging_service` logger, which `install()` never
#: covers — so this filter never meets that formatter, and its output is unchanged.
_TRACEBACK_FORMATTER = logging.Formatter()


class SecretRedactingFilter(logging.Filter):
    """Rewrites a record's message, traceback and stack in place. Never drops a record —
    redaction, not suppression.

    ⚠️ Installed on HANDLERS, not loggers. A filter attached to a logger only sees records logged
    directly to it; records propagating up from child loggers (`httpx`, `openbb`, …) skip ancestor
    logger filters entirely and would leak straight past. Handlers see everything that reaches
    them, which is the whole point.

    🔴 THE TRACEBACK IS RENDERED HERE, NOT LEFT TO THE HANDLER (brief 58 PR2, 2026-10-15). A plain
    `logger.exception(...)` carries `exc_info`; the stdlib Formatter renders `exc_text` only AFTER
    the filters run, so the FIRST handler printed the traceback raw (its cached text was then
    scrubbed for the handlers after it). Anything that cannot be formatted, rendered or redacted is
    replaced by a fixed placeholder rather than written raw.
    """

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            message = record.getMessage()
        except Exception:  # noqa: BLE001 — a malformed record must never break logging itself
            message = None
        try:
            if message is None:
                # The handler would fail formatting it too, and `Handler.handleError` then prints
                # the raw template AND arguments to stderr: write the fixed placeholder instead.
                record.msg, record.args = _WITHHELD_MESSAGE, ()
            else:
                redacted = redact(message)
                if redacted != message:
                    # Collapse to a formatted message: args are already interpolated above, and
                    # leaving them would re-expand the unredacted originals at handler-format time.
                    record.msg = redacted
                    record.args = ()
        except Exception:  # noqa: BLE001
            record.msg, record.args = _WITHHELD_MESSAGE, ()
        try:
            if record.exc_info and not record.exc_text:
                record.exc_text = _TRACEBACK_FORMATTER.formatException(record.exc_info)
            if record.exc_text:
                record.exc_text = redact(record.exc_text)
        except Exception:  # noqa: BLE001
            # A non-empty `exc_text` stops the Formatter re-rendering `exc_info`; dropping
            # `exc_info` stops anything else from doing so.
            record.exc_text, record.exc_info = _WITHHELD_TRACEBACK, None
        try:
            if record.stack_info:
                record.stack_info = redact(record.stack_info)
        except Exception:  # noqa: BLE001
            record.stack_info = _WITHHELD_STACK
        return True


#: The HTTP client loggers that print every request URL at INFO. Providers put API keys in the
#: query string, so at INFO each of these writes a live key into whatever captures the output.
URL_LOGGERS = ("httpx", "httpcore", "httpcore.http11", "httpcore.connection")


def quiet_url_loggers() -> None:
    """Raise the URL-logging HTTP clients to WARNING: real failures stay visible, the per-request
    URL lines go. Tidiness only; `install` is the guarantee."""
    for name in URL_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)


def configure_cli(level: int = logging.INFO, fmt: str = "%(message)s") -> None:
    """Logging for an OFFLINE command (`python -m services.equity_ingest` and the other ingests): the
    same two guards `app.main` installs at startup, which a separate process never inherits.

    🔴 THE SECOND TIME THIS LEAKED (2026-10-07). The ingests ran their own `logging.basicConfig`
    at INFO with neither guard, so `deploy/refresh-data.sh` printed `?apikey=<live key>` on
    every provider call — to the operator's terminal, and to journald under the nightly timer.
    Every offline entry point configures logging HERE, never with a bare `basicConfig`."""
    logging.basicConfig(level=level, format=fmt)
    quiet_url_loggers()
    install()


def install(logger: logging.Logger | None = None) -> int:
    """Attach the filter to every handler reachable from `logger` (root by default).

    Idempotent — a handler never gets two copies. Returns how many handlers were newly covered,
    so startup can log the fact without guessing.

    🔴 AND THE HANDLER OF LAST RESORT (brief 58 PR2, owner decision 2026-10-15, option a). Nothing
    in the app gives the ROOT logger a handler and uvicorn configures only its own loggers, so a
    record from `app.errors` or `services.*` finds no handler and goes to `logging.lastResort`
    (stderr, WARNING and up) — which no filter covered, message or traceback.
    """
    root = logger or logging.getLogger()
    targets = list(root.handlers)
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access", "precache"):
        targets.extend(logging.getLogger(name).handlers)
    if logging.lastResort is not None:
        targets.append(logging.lastResort)

    added = 0
    for handler in targets:
        if any(isinstance(f, SecretRedactingFilter) for f in handler.filters):
            continue
        handler.addFilter(SecretRedactingFilter())
        added += 1
    return added
