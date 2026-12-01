"""Turn an exception that a router caught into a safe message for the client.

Public version. It follows the private version:

- A curated exception holds a message written for the client. That message passes through.
  The curated types are `UserFacingError` (`services/degrade.py`), `AdmissionClosed`
  (`services/jobs.py`) and `CurveUnavailable` (`services/term_structure.py`).
- Any other exception goes to the log with a short reference. The client gets a fixed message
  with that reference. A 5xx never carries exception text.
- A degraded read gets the fixed note of `degrade.reason`.

One difference: a missing provider key gives a note that starts with "missing", never zero.
The key is missing when the exception class name ends with `Disabled`, or when its `kind`
is "not_configured".
"""

from __future__ import annotations

import logging
import secrets

from fastapi import HTTPException

from services import degrade
from services.degrade import UserFacingError
from services.jobs import AdmissionClosed
from services.term_structure import CurveUnavailable

log = logging.getLogger(__name__)

#: The exceptions whose message was written for the client, as in the private version.
_USER_FACING: tuple[type[BaseException], ...] = (UserFacingError, AdmissionClosed, CurveUnavailable)

REQUEST_FAILED = "request could not be processed"
INTERNAL = "internal error"
MISSING_KEY = "missing: provider not configured, add the key in Settings"


def is_user_facing(exc: BaseException) -> bool:
    """Return True when the message of `exc` was written for the client."""
    return isinstance(exc, _USER_FACING)


def missing(exc: ImportError) -> str:
    """Return "missing: <module>" for an import that failed. Name the module that is absent.

    For `from services import degrade`, Python sets `name` to "services" and `name_from` to
    "degrade". The result is then "missing: services.degrade".
    """
    name_from = getattr(exc, "name_from", None)
    name = f"{exc.name}.{name_from}" if exc.name and name_from else (exc.name or "unknown")
    return f"missing: {name}"


def _ref() -> str:
    return secrets.token_hex(4)


def _key_missing(exc: BaseException) -> bool:
    """Return True when `exc` says that the provider key is not set."""
    return type(exc).__name__.endswith("Disabled") or getattr(exc, "kind", None) == "not_configured"


def client_error(exc: BaseException, *, status_code: int = 400, label: str = "") -> HTTPException:
    """Return a 4xx for a refused request. Never put internal text in it."""
    if is_user_facing(exc):
        return HTTPException(status_code=status_code, detail=str(exc))
    ref = _ref()
    log.warning("request refused [ref %s]%s: %s", ref, f" [{label}]" if label else "", exc,
                exc_info=exc)
    return HTTPException(status_code=status_code, detail=f"{REQUEST_FAILED} - ref {ref}")


def internal_error(exc: BaseException, *, label: str = "") -> HTTPException:
    """Return a 500 with no exception text. The detail and the traceback go to the log."""
    ref = _ref()
    log.error("internal error [ref %s]%s: %s", ref, f" [{label}]" if label else "", exc,
              exc_info=exc)
    return HTTPException(status_code=500, detail=f"{INTERNAL} - ref {ref}")


def degraded(exc: BaseException, *, label: str = "") -> str:
    """Return the `error` text of a degraded envelope. `degrade.reason` logs the detail."""
    if is_user_facing(exc):
        return str(exc)
    note = degrade.reason(exc, label=label)
    return MISSING_KEY if _key_missing(exc) else note
