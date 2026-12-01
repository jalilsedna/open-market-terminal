"""The quota charge that a router makes before an expensive call.

Public version. It applies no limit. It does not call `services/metering.py`, so it records no charge:

- `charge` always lets the call go ahead.
- `metered_call` calls the function and returns its result.

The router code stays the same as in the private repository.
A quota is not a permission. Authorization stays in `app/permissions.py`.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from fastapi import Request

from app.schemas import Envelope


def charge(request: Request, capability: str, *, cost: int = 1) -> Envelope | None:
    """Return None, because this module applies no limit. The call goes ahead."""
    return None


def allowed(request: Request, capability: str, *, cost: int = 1) -> bool:
    """Return True, because this module applies no limit."""
    return charge(request, capability, cost=cost) is None


def metered_call(request: Request, capability: str, func: Callable[..., Any],
                 *args: Any, _cost: int = 1, _will_compute: bool | None = None,
                 _failed: Callable[[Any], bool] | None = None,
                 **kwargs: Any) -> tuple[Envelope | None, Any]:
    """Call `func` and return `(None, result)`.

    The underscore arguments match the private signature. They have no effect here.
    """
    refused = charge(request, capability, cost=_cost)
    if refused:
        return refused, None
    return None, func(*args, **kwargs)
