"""Turn a caught exception into an OPERATOR-facing reason — the last step of degrading.

CLAUDE.md's error-handling rule: *"Never expose internals. A `reason` is a short human note,
not a stack trace, a file path, or a secret. Log the detail server-side; return the summary."*

The watchlist rows were formatting `f"{type(exc).__name__}: {exc}"` straight into the
dashboard's main table, so the operator's primary view read `ModuleNotFoundError: No module
named 'openbb'` and a "key not set" error on thirteen rows (found 2026-07-30 by
rendering the UI for the first time). Besides being unreadable, a provider exception message
can carry the request URL — i.e. the API key — and must never reach a surface.

Use `reason(exc)` wherever a caught exception becomes a user-visible `error`/`reason` string.
The full exception, with traceback, goes to the log.
"""

from __future__ import annotations

import logging

from circuit import CircuitOpen
from marketdata import provider_state

_log = logging.getLogger(__name__)

# Short, honest, actionable-where-it-can-be. Deliberately NOT parameterized by provider name:
# which provider was tried is a chain detail, and /doctor is where that belongs.
_NOT_CONFIGURED = "provider not configured — add the key in Settings"
_DATA_LAYER = "data layer unavailable"
_BREAKER = "provider paused after repeated failures"
_TIMEOUT = "provider timed out"
_UNAVAILABLE = "provider unavailable"
_NO_DATA = "no data for this symbol"

#: A typed provider refusal carries a `kind` (`dataservices/price_history.HistoryUnavailable`). The
#: three negatives `docs/openbb-removal.md` §D.3 keeps apart — not configured, not ENTITLED, not
#: HEALTHY — each tell the operator to do something different, so they must not collapse into one
#: "provider unavailable" on the surface.
_BY_KIND = {
    "not_configured": _NOT_CONFIGURED,
    "credentials_rejected": "provider rejected the key — check it in Settings",
    "entitlement": "not included in the provider plan for this symbol or interval",
    "rate_limited": "provider rate limit reached — retry shortly",
    "timeout": _TIMEOUT,
    "unsupported_interval": "this interval is not served for this symbol",
    "interval_mismatch": "provider returned a different interval than requested",
    "malformed": "provider returned unusable data",
    "refused": "provider refused the request",
    # The owner DECLARED the subscription lapsed (a `*_status` setting, brief 74): no request was made. The
    # one wording lives in `marketdata/provider_state.py`; an unparseable setting fails closed.
    "not_renewed": provider_state.NOT_RENEWED_REASON,
    "invalid": provider_state.INVALID_REASON,
    # The owner RETIRED the only provider of this read (brief 76 R6): its code is gone, nothing is asked.
    provider_state.RETIRED: provider_state.RETIRED_REASON,
    # Crypto USD history comes from one approved venue only (`dataservices/market.py`
    # `crypto_history`, `docs/defects.md` §7 item 55; daily: Coinbase Exchange, MAR-215): nothing
    # else is substituted.
    "venue_unavailable": ("not available on the approved USD venue — no other venue or "
                          "stablecoin quote is substituted"),
    "identity_mismatch": ("the provider did not prove it served this instrument (pair, venue, "
                          "quote currency, interval) — not used"),
    # Daily FX/metals history is validated like the stored series (`dataservices/market.py`
    # `fx_history`, `docs/defects.md` §7 item 57): a defect with no clean window long enough.
    # Crypto history carrying a NaN or infinite price (§7 item 60), or a daily answer failing a
    # date, duplicate, OHLC or gap check (§7 item 62), is refused outright.
    "history_invalid": ("the provider's daily history failed validation (a non-finite price, or a "
                        "date, duplicate, OHLC or gap check; for FX/metals, with no clean window "
                        "long enough) — not used"),
    # A curve whose contract levels are not all from one current session (`providers/cboe/vx.py`; the
    # Databento VX route's `stale` too): a frozen level of an expired contract is never priced.
    "stale": "the provider's newest data is too old or from mixed sessions — not used",
    "missing_tenor": "a required contract has no price for the session — the curve is not built",
    "invalid_price": "the provider returned a missing or non-positive price — not used",
}


class UserFacingError(ValueError):
    """A refusal whose message was WRITTEN for the person reading the response.

    The one exception type whose `str()` may reach a client verbatim (`app/errors.py`). Raise it
    with a deliberate, fixed-shape message ("unknown instrument 'X'; add it to the registry
    first"), never with another exception's text — `UserFacingError(str(exc))` launders a
    provider message (which can carry a URL, a path or a key) into a trusted one. Everything that
    is not one of these reaches the client as a fixed reason, with the detail in the log.

    It subclasses `ValueError` so every existing `except ValueError` caller keeps catching it.
    """


def provider_failure(exc: BaseException) -> bool:
    """True when `exc` is a provider failing to serve a read, not a defect in our code.

    Recognised by contract, never by importing the adapter layer (the legacy-edge ratchet,
    `tests/obb_layer_edge_baseline.py`): a typed refusal (`HistoryUnavailable`, whose `kind` is the
    classification), the breaker's `CircuitOpen`, a missing key (the `*Disabled` convention `reason`
    reads too), or an owned adapter's request error — `TwelveDataError`, `FredError`, …
    each carry `status` and `transport`, the attributes callers classify on. Anything else (`KeyError`,
    `TypeError`, a bare `RuntimeError`) is False: a reader that degrades on this predicate re-raises
    it, so a programming error still surfaces (`docs/defects.md` §7 item 54)."""
    if isinstance(exc, CircuitOpen):
        return True
    if isinstance(getattr(exc, "kind", None), str):
        return True
    if type(exc).__name__.endswith("Disabled"):
        return True
    return hasattr(exc, "status") and hasattr(exc, "transport")


def reason(exc: BaseException, *, label: str = "") -> str:
    """A short, internals-free note for a failed read. Logs the real detail server-side.

    `label` names the read in the log line (e.g. the symbol) — it never reaches the surface.
    A `UserFacingError` is the one exception whose message IS the note: it passes through.
    """
    if isinstance(exc, UserFacingError):
        return str(exc)
    # A data-layer refusal that declares `user_facing = True` wrote its message AS the note (no path, key or
    # payload; e.g. `dataservices/tickstream_daily.NoDailySeries`): it passes through like `UserFacingError`.
    if getattr(exc, "user_facing", False) is True:
        return str(exc)
    kind = getattr(exc, "kind", None)
    typed = isinstance(kind, str) and kind in _BY_KIND
    # A typed refusal — any exception whose own `kind` is a key of `_BY_KIND`, not only
    # `HistoryUnavailable` — is the provider's answer, already classified: its message names the
    # read and the kind, so a traceback adds only noise (the 2026-10-22 nightly equity leg logged
    # three, for three handled HTTP 429s; §7 item 56). Anything else keeps its traceback: that is
    # how a code failure stays visible. `exc_info=exc`, not True: True reads the AMBIENT exception,
    # so a call from outside an `except` block logs a useless "NoneType: None" instead of this
    # exception's traceback.
    _log.warning("degraded read%s: %s", f" [{label}]" if label else "", exc,
                 exc_info=None if typed else exc)

    # A missing key is the one case the operator can act on, so say so. The `*Disabled`
    # convention marks it across providers (AlpacaDisabled, LlmDisabled).
    if type(exc).__name__.endswith("Disabled"):
        return _NOT_CONFIGURED
    if typed:
        return _BY_KIND[kind]
    if isinstance(exc, CircuitOpen):
        return _BREAKER
    if isinstance(exc, ImportError):        # covers ModuleNotFoundError
        return _DATA_LAYER
    if isinstance(exc, TimeoutError):
        return _TIMEOUT
    if isinstance(exc, (ValueError, KeyError, IndexError)):
        # Our own normalizers raise these when a series comes back short or malformed —
        # a data shape problem for THIS symbol, not a dead provider.
        return _NO_DATA
    return _UNAVAILABLE
