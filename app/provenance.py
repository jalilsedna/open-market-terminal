"""Envelope `provider` labels read from what SERVED the answer (`docs/defects.md` §7 item 76).

History-derived routes hard-coded the provider they were written for, so an answer
served by Twelve Data or stored history kept naming a retired provider. Their services now report
the providers that served the rows they used (`providers`, read off the rows' `_provider` stamp by
`services.custom_watchlist.served_providers`); these labels name those, never a configured or retired
provider. Unstamped rows claim nothing — the `/pairs` convention.
"""

from __future__ import annotations

from collections.abc import Iterable


def row_providers(rows: object) -> list[str]:
    """The distinct `providers` reported by the rows of a per-instrument answer (a dict of rows)."""
    if not isinstance(rows, dict):
        return []
    return sorted({p for row in rows.values() if isinstance(row, dict)
                   for p in (row.get("providers") or []) if p})


def derived(providers: Iterable[str] | None, *tools: str) -> str:
    """`derived (<providers that served> + <tools>)`; `derived` alone when neither is known."""
    parts = [*sorted({p for p in (providers or ()) if p}), *tools]
    return f"derived ({' + '.join(parts)})" if parts else "derived"


def served(providers: Iterable[str] | None) -> str:
    """The providers that served the rows, or a plain statement that none did."""
    names = sorted({p for p in (providers or ()) if p})
    return " + ".join(names) if names else "none — no row names a serving provider"


def unattributed(rows: object) -> int:
    """How many answered rows carry no serving provider (unstamped series, or rows cached before
    the stamp existed) — counted, never filled in from a configured or proxy provider."""
    if not isinstance(rows, dict):
        return 0
    return sum(1 for row in rows.values()
               if isinstance(row, dict) and row.get("ok") is not False and not row.get("providers"))


def served_rows(rows: object) -> str:
    """`served` over a per-instrument answer, saying how many answered rows name no provider."""
    label = served(row_providers(rows))
    n = unattributed(rows)
    if n and not label.startswith("none"):
        return f"{label} · {n} row{'s' if n != 1 else ''} with no recorded provider"
    return label
