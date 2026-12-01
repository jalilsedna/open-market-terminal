"""Which adapter serves an asset class's trade tape — the routing `services/orderflow.py` asked for
(brief 76 R5): crypto → Coinbase's free public tape, everything else → Databento. The service keeps its
own decisions on top (the operator's futures provider).

The adapter MODULE is returned, as before: it is the trade source the service reads
(`PROVIDER_NAME`, `enabled()`, `trades()`, `PER_PULL_BILLED`), so its behaviour and test seams are
unchanged.
"""

from __future__ import annotations

from types import ModuleType

from providers.coinbase import client as _coinbase
from providers.databento import client as _databento


def adapter_for(asset: str) -> ModuleType:
    """The trade-tape adapter for `asset`: Coinbase for crypto, Databento otherwise."""
    return _coinbase if asset == "crypto" else _databento


def adapters() -> tuple[tuple[str, ModuleType], ...]:
    """Every trade-tape adapter, `(name, module)`, in the order the operator's probe lists them."""
    return (("databento", _databento), ("coinbase", _coinbase))
