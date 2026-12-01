"""marketdata — provider-independent market-data contracts (brief 41, data-upgrade Phase 3).

The types every live feed plugs into: who an instrument IS (`identity`), what one market-data
message SAYS (`events`), where it CAME FROM (`lineage`), and what state the data and a book are
in (`states`). The design and its reasons are in `docs/data-upgrade/architecture.md`.

## Why a top-level package, and not `providers/` or `services/`

These contracts are shared by three layers that must not import each other the wrong way:
provider adapters in `providers/` (briefs 42 and 44) normalize a vendor message INTO them,
collectors in `services/` record and serve them, and routers expose them. A neutral package
that imports none of those layers is the only place all three can depend on without breaking
hard rule 3 (provider access only in `providers/`, through `dataservices/`) or the one-directional layering in
`CLAUDE.md`. Same pattern as `vol/` and `orderflow/`.

## What this package is NOT allowed to do (pinned by `tests/test_marketdata_layering.py`)

- Import anything outside the standard library: no `providers`, `dataservices`, `services`, `app`, `config`,
  no provider SDK, no third-party package.
- Open a socket, read a setting, or touch storage at import time.

The package root re-exports the CONTRACTS. The machinery is imported by module:
`book` (price-level and positional books, state classifier), `sequencer` (snapshot + delta),
`recorder` / `replay` (raw recording, recovery, retention, disk guard; verified replay),
`health`, `features` (state-gated), `throttle` (UI conflation), `registry` (books and rolls),
`synthetic` (the labelled test venue).

Nothing here is wired into a running surface. Every consumer is default-OFF and arrives in a
later brief with its own activation decision. Three exceptions are read live: `instrument_templates`
(the futures template table and its lookups, moved from `obb_layer/symbols.py` by brief 76 R3),
`cme_hours` (the CME/FX weekly hours, moved unchanged from `services/session_clock.py` by brief 65
S3 so the closed-candle contract `candles` reads the same table — `candles` itself is NOT read live;
brief 69 T4 builds candles to it; nor is `event_freshness`, brief 65 S2's event-time freshness rule; nor `futures_cache`, brief 65 S5's
contract-keyed cache) and
`daily_bars` (the one daily-bar integrity rule the stored ingest and the live FX/metals read share,
`docs/defects.md` §7 item 57).
"""

from __future__ import annotations

from marketdata.events import (
    Action,
    AggressorSource,
    BookEvent,
    DepthModel,
    Schema,
    Side,
    Timestamps,
    TradeEvent,
)
from marketdata.identity import (
    CONTRACT_VERSION,
    LEGACY_PROVENANCE,
    ContinuousSeries,
    Instrument,
    LegacyAlias,
    MarketType,
    SubstitutionKind,
    futures_contract_code,
    to_price,
    to_size,
)
from marketdata.lineage import Lineage, Mark, chunk_digest, new_run_id, sanitize_metadata
from marketdata.states import FEATURE_STATES, BookState, DataState

__all__ = [
    "CONTRACT_VERSION",
    "LEGACY_PROVENANCE",
    "FEATURE_STATES",
    "Action",
    "AggressorSource",
    "BookEvent",
    "BookState",
    "ContinuousSeries",
    "DataState",
    "DepthModel",
    "Instrument",
    "LegacyAlias",
    "Lineage",
    "MarketType",
    "Mark",
    "Schema",
    "Side",
    "SubstitutionKind",
    "Timestamps",
    "TradeEvent",
    "chunk_digest",
    "futures_contract_code",
    "new_run_id",
    "sanitize_metadata",
    "to_price",
    "to_size",
]
