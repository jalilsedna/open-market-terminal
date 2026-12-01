"""Data services (brief 76 layout, R-Q1, approved 2026-10-20): what `services/` calls instead of a vendor
adapter. Only `services/`, `app/`, `mcp_server.py` and the operator's CLIs in `scripts/` import
`dataservices/`. `dataservices/` imports `providers/`, `marketdata/`, `config`, `cache` and `circuit`. Both
directions are pinned by `tests/test_tickstream_nq_layering.py`.

- **Routing** (moved unchanged from `obb_layer/`): `cot` (R4) and, in R5, `market`, `macro`,
  `price_history`, `quotes`, `screener`, `indices`, `symbol_map`, `term_structure`, `fetch` and `probe`
  (`python -m dataservices.probe`). They cache and guard the reads, as `obb_layer/` did.
- **Forwarders** (R5): `twelvedata_reads`, `quote_stream`, `databento_reads`, `trade_tape`,
  `fred_series`, `symbol_catalog` (which owns the Alpaca catalog's cache). Each calls its adapter at call time
  and passes arguments, results and errors through unchanged.
- `futures_identity` and `futures_quote` (brief 65 S1, S4): the one futures contract-identity decision and
  the contract quote facade. Default OFF, shadow only.
- `tickstream_*` (brief 69): the TickStream connection budget, feed owner, candles, recording and
  reconciliation.

`obb_layer/` is deleted (brief 76 R8): `providers/` and `dataservices/` replace it."""
