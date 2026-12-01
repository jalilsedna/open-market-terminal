# Data sources

This guide lists each key in [`.env.example`](../.env.example).
Each key turns on one data source. A feature without its key shows "missing". The app still starts.

"Not stated" means that no file in this repository states the fact. This guide does not guess vendor plans or terms.
Check the vendor page before you subscribe.

## How a provider is wired

- A provider is a package in `providers/<name>/`. It holds the vendor calls and nothing else.
- A module in `dataservices/` calls the provider and adds caching, freshness checks and the typed "missing" answer.
- A router or MCP tool calls the `dataservices/` module. It never calls a provider directly.

To replace a provider, follow these steps.

1. Make a new package `providers/<new>/` with the same function names as the old package.
2. Change the import in the `dataservices/` module that is named in the feature entry.
3. Add the new key to `config.py` and to `.env.example`.
4. Add the key to this guide. A test fails when a key in `.env.example` is missing here.
5. Keep the "missing" answer. A provider without a key must return no data, never a zero.

## Features that need a key

Each entry gives the key, the provider, the plan, a free alternative and the place to replace it.

- `FRED_API_KEY`: macro series and the release calendar. Provider: FRED, in `providers/fred/`.
  Plan needed: not stated. Free alternative: not stated.
  Replace in: `dataservices/fred_series.py` and `dataservices/macro.py`.
- `EIA_API_KEY`: weekly US crude oil stocks. Provider: EIA Open Data v2, in `providers/eia/`.
  Plan needed: a free key, as `config.py` states. Free alternative: not needed, the key is free.
  Replace in: `dataservices/macro.py`.
- `TWELVEDATA_API_KEY`: forex, crypto and spot metals history, quotes and the price stream.
  Provider: Twelve Data, in `providers/twelvedata/`.
  Plan needed: the free tier gives 8 credits a minute and 800 a day. The code comments call it enough to test.
  The Grow plan gives 55 credits a minute, for a single-user sweep.
  Free alternative: the free tier itself. The app skips this source when the key is missing.
  Replace in: `dataservices/market.py`, `dataservices/price_history.py`, `dataservices/quote_stream.py` and `dataservices/twelvedata_reads.py`.
- `SENTISENSE_API_KEY`: the fundamentals data, such as earnings rows. Provider: SentiSense, in `providers/sentisense/`.
  Plan needed: not stated. The key check says nothing about the plan. Free alternative: not stated.
  Replace in: `dataservices/sentisense.py`.
- `CFTC_APP_TOKEN`: the Commitments of Traders data. Provider: the CFTC public reporting service, in `providers/cftc/`.
  Plan needed: none. The token is optional and only raises the anonymous rate limit. Free alternative: the anonymous access.
  Replace in: `dataservices/cot.py`.
- `OANDA_API_TOKEN`, `OANDA_ACCOUNT_ID` and `OANDA_ENV`: the forex price stream and candles.
  Provider: the OANDA v20 API, in `providers/oanda/`. `OANDA_ENV` is `practice` or `live` and the default is `practice`.
  The adapter reads prices only.
  Plan needed: not stated. Free alternative: not stated.
  Replace in: `dataservices/oanda_quotes.py` and `dataservices/oanda_candles.py`.
- `DATABENTO_API_KEY`: futures history and trade data. Provider: Databento, in `providers/databento/`.
  Plan needed: Databento sells credits, and each pull costs money. The code has a daily pull guard.
  Free alternative: not stated for futures. No file in this repository names a free futures history source.
  Replace in: `dataservices/databento_futures.py`, `dataservices/databento_reads.py` and the other `dataservices/databento_*.py` modules.
- `TICKSTREAM_API_KEY` and `TICKSTREAM_FEED_ROOTS`: the live futures tape, bars and the stored history.
  Provider: TickStream, in `providers/tickstream/`.
  The shared feed starts only when `TICKSTREAM_FEED_ROOTS` lists roots, for example `NQ,ES`. Empty means off.
  Plan needed: not stated. The transport notes say that each symbol on a channel counts toward the plan.
  Free alternative: not stated.
  Replace in: `dataservices/tickstream_runtime.py`, `dataservices/tickstream_feed.py` and the other `dataservices/tickstream_*.py` modules.
- `ALPACA_API_KEY`, `ALPACA_API_SECRET` and `ALPACA_API_BASE`: the symbol catalog and US stock and ETF market data.
  Provider: Alpaca, in `providers/alpaca/`.
  Use the key pair of a paper account. The code refuses a key that is not a paper key.
  Plan needed: the code comments say that the Basic market-data plan is the default for paper and live accounts.
  Free alternative: the Basic plan. Replace in: `dataservices/symbol_catalog.py` and `dataservices/alpaca_screener.py`.

## Providers that need no key

These providers read no key. They are in `providers/`.

- `bis`, `fed_fomc`, `fed_h15` and `forex_factory`: macro data and the event calendar. Module: `dataservices/macro.py`.
- `cboe`: the volatility term structure. Module: `dataservices/term_structure.py`.
- `coinbase`: crypto spot prices. Modules: `dataservices/coinbase_ticker.py` and `dataservices/market.py`.
- `rss`: market news feeds. Module: `dataservices/news_rss.py`.

## Settings that are not data sources

These keys set up the app itself.

- `PORT`: the port of the Docker image. The default is 8000.
- `DB_PATH`: the SQLite file. The default is `cache/data/terminal.db`.
- `ALLOW_KEYLESS`: lets the app serve data with no auth on localhost. Leave it false on a public host.
- `AUTH_TOKEN`: the bearer token for API and MCP clients.
- `ADMIN_USERNAME` and `ADMIN_PASSWORD`: the browser login.
- `SESSION_SECRET`: signs the session cookies.
- `REGISTRATION_OPEN`: opens self-service sign-up. The default is false.
- `PRECACHE_INTERVAL_MIN`: minutes between cache-warming cycles. 0 turns the warmer off.
- `WEDGE_WATCHDOG_S` and `WEDGE_WATCHDOG_EXIT`: the stack dump timer and the optional process exit.
- `MEMORY_WATCH_JUMP_MIB`: the memory rise that makes the app log a report. 0 turns it off.
- `MCP_HOST` and `MCP_PORT`: the address of the MCP server in HTTP mode.
