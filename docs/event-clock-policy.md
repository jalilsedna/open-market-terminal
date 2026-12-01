# Calendar and event-clock policy

This file sets which clock decides "live" for a streamed price. Code and tests follow it.

## Three clocks

- Observation time is the vendor's own time for the price. It is the only time that can prove a price is recent.
- Receipt time is when this server heard the frame. It never replaces observation time.
- Read time is the clock at the moment a surface asks. Freshness is computed again at read time, on every read.

## Rules

- A cached answer may hold context, such as a previous close. It must not hold a freshness state.
- Freshness comes from the in-memory quote and the read clock. `services/spot.py` follows this rule.
- A vendor time ahead of the read clock by more than 5 seconds is `unknown`.
- A vendor time with no UTC offset is refused. Coinbase times with an explicit offset are converted.
- An older observation never replaces a newer one for the same product.
- The same observation time is replaced only by a higher vendor sequence number.
- A missing or equal sequence number keeps the stored quote.
- A new connection clears the store first, so its first frame always lands.
- A disconnect makes the last quote `stale`.
- A closed calendar makes the quote `delayed`. An unknown calendar makes it `unknown`.

## Calendar

`services/session_clock.py` holds the weekly table. It has no holiday list and no early-close list.
Every state that it returns carries `holiday_aware: false`.
On a holiday or an early close, the table says `open`. A price is then `live` only when a recent tick exists.
A quiet feed ages to `stale` after 20 seconds. The table alone never makes a price live.
An unknown asset class returns `unknown`. It does not return `closed`.

## Not measured

No holiday or early-close calendar is built.
Futures book and ETF or index event clocks use the same weekly table.
They were not measured against a live feed.
