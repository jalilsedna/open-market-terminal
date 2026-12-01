"""The CME / FX weekly trading hours — the ONE hours table (moved unchanged from
`services/session_clock.py`, brief 65 S3).

`services/session_clock.market_status` (freshness labels, the actionable-board read, the session
panel) and the closed-candle contract (`marketdata/candles.py`, brief 65 S3 / 69 T4) both read
these. They live here because `marketdata/` imports nothing outside the standard library while
`services/` and `dataservices/` may import it — so neither side keeps a second copy that could
drift (the 2026-08-01 Saturday "● LIVE" defect was a second hours table).

Weekly schedule only — there is NO holiday calendar. Every reader says so (`holiday_aware`
False); a holiday is never presented as a known closure, nor a quiet day as a closed one.
"""
from __future__ import annotations

from datetime import time
from zoneinfo import ZoneInfo

CT = ZoneInfo("America/Chicago")

WEEK_OPEN = (6, time(17, 0))            # Sunday 17:00 CT — FX/futures week opens
WEEK_CLOSE = (4, time(16, 0))           # Friday 16:00 CT — FX/futures week closes
CME_BREAK = (time(16, 0), time(17, 0))  # daily maintenance halt, Mon–Thu
