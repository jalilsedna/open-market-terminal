"""One market session table and the UTC trade date."""
from __future__ import annotations

import dataclasses
import re
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pytest

from marketdata import sessions
from services import session_clock

ROOT = Path(__file__).resolve().parents[1]

#: The old CME-day callers allowed to stay (design section 6.2: no new code calls it).
OLD_CME_DAY_CALLERS = {
    "dataservices/databento_futures.py",
    "dataservices/databento_span_repair.py",
    "dataservices/tickstream_archive.py",
    "dataservices/tickstream_bars.py",
    "dataservices/tickstream_daily.py",
    "marketdata/candles.py",
}


def test_trade_date_is_the_utc_calendar_date():
    assert sessions.trade_date(1795996800) == date(2026, 11, 30)  # 00:00:00 UTC
    assert sessions.trade_date(1795996799) == date(2026, 11, 29)  # 23:59:59 UTC


def test_trade_date_ignores_the_cme_break():
    # Tuesday 2026-11-24: 22:30 UTC is in the CME halt (16:30 CST), 23:30 UTC is the next CME day.
    before = int(datetime(2026, 11, 24, 22, 30, tzinfo=UTC).timestamp())
    after = int(datetime(2026, 11, 24, 23, 30, tzinfo=UTC).timestamp())
    assert sessions.trade_date(before) == sessions.trade_date(after) == date(2026, 11, 24)


def _grid(first: datetime, last: datetime):
    t = first
    while t < last:
        yield t
        t += timedelta(minutes=15)


@pytest.mark.parametrize("market", ["futures", "forex", "crypto", "equity", "etf"])
def test_is_open_matches_session_clock(market):
    windows = [(datetime(2026, 3, 1, tzinfo=UTC), datetime(2026, 3, 15, tzinfo=UTC)),
               (datetime(2026, 10, 25, tzinfo=UTC), datetime(2026, 11, 8, tzinfo=UTC))]
    wrong = [t.isoformat() for a, b in windows for t in _grid(a, b)
             if sessions.is_open(market, t) != session_clock.market_status(market, t)["open"]]
    assert wrong == []


def test_metals_spot_reads_the_forex_row():
    metals, forex = sessions.session("metals"), sessions.session("forex")
    assert dataclasses.replace(metals, market="forex") == forex


def test_every_market_has_a_row():
    assert set(sessions.MARKETS) == {"futures", "forex", "metals", "crypto", "equity", "etf"}


def test_an_unknown_market_raises_key_error():
    with pytest.raises(KeyError):
        sessions.session("bonds")


def test_no_new_caller_of_the_cme_day_window():
    pattern = re.compile(r"\b(cme_day_window|cme_trading_day)\(")
    callers = set()
    for path in ROOT.rglob("*.py"):
        rel = path.relative_to(ROOT).as_posix()
        if rel.startswith(("tests/", ".claude/", ".venv/", "venv/", "node_modules/")) or "/." in "/" + rel:
            continue
        if pattern.search(path.read_text(encoding="utf-8", errors="replace")):
            callers.add(rel)
    assert "marketdata/candles.py" in callers, "the scan found no caller: it read no file"
    assert callers <= OLD_CME_DAY_CALLERS, sorted(callers - OLD_CME_DAY_CALLERS)
