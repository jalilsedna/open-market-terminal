"""`services/stream.py` stamps each tick with backend-owned freshness metadata.

Moved from `tests/test_ui_v2_data_display_components.py` when the classic dashboard was removed. The renderer tests in that file left with `web/app.js`.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
STREAM_PY = (ROOT / "services" / "stream.py").read_text(encoding="utf-8")


def _python_function_block(source: str, name: str) -> str:
    match = re.search(rf"^def\s+{re.escape(name)}\s*\(", source, flags=re.MULTILINE)
    assert match, f"Python function {name} not found"
    following = source[match.start():]
    next_top_level = re.search(r"\n(?=def\s|class\s)", following[1:])
    return following if next_top_level is None else following[: next_top_level.start() + 1]


def test_each_stream_tick_gets_backend_owned_freshness_metadata():
    latest = _python_function_block(STREAM_PY, "latest")
    tick_freshness = _python_function_block(STREAM_PY, "_tick_freshness")
    assert 'tick["freshness"] = _tick_freshness(' in latest
    assert "time.time()" in latest
    assert "_LIVE_MAX_AGE_S" in tick_freshness
    assert 'out("unknown"' in tick_freshness
    assert 'state == "live"' in tick_freshness
    assert "freshness_metadata(" in tick_freshness
    # Age is the PROVIDER's event time, and the market calendar is consulted — the two halves
    # of the 2026-08-22 box defect (a Saturday FX print read live from our receipt time).
    assert 'tick.get("ts")' in tick_freshness
    assert "_market_for(" in tick_freshness
