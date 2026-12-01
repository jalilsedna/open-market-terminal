"""Build a test instrument store from `tests/fixtures/instruments_scope.json`.

The session fixture store holds one open-ended live contract for each of the 18 scope roots. The values
equal the code tables, so a test at any date reads the same numbers the code constants gave.

`add_roll_events` adds the Databento `v.0` rolls of NQ and ES from `tests/fixtures/roll_events_nq_es.json`
(the box `roll_event` rows of 2026-11-29).
"""
from __future__ import annotations

import json
from contextlib import closing
from pathlib import Path

from marketdata import instruments as im

FIXTURE = Path(__file__).parent / "fixtures" / "instruments_scope.json"
ROLLS = Path(__file__).parent / "fixtures" / "roll_events_nq_es.json"


def build_instrument_store(path: Path, *, extra: list[dict] | None = None, only: tuple[str, ...] | None = None) -> Path:
    """Write the store at `path`. `extra` adds rows, `only` keeps just those roots."""
    data = json.loads(FIXTURE.read_text(encoding="utf-8"))
    specs = [s for s in data["specs"] if only is None or s["root"] in only] + list(extra or [])
    with closing(im._connect(path)) as conn, conn:
        for s in specs:
            conn.execute("insert into instrument values (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                         (im.VENUE, s["raw_symbol"], s["root"], data["valid_from"], None, None, s["tick_size"],
                          s["point_value"], s.get("currency"), s.get("activation"), s.get("expiration"),
                          "fixture", "fixture", "2026-11-29T00:00:00+00:00"))
    return path


def add_roll_events(path: Path) -> Path:
    """Write the NQ and ES Databento `v.0` rolls of the box into the store at `path`."""
    from dataservices import roll_events

    for root, rows in json.loads(ROLLS.read_text(encoding="utf-8")).items():
        roll_events.store(root, "databento", [
            {"rule": "v.0", "from_contract": r["from_contract"], "to_contract": r["to_contract"],
             "effective_at": r["databento"], "evidence": "box roll_event 2026-11-29 (test fixture)"}
            for r in rows], path=path, run_id="fixture")
    return path
