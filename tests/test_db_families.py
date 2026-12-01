"""Every `app/db.py` function names the table families its SQL touches (database phase 2, P0.1a).

The migration switches reads to Postgres one TABLE FAMILY at a time.
That is only safe if each function's families are declared and true: a function that reads a
`ledger` table while declaring only `shared` would keep reading SQLite after the ledger moved, or
the reverse. These tests read `app/db.py`'s source, so they need no database and no network.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

from app import db

_SRC = (Path(__file__).resolve().parents[1] / "app" / "db.py").read_text(encoding="utf-8")
_TREE = ast.parse(_SRC)
_TABLES = set(re.findall(r"CREATE TABLE IF NOT EXISTS (\w+)", _SRC))
_FUNCS = {n.name: n for n in _TREE.body if isinstance(n, ast.FunctionDef)}
#: Connection plumbing: following a call into these would attribute every table to the caller.
_PLUMBING = {"_db", "_ensure_init", "init_db"}
#: Module-level constants (`_PRODUCED_TABLES = (...)`). A function that loops over one and runs
#: `f"DELETE FROM {t}"` names its tables ONLY here, so a scan of the function body alone misses
#: them: `reset_produced_data` declared `ops`+`shared` while deleting `tenant` rows, and passed
#: (review of #1448, 2026-09-26).
_CONSTANTS = {t.id: node.value for node in _TREE.body if isinstance(node, (ast.Assign, ast.AnnAssign))
              for t in (node.targets if isinstance(node, ast.Assign) else [node.target])
              if isinstance(t, ast.Name) and node.value is not None}


def _opens_db(fn: ast.FunctionDef) -> bool:
    return any(isinstance(n, ast.Call) and getattr(n.func, "id", None) == "_db"
               for n in ast.walk(fn))


def _strings(node: ast.AST, skip: str | None = None) -> list[str]:
    return [n.value for n in ast.walk(node)
            if isinstance(n, ast.Constant) and isinstance(n.value, str) and n.value != skip]


def _own_tables(fn: ast.FunctionDef, constants: dict[str, ast.AST] | None = None) -> set[str]:
    """Tables named in the function's string literals (docstring excluded) and in the module-level
    constants it refers to by name."""
    constants = _CONSTANTS if constants is None else constants
    texts = _strings(fn, ast.get_docstring(fn, clean=False))
    for n in ast.walk(fn):
        if isinstance(n, ast.Name) and n.id in constants and n.id != "_SCHEMA":
            texts += _strings(constants[n.id])
    return {w for text in texts for w in re.findall(r"[a-z_]+", text) if w in _TABLES}


def _tables(name: str, seen: tuple[str, ...] = ()) -> set[str]:
    """Own tables plus those of the SQL helpers it calls with its connection (`_chain_append`)."""
    fn = _FUNCS[name]
    found = _own_tables(fn)
    for n in ast.walk(fn):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Name):
            callee = n.func.id
            if (callee in _FUNCS and callee not in _PLUMBING and callee not in seen
                    and callee != name and not _opens_db(_FUNCS[callee])):
                found |= _tables(callee, (*seen, name))
    return found


def _declared(fn: ast.FunctionDef) -> list[set[str]]:
    """The family names passed at each `_db(...)` call in the function."""
    return [{a.value for a in n.args if isinstance(a, ast.Constant)}
            for n in ast.walk(fn)
            if isinstance(n, ast.Call) and getattr(n.func, "id", None) == "_db"]


_TABLE_FAMILY = {t: f for f, ts in db._FAMILIES.items() for t in ts}
_DB_FUNCS = sorted(name for name, fn in _FUNCS.items() if _opens_db(fn) and name not in _PLUMBING)


def test_every_table_belongs_to_exactly_one_family():
    counts = {t: sum(t in ts for ts in db._FAMILIES.values()) for t in _TABLES}
    assert {t for t, c in counts.items() if c != 1} == set(), "each table in exactly one family"
    assert set(_TABLE_FAMILY) == _TABLES, "a family names a table the schema does not create"


def test_the_source_parse_finds_every_function():
    assert len(_DB_FUNCS) >= 90          # 94 at 2026-09-26; a collapse here means the parse broke


@pytest.mark.parametrize("name", _DB_FUNCS)
def test_each_function_declares_exactly_the_families_its_sql_touches(name):
    fn = _FUNCS[name]
    needed = {_TABLE_FAMILY[t] for t in _tables(name)}
    for declared in _declared(fn):
        assert declared, f"{name}: `_db()` must name its families"
        assert declared == needed, (
            f"{name}: declares {sorted(declared)} but its SQL touches {sorted(needed)}")


def test_a_table_named_only_in_a_module_constant_is_caught():
    """The #1448 miss: tables listed in a module constant and deleted through `f"... {t}"`."""
    mod = ast.parse('_T = ("verdicts", "signal_events")\n'
                    'def f():\n    with _db("shared") as c:\n'
                    '        for t in _T:\n            c.execute(f"DELETE FROM {t}")\n')
    consts = {mod.body[0].targets[0].id: mod.body[0].value}
    fake = mod.body[1]
    needed = {_TABLE_FAMILY[t] for t in _own_tables(fake, consts)}
    assert _declared(fake) == [{"shared"}] and needed == {"shared", "tenant"}


def test_an_unknown_family_is_refused(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "t.db"))
    import config

    config.get_settings.cache_clear()
    try:
        with pytest.raises(ValueError, match="unknown table family"):
            with db._db("tenants"):
                pass
    finally:
        config.get_settings.cache_clear()


def test_a_function_that_names_a_table_of_another_family_is_caught():
    """The check is live: a synthetic function that reads `signal_track_events` (ledger) while
    declaring only `shared` must fail it."""
    fake = ast.parse('def f():\n    with _db("shared") as c:\n'
                     '        c.execute("SELECT * FROM signal_track_events")\n').body[0]
    needed = {_TABLE_FAMILY[t] for t in _own_tables(fake)}
    assert _declared(fake) == [{"shared"}] and needed == {"ledger"}
