"""Makes `tests` a regular package, so `import tests.<module>` always resolves to THIS directory.

Without this file `tests/` is a namespace package, and Python prefers a regular package of the
same name ANYWHERE on `sys.path` over a namespace package, whatever the path order. `literalai`
(pulled in by TradingAgents' `chainlit`) installs a top-level `tests` package into site-packages,
so in the TradingAgents venv `conftest.py`'s `from tests.prose_audit import …` found literalai's
`tests` and failed: `ModuleNotFoundError: No module named 'tests.prose_audit'` (the `tradingagents`
workflow: first on a branch 2026-09-26, on main 2026-09-27). Test modules import siblings as
`from tests import …`, never bare, because `tests/` itself is no longer on `sys.path`.
"""
