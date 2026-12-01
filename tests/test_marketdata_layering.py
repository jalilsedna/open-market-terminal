"""`marketdata/` stays a pure, stdlib-only package that never reaches the network.

Why it is a test and not a convention: the package is shared by `obb_layer/` adapters,
`services/` collectors and `app/` routers. One import of any of those — or of a provider SDK —
would turn the shared contract into a layering violation (hard rule 3) that every consumer
inherits. The scan walks the whole AST, so an import inside a function is caught too (the
2026-09-29 graphify pilot missed exactly that shape).
"""
from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
PKG = REPO / "marketdata"

#: stdlib modules that open sockets or reach other hosts. Parsing (`urllib.parse`) is fine.
_NETWORK = {"socket", "ssl", "http", "urllib.request", "ftplib", "smtplib", "asyncio",
            "xmlrpc", "socketserver", "telnetlib", "imaplib", "poplib"}


def _imports(path: Path) -> list[tuple[int, str]]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found += [(node.lineno, a.name) for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            if node.level:                       # relative import: inside the package
                found.append((node.lineno, "marketdata"))
            else:
                found.append((node.lineno, node.module or ""))
    return found


def _sources() -> list[Path]:
    files = sorted(PKG.rglob("*.py"))
    assert files, "marketdata/ has no modules — the scan would pass vacuously"
    return files


def test_marketdata_imports_only_stdlib_and_itself():
    bad = []
    for f in _sources():
        for line, mod in _imports(f):
            top = mod.split(".")[0]
            if top == "marketdata" or top == "__future__":
                continue
            if top not in sys.stdlib_module_names:
                bad.append(f"{f.relative_to(REPO)}:{line} imports {mod}")
    assert not bad, "marketdata/ must import only the standard library:\n" + "\n".join(bad)


def test_marketdata_imports_no_network_module():
    bad = []
    for f in _sources():
        for line, mod in _imports(f):
            if mod in _NETWORK or mod.split(".")[0] in _NETWORK:
                bad.append(f"{f.relative_to(REPO)}:{line} imports {mod}")
    assert not bad, "marketdata/ must not import a network module:\n" + "\n".join(bad)


def test_marketdata_has_no_dynamic_imports():
    """The AST scan cannot see `importlib.import_module("socket")` or `__import__(...)`, so
    neither is allowed in the package at all."""
    bad = []
    for f in _sources():
        src = f.read_text(encoding="utf-8")
        for needle in ("import_module(", "__import__("):
            if needle in src:
                bad.append(f"{f.relative_to(REPO)} uses {needle}")
    assert not bad, "marketdata/ imports statically only:\n" + "\n".join(bad)


def test_marketdata_reads_no_environment():
    bad = []
    for f in _sources():
        src = f.read_text(encoding="utf-8")
        for needle in ("os.environ", "getenv("):
            if needle in src:
                bad.append(f"{f.relative_to(REPO)} uses {needle}")
    assert not bad, "settings reach marketdata/ as arguments, never from the environment:\n" + \
        "\n".join(bad)


_CHILD = r"""
import importlib, pkgutil, socket, sys
def _refuse(*a, **k):
    raise RuntimeError("network touched at import")
socket.socket = _refuse
socket.create_connection = _refuse
socket.getaddrinfo = _refuse
import marketdata
names = [m.name for m in pkgutil.iter_modules(marketdata.__path__, "marketdata.")]
for n in names:
    importlib.import_module(n)
heavy = sorted(m for m in ("obb_layer", "services", "app", "config", "openbb", "pandas", "numpy")
               if m in sys.modules)
print("OK", len(names), ",".join(heavy) or "-")
"""


def test_importing_every_module_touches_no_network_and_no_app_layer():
    out = subprocess.run([sys.executable, "-c", _CHILD], cwd=REPO, capture_output=True,
                         text=True, encoding="utf-8", timeout=60)
    assert out.returncode == 0, out.stderr
    status, count, heavy = out.stdout.split()
    assert status == "OK" and int(count) >= 4
    assert heavy == "-", f"importing marketdata pulled in {heavy}"
