"""The app BOOTS and serves `/health` with the removed data library not installed — degrade, don't go dark.

History: `app/main.py`'s lifespan once called `get_obb()` bare, so a broken install of that library aborted
startup and took `/health`, `/doctor` and the dashboard down with the data layer (this file's first
test). The library is gone and nothing at boot reaches for it; this test keeps it
that way as a boot SMOKE test (not a guard on `get_obb`, which no longer exists): that library is made
unimportable and the lifespan must still complete.

Network-free; nothing here needs that library.
"""
from __future__ import annotations

import sys

from fastapi.testclient import TestClient


def test_the_app_serves_health_with_the_removed_library_unimportable(monkeypatch, auth_env):
    monkeypatch.setitem(sys.modules, "openbb", None)   # the import now raises ImportError

    from app.main import app

    with TestClient(app) as c:          # `with` runs the lifespan
        assert c.get("/health").status_code == 200
