"""The futures stream worker's state machine is retired with it.

`services/futures_stream.py` (worker, buffers, toggles) is deleted with the vendor socket. Nothing starts
it: the app's lifespan no longer names it. The agent fleet was removed.
Network-free.
"""
from __future__ import annotations

import importlib.util
import inspect


def test_worker_is_gone():
    assert importlib.util.find_spec("services.futures_stream") is None


def test_nothing_starts_or_lists_it():
    import app.main as main

    assert "futures_stream" not in inspect.getsource(main)
