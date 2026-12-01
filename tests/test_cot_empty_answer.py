"""`Markets · Macro · COT` on an EMPTY CFTC answer (deep-tool review, 2026-09-28, third pass).

Before this change an empty CFTC answer failed three ways at once:

  * `services.cot.summarize` raised a bare `ValueError`, which `app/routers/cot.py` maps to
    HTTP 400 — "bad input" — so the panel read `failed: HTTP 400` for a provider that answered.
  * `dataservices.cot.cot_history` memoized that `[]` under the 7-day `cot` TTL with no
    `cache_empty_for`, so the failure outlived a recovered source by a week.
  * (UI, pinned in `tests/browser/cot.spec.js` until the classic page was removed) a null range position drew the marker at 0%,
    which reads as "specs at their 1y low".

Network-free: the CFTC fetch is monkeypatched; no key, no provider.
"""
from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import cache.store as store
from cache import EMPTY_TTL_SECONDS, TTL_SECONDS
from dataservices import cot as cot_layer
from providers.cftc import cot as cftc
from services import cot as cot_svc
from services.cot import NC_LONG, NC_SHORT


@pytest.fixture(autouse=True)
def _clear_cache():
    store._store.clear()
    yield
    store._store.clear()


def _client() -> TestClient:
    from app.routers import cot as cot_router

    app = FastAPI()
    app.include_router(cot_router.router)
    return TestClient(app)


# --- C2: an empty answer is a degraded read, not a client error ------------------------------ #

def test_summarize_raises_the_named_empty_error():
    with pytest.raises(cot_svc.NoCotRows):
        cot_svc.summarize([])


def test_the_named_error_is_still_a_value_error_for_existing_callers():
    """`decision_brief.grab`, `analysis` and the MCP `_safe` catch broadly; a subclass keeps
    every one of them catching it without a change."""
    assert issubclass(cot_svc.NoCotRows, ValueError)


def test_positioning_names_the_code_on_an_empty_answer(monkeypatch):
    monkeypatch.setattr(cot_svc.cot, "cot_history", lambda code: [])
    with pytest.raises(cot_svc.NoCotRows, match="099741"):
        cot_svc.positioning(code="099741")


def test_router_returns_a_degraded_envelope_not_400_on_an_empty_answer(monkeypatch):
    monkeypatch.setattr(cot_svc.cot, "cot_history", lambda code: [])
    r = _client().get("/cot/positioning", params={"code": "099741"})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ok"] is False
    assert "no weekly reports" in body["error"]
    assert "099741" in body["error"]


def test_router_still_answers_400_on_missing_input():
    """The control: a request naming neither an instrument nor a code IS the caller's fault."""
    r = _client().get("/cot/positioning")
    assert r.status_code == 400


def test_router_serves_a_real_answer_unchanged(monkeypatch):
    rows = [{"date": f"2026-09-{d:02d}", NC_LONG: 100 + d, NC_SHORT: 50} for d in (1, 8, 15)]
    monkeypatch.setattr(cot_svc.cot, "cot_history", lambda code: rows)
    r = _client().get("/cot/positioning", params={"code": "099741"})
    assert r.status_code == 200
    body = r.json()
    assert body["ok"] is True
    assert body["data"]["non_commercial"]["net"] == 65


# --- C3: the empty is not pinned for the week ------------------------------------------------ #

def test_an_empty_cftc_answer_takes_the_short_ttl(monkeypatch):
    monkeypatch.setattr(cftc, "cot_history", lambda code, futures_only=True: [])
    assert cot_layer.cot_history("099741") == []
    (expires, value), = store._store.values()
    assert value == []
    assert expires - store.time.monotonic() <= EMPTY_TTL_SECONDS + 1
    assert TTL_SECONDS["cot"] > EMPTY_TTL_SECONDS * 10   # the gap this closes


def test_a_real_cftc_answer_keeps_the_weekly_ttl(monkeypatch):
    rows = [{"date": "2026-09-15", NC_LONG: 1, NC_SHORT: 1}]
    monkeypatch.setattr(cftc, "cot_history", lambda code, futures_only=True: rows)
    assert cot_layer.cot_history("099741") == rows
    (expires, _value), = store._store.values()
    assert expires - store.time.monotonic() > EMPTY_TTL_SECONDS * 10
