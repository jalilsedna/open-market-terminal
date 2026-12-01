"""The middleware binds WHO the caller is, not just which tenant they are.

`current_owner()` answered "whose data is this?" — enough for the registry, not enough to decide
whether a caller may run an admin-only MCP tool. `current_principal()` carries the tenant, the
account's ROLE, and (for an API key) its SCOPES, resolved once by the gate and read back by the
tool layers, which have no `Request` to resolve anything from.

🔴 THE TENANT HALF MUST NOT HAVE MOVED. `resolve_principal().owner` is `data_owner`'s answer, on
the same credential order — a per-user key, then the legacy global token, then the session cookie.
Four slices of tenancy work rest on that, so it is asserted here directly rather than assumed.
"""

from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "principal.db"))
    monkeypatch.setenv("AUTH_TOKEN", "global-legacy-token")
    monkeypatch.setenv("ADMIN_USERNAME", "boss")
    monkeypatch.setenv("ADMIN_PASSWORD", "admin-password")
    monkeypatch.setenv("SESSION_SECRET", "session-secret")
    import config

    config.get_settings.cache_clear()
    from app import auth

    assert auth.users.create("ann", "password123", role="admin")
    assert auth.users.create("cust", "password123", role="user")

    yield auth
    config.get_settings.cache_clear()


def _seen(auth, **kwargs) -> dict:
    """Drive one request through the real middleware and report what the route saw bound."""
    app = FastAPI()
    app.middleware("http")(auth.auth_middleware)
    captured: dict = {}

    @app.get("/probe")
    def probe():
        principal = auth.current_principal()
        captured.update(
            owner=principal.owner, role=principal.role, scopes=principal.scopes,
            via_current_owner=auth.current_owner(),
        )
        return {"ok": True}

    client = TestClient(app)
    for name, value in kwargs.pop("cookies", {}).items():
        client.cookies.set(name, value)
    resp = client.get("/probe", **kwargs)
    captured["status"] = resp.status_code
    return captured


def test_a_per_user_key_binds_its_owners_role_and_its_own_scopes(env) -> None:
    auth = env
    key = auth.issue_api_token("cust", "agent", scopes=["read", "mcp"])

    seen = _seen(auth, headers={"Authorization": f"Bearer {key}"})

    assert seen["owner"] == "cust"
    assert seen["role"] == "user"
    assert seen["scopes"] == frozenset({"read", "mcp"})


def test_an_admins_key_binds_the_admin_role(env) -> None:
    auth = env
    key = auth.issue_api_token("ann", "agent")

    assert _seen(auth, headers={"Authorization": f"Bearer {key}"})["role"] == "admin"


def test_a_disabled_accounts_key_never_reaches_the_route(env) -> None:
    """The account is the authority. A key that outlives its account is a standing hole, so the
    gate 401s and the route — the thing that would read the principal — never runs at all."""
    auth = env
    key = auth.issue_api_token("cust", "agent")
    auth.users.set_disabled("cust", True)

    seen = _seen(auth, headers={"Authorization": f"Bearer {key}"})

    assert seen["status"] == 401
    assert "owner" not in seen, "the route must not have executed"


def test_the_legacy_global_token_is_admin_and_its_own_tenant(env) -> None:
    """Unchanged behaviour, stated: it is the operator's own `.env` secret and `require_admin`
    has always treated it as privileged. Its TENANT stays the `token` pseudo-account, so no row
    moves — that is the property existing scripts depend on."""
    auth = env

    seen = _seen(auth, headers={"Authorization": "Bearer global-legacy-token"})

    assert seen["owner"] == auth.GLOBAL_TOKEN_OWNER
    assert seen["role"] == "admin"
    assert seen["scopes"] is None, "not a scoped key ⇒ unrestricted by scope, never 'no scopes'"


def test_a_session_cookie_binds_the_accounts_role(env) -> None:
    auth = env

    seen = _seen(auth, cookies={auth.SESSION_COOKIE: auth.issue_session("cust")})

    assert seen["owner"] == "cust" and seen["role"] == "user" and seen["scopes"] is None


def test_current_owner_still_answers_the_tenant_question(env) -> None:
    """🔴 THE REGRESSION GUARD FOR FOUR SLICES OF TENANCY WORK. `current_owner()` now reads off
    the principal; if that ever disagreed with `data_owner`, every scoped read would silently
    change tenant."""
    auth = env
    key = auth.issue_api_token("cust", "agent")

    seen = _seen(auth, headers={"Authorization": f"Bearer {key}"})

    assert seen["via_current_owner"] == seen["owner"] == "cust"


def test_keyless_dev_is_admin(keyless_env, tmp_path, monkeypatch) -> None:
    """Explicit keyless local dev opens every surface, so the local operator IS admin — the same
    answer `require_admin` gives in this mode. Anything else would make the MCP tool guard refuse
    the operator on their own laptop."""
    monkeypatch.setenv("DB_PATH", str(tmp_path / "keyless.db"))
    import config

    config.get_settings.cache_clear()
    from app import auth, db

    seen = _seen(auth)

    assert seen["role"] == "admin"
    assert seen["owner"] == db.LOCAL_DATA_OWNER


def test_an_unauthenticated_request_has_a_principal_with_no_role(env) -> None:
    """🔴 "A REQUEST WITH NO ROLE" AND "NO REQUEST AT ALL" ARE DIFFERENT FACTS, and the tool guard
    treats them differently: the first is refused an admin tool, the second is stdio on the
    operator's own machine and is allowed. Collapsing them would fail OPEN for a web caller."""
    auth = env
    app = FastAPI()
    app.middleware("http")(auth.auth_middleware)
    captured: dict = {}

    @app.get("/health")           # an OPEN_PATH: reachable with no credential at all
    def health():
        captured["principal"] = auth.current_principal()
        return {"ok": True}

    TestClient(app).get("/health")

    assert captured["principal"] is not None, "a request always binds a principal"
    assert captured["principal"].role is None


def test_the_binding_does_not_survive_the_request(env) -> None:
    auth = env
    _seen(auth, headers={"Authorization": "Bearer global-legacy-token"})

    assert auth.current_principal() is None
