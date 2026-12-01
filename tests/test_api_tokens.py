"""Per-user API tokens — the tenant boundary for programmatic clients.

**What this is defending.** One global `AUTH_TOKEN` meant every Bearer
client resolved to the single sentinel tenant `token`. That split one operator's own data in
half (MCP writes to `token`, browser writes to their username) and would have put two accounts
with API access in the SAME tenant — a cross-customer leak.

Most of these are NEGATIVE tests on purpose. A permission check is only verified once it has
been shown to REFUSE; a suite that only exercises the happy path cannot tell a working gate
from an absent one.
"""
from __future__ import annotations

import pytest
from fastapi.testclient import TestClient


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "tokens.db"))
    monkeypatch.setenv("AUTH_TOKEN", "global-legacy-token")
    monkeypatch.setenv("ADMIN_USERNAME", "boss")
    monkeypatch.setenv("ADMIN_PASSWORD", "admin-password")
    monkeypatch.setenv("SESSION_SECRET", "session-secret")
    import config
    config.get_settings.cache_clear()
    from app import auth, db
    from app.main import app
    assert auth.users.create("alice", "password123")
    assert auth.users.create("bob", "password123")

    def client(username: str | None = None) -> TestClient:
        c = TestClient(app)
        if username:
            c.cookies.set(auth.SESSION_COOKIE, auth.issue_session(username))
        return c

    yield auth, db, client, app
    config.get_settings.cache_clear()


# --- the token itself ---------------------------------------------------------------------- #

def test_a_token_resolves_to_its_OWNER_not_a_shared_sentinel(env):
    """🔴 THE WHOLE POINT. Before this, every Bearer client was the tenant `token`."""
    auth, _db, _client, _app = env
    tok = auth.issue_api_token("alice", "laptop")
    assert auth.resolve_api_token(tok) == "alice"


def test_the_prefix_can_never_contain_an_underscore(env):
    """The prefix is parsed by splitting on '_'. `secrets.token_urlsafe` emits '_' about 12% of
    the time at this length, so a urlsafe prefix would silently produce the wrong lookup key and
    the token would never resolve. Caught before shipping; pinned so it cannot come back."""
    auth, db, _client, _app = env
    for _ in range(50):
        tok = auth.issue_api_token("alice")
        prefix = tok.split("_", 2)[1]
        assert "_" not in prefix
        assert db.api_token_get(prefix) is not None      # the parsed prefix really is the key
        assert auth.resolve_api_token(tok) == "alice"


def test_the_secret_is_never_stored(env):
    auth, db, _client, _app = env
    tok = auth.issue_api_token("alice")
    row = db.api_token_get(tok.split("_", 2)[1])
    assert tok not in str(row)                            # only its hash
    assert row["token_hash"] != tok


@pytest.mark.parametrize("bad", [
    "", "nonsense", "mt_", "mt_onlytwo", "Bearer mt_a_b", "mt_deadbeef_wrongsecret",
])
def test_a_malformed_or_forged_token_resolves_to_nobody(env, bad):
    auth, _db, _client, _app = env
    auth.issue_api_token("alice")
    assert auth.resolve_api_token(bad) is None


def test_a_token_with_the_right_prefix_but_wrong_secret_is_refused(env):
    """The prefix is PUBLIC — knowing it must not be enough."""
    auth, _db, _client, _app = env
    tok = auth.issue_api_token("alice")
    prefix = tok.split("_", 2)[1]
    assert auth.resolve_api_token(f"mt_{prefix}_forged-secret-value") is None


def test_revocation_takes_effect_immediately(env):
    auth, db, _client, _app = env
    tok = auth.issue_api_token("alice", "temp")
    assert auth.resolve_api_token(tok) == "alice"
    assert db.api_token_revoke(tok.split("_", 2)[1], "alice") is True
    assert auth.resolve_api_token(tok) is None


def test_a_disabled_account_kills_its_tokens(env):
    """A key that outlives its account is a standing hole. The account is the authority."""
    auth, _db, _client, _app = env
    tok = auth.issue_api_token("alice")
    auth.users.set_disabled("alice", True)
    assert auth.resolve_api_token(tok) is None


def test_one_account_cannot_revoke_anothers_token(env):
    auth, db, _client, _app = env
    tok = auth.issue_api_token("alice", "alice-key")
    prefix = tok.split("_", 2)[1]
    assert db.api_token_revoke(prefix, "bob") is False     # scoped inside the UPDATE
    assert auth.resolve_api_token(tok) == "alice"          # still alice's, still live


def test_listing_never_exposes_the_hash(env):
    auth, db, _client, _app = env
    auth.issue_api_token("alice", "k")
    rows = db.api_tokens_list("alice")
    assert rows and "token_hash" not in rows[0]


# --- the request boundary ------------------------------------------------------------------ #

def test_a_request_with_a_users_token_is_that_user(env):
    auth, _db, client, _app = env
    tok = auth.issue_api_token("alice", "cli")
    c = TestClient(_app)
    r = c.get("/api-tokens", headers={"Authorization": f"Bearer {tok}"})
    # A key cannot mint or manage keys — but it DID authenticate, so this is 403, not 401.
    assert r.status_code == 403


def test_the_middleware_actually_accepts_a_per_user_token(env):
    """🔴 REGRESSION. The middleware originally checked only the GLOBAL token, so a per-user
    key fell through to the cookie branch and 401'd — the feature would have been dead on
    arrival while every unit test above still passed."""
    auth, _db, _client, app = env
    tok = auth.issue_api_token("alice", "cli")
    c = TestClient(app)
    ok = c.get("/instruments", headers={"Authorization": f"Bearer {tok}"})
    assert ok.status_code != 401
    denied = c.get("/instruments", headers={"Authorization": "Bearer not-a-real-token"})
    assert denied.status_code == 401


def test_an_ordinary_users_token_reaches_MCP_but_not_its_admin_tools(env):
    """A key still grants only what its owner has — the check just moved from the PATH to the TOOL.

    The blanket admin gate on `/mcp` locked ordinary customers out of the agent feed entirely.
    Access is now per tool (`app.permissions.TOOL_LEVELS`, unmapped ⇒ admin), so an ordinary account
    reaches the feed and is refused the admin-level tools inside it — see
    `tests/test_mcp_tool_guard.py`, which drives that end to end.
    """
    auth, _db, _client, app = env
    tok = auth.issue_api_token("alice", "cli")           # alice is a plain user
    # raise_server_exceptions=False: past the gate the request reaches the mounted MCP app, which
    # has no session manager running under this TestClient. We only assert the AUTH verdict.
    r = TestClient(app, raise_server_exceptions=False).post(
        "/mcp/", headers={"Authorization": f"Bearer {tok}"}, json={})
    assert r.status_code != 403


def test_the_legacy_global_token_still_works_unchanged(env):
    """Existing scripts use it. Breaking it would break them."""
    auth, _db, _client, app = env
    r = TestClient(app).get("/instruments",
                            headers={"Authorization": "Bearer global-legacy-token"})
    assert r.status_code != 401
    assert auth.GLOBAL_TOKEN_OWNER == "token"            # tenant unchanged → no rows move


# --- the management routes ------------------------------------------------------------------ #

def test_mint_list_revoke_round_trip(env):
    _auth, _db, client, _app = env
    c = client("alice")
    made = c.post("/api-tokens", json={"name": "laptop"})
    assert made.status_code == 201
    token = made.json()["data"]["token"]
    assert token.startswith("mt_")

    listed = c.get("/api-tokens").json()["data"]["tokens"]
    assert [t["name"] for t in listed] == ["laptop"]
    assert not any("token_hash" in t for t in listed)

    prefix = token.split("_", 2)[1]
    assert c.delete(f"/api-tokens/{prefix}").status_code == 200
    assert c.delete(f"/api-tokens/{prefix}").status_code == 404   # idempotent, then gone


def test_you_only_ever_see_your_own_tokens(env):
    _auth, _db, client, _app = env
    client("alice").post("/api-tokens", json={"name": "alice-key"})
    client("bob").post("/api-tokens", json={"name": "bob-key"})
    assert [t["name"] for t in client("alice").get("/api-tokens").json()["data"]["tokens"]] \
        == ["alice-key"]
    assert [t["name"] for t in client("bob").get("/api-tokens").json()["data"]["tokens"]] \
        == ["bob-key"]


def test_you_cannot_revoke_a_token_you_do_not_own_through_the_route(env):
    _auth, _db, client, _app = env
    tok = client("alice").post("/api-tokens", json={"name": "k"}).json()["data"]["token"]
    prefix = tok.split("_", 2)[1]
    assert client("bob").delete(f"/api-tokens/{prefix}").status_code == 404
    # And alice's key is untouched — a failed cross-tenant revoke must not half-apply.
    assert [t["revoked_at"] for t in client("alice").get("/api-tokens").json()["data"]["tokens"]] \
        == [None]


def test_a_token_cannot_mint_another_token(env):
    """🔴 Otherwise revoking a leaked key does not contain the breach — it could already have
    issued replacements. Minting requires the human credential."""
    auth, _db, _client, app = env
    tok = auth.issue_api_token("alice", "cli")
    c = TestClient(app)
    for headers in ({"Authorization": f"Bearer {tok}"},
                    {"Authorization": "Bearer global-legacy-token"}):
        assert c.post("/api-tokens", json={"name": "sneaky"}, headers=headers).status_code == 403


def test_the_active_token_cap_is_enforced(env):
    _auth, _db, client, _app = env
    c = client("alice")
    from app.routers.api_tokens import _MAX_PER_USER
    for i in range(_MAX_PER_USER):
        assert c.post("/api-tokens", json={"name": f"k{i}"}).status_code == 201
    assert c.post("/api-tokens", json={"name": "one-too-many"}).status_code == 400
