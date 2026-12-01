"""The MCP-server-into-FastAPI mount + auth — the A8 integration that lets one
service serve the web UI, REST API, and agent feed under a single auth gate.

Mounts a throwaway server through the SAME `mcp_server.mounted_app` app/main.py uses
(so no data library is needed) and verifies a real MCP `initialize` handshake passes
through the Bearer gate.
"""

from __future__ import annotations

import contextlib

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from mcp.server.mcpserver import MCPServer


@pytest.fixture
def mcp_client(auth_env):
    from app.auth import auth_middleware
    from mcp_server import mounted_app

    mcp = MCPServer("test-terminal")

    @mcp.tool()
    def ping() -> str:
        "health probe"
        return "pong"

    mcp_app = mounted_app(mcp)  # the transport settings app/main.py mounts with

    @contextlib.asynccontextmanager
    async def lifespan(_app):
        async with mcp.session_manager.run():
            yield

    app = FastAPI(lifespan=lifespan)
    app.middleware("http")(auth_middleware)
    app.mount("/mcp", mcp_app)
    return TestClient(app)


_INIT = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "initialize",
    "params": {
        "protocolVersion": "2025-06-18",
        "capabilities": {},
        "clientInfo": {"name": "ci", "version": "1"},
    },
}
_HEADERS = {
    "Authorization": "Bearer tok-123",
    "Accept": "application/json, text/event-stream",
    "Content-Type": "application/json",
}


def test_mcp_rejects_anonymous(mcp_client):
    with mcp_client as c:
        r = c.post("/mcp/", json=_INIT)
        assert r.status_code == 401


def test_mcp_initialize_with_bearer(mcp_client):
    with mcp_client as c:
        r = c.post("/mcp/", json=_INIT, headers=_HEADERS)
        assert r.status_code == 200
        assert "text/event-stream" in r.headers.get("content-type", "")
        assert '"result"' in r.text
        assert "protocolVersion" in r.text


def test_mcp_get_probe_is_open_200(mcp_client):
    # A GET health-check (what MCP clients like tvremix "Test" with) returns a friendly
    # 200 — not the stateless transport's spec-405 that some clients read as "server down".
    # Open (no token) by design; it exposes nothing sensitive. POST stays Bearer-gated.
    with mcp_client as c:
        for path in ("/mcp", "/mcp/"):
            r = c.get(path)  # no Authorization header
            assert r.status_code == 200
            assert r.json().get("transport") == "streamable-http"


def test_mcp_answers_a_real_hostname_not_421(mcp_client):
    """🔴 Behind the proxy every request carries the site's own `Host`. mcp 2.x turns the SDK's
    DNS-rebinding guard ON for a mounted app unless told otherwise, and then answers such a request
    `421 Invalid Host header` — the feed would look down on the box while every local test passed.
    `mounted_app()` turns it off; our Bearer/session gate is the protection."""
    with mcp_client as c:
        r = c.post("/mcp/", json=_INIT, headers={**_HEADERS, "Host": "terminal.example.com"})
        assert r.status_code == 200, f"{r.status_code} {r.text[:200]}"
