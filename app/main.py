"""FastAPI application entry point.

Public version. It mounts only the public data routers. It holds no execution route.

Run locally:
    uvicorn app.main:app --reload
"""

from __future__ import annotations

from app import stack_dump

# Install the stack dump first, so that a stall during import or startup can be dumped too.
stack_dump.install()

import asyncio  # noqa: E402
import importlib  # noqa: E402
import logging  # noqa: E402
from contextlib import asynccontextmanager  # noqa: E402
from html import escape  # noqa: E402
from pathlib import Path  # noqa: E402

from fastapi import FastAPI, HTTPException, Request  # noqa: E402
from fastapi.responses import (  # noqa: E402
    FileResponse,
    HTMLResponse,
    RedirectResponse,
    Response,
)
from fastapi.staticfiles import StaticFiles  # noqa: E402
from pydantic import BaseModel  # noqa: E402

from app import db as _db  # noqa: E402
from app import errors  # noqa: E402
from app.auth import (  # noqa: E402
    ROLE_ADMIN,
    ROLE_RANK,
    ROLE_SUPER_ADMIN,
    ROLE_USER,
    SESSION_COOKIE,
    auth_middleware,
    can_manage,
    current_user,
    is_primary_owner,
    is_staff,
    login_rate_limit_keys,
    login_rate_limiter,
    safe_redirect_target,
    session_user,
    set_session_cookie,
    users,
)
from app.permissions import require  # noqa: E402
from config import APP_VERSION, get_settings  # noqa: E402
from mcp_server import mcp as data_mcp  # noqa: E402
from mcp_server import mounted_app  # noqa: E402

log = logging.getLogger("uvicorn.error")
settings = get_settings()

_mcp_app = mounted_app()
#: The session manager that `_mcp_app` was built with. A later `mounted_app()` call replaces it.
_mcp_session_manager = data_mcp.session_manager

#: The service modules that run a background worker. Each one is a safe no-op until enabled.
_WORKERS = ("stream", "oanda_stream", "crypto_stream", "tickstream_feed")


def _workers(action: str) -> None:
    """Call `start` or `stop` on each worker. A failure never blocks startup or shutdown."""
    for name in _WORKERS:
        try:
            getattr(importlib.import_module(f"services.{name}"), action)()
        except Exception:  # noqa: BLE001 - a worker never blocks the app
            log.warning("%s worker %s skipped", name, action, exc_info=True)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    """Startup on the main thread: log hygiene, native preloads, the seed book, the schedulers."""
    logging.getLogger("asyncio").setLevel(logging.CRITICAL)

    # Providers put API keys in query strings. Quiet the URL loggers and redact what remains.
    from app.log_redaction import install as install_redaction
    from app.log_redaction import quiet_url_loggers

    quiet_url_loggers()
    install_redaction()

    from app import memory_watch, native_preload, wedge_watchdog

    if settings.native_preload:
        native_preload.preload()
    wedge_watchdog.start(settings.wedge_watchdog_s, exit_on_wedge=settings.wedge_watchdog_exit)
    memory_watch.start(settings.memory_watch_jump_mib,
                       slow_mib=settings.memory_watch_slow_mib,
                       slow_window_s=settings.memory_watch_slow_window_s,
                       warmup_s=settings.memory_watch_warmup_s,
                       slow_blocks_per_day=settings.memory_watch_slow_blocks_per_day,
                       timeline_s=settings.memory_watch_timeline_s)

    # Seed the reference instruments on first boot, so the terminal is not blank.
    try:
        from services import instruments as _instruments

        _instruments.seed_defaults(owner=_db.primary_owner())
    except Exception:  # noqa: BLE001 - a seed failure never blocks startup
        log.warning("instrument seed skipped", exc_info=True)

    from app.precache import start as start_precache

    stop_precache = start_precache(settings.precache_interval_min)
    _workers("start")
    async with _mcp_session_manager.run():
        try:
            yield
        finally:
            stop_precache()
            wedge_watchdog.stop()
            memory_watch.stop()
            _workers("stop")


app = FastAPI(
    title=settings.app_name,
    description="Multi-asset market data terminal. Data and analytics only, no execution.",
    version=APP_VERSION,
    lifespan=lifespan,
)

# Access control wraps every request, also the MCP mount and the static files.
app.middleware("http")(auth_middleware)


#: The public routers. Keep this list equal to the `app/routers/*` lines of `oss/allowlist.txt`.
PUBLIC_ROUTERS = (
    "api_tokens",
    "chart",
    "cot",
    "crypto_stream",
    "data",
    "history",
    "macro",
    "oanda_candles",
    "oanda_stream",
    "stream",
    "tickstream_feed",
)

#: The routers that are mounted.
MOUNTED_ROUTERS: list[str] = []

#: The routers that could not be imported, with the missing module. Shown on `/health`.
MISSING_ROUTERS: dict[str, str] = {}


def _mount_routers() -> None:
    """Mount each public router. A router that needs a missing module is recorded as missing."""
    for name in PUBLIC_ROUTERS:
        try:
            module = importlib.import_module(f"app.routers.{name}")
        except ImportError as exc:
            MISSING_ROUTERS[name] = errors.missing(exc)
            log.warning("router %s not mounted: %s", name, MISSING_ROUTERS[name])
            continue
        app.include_router(module.router)
        MOUNTED_ROUTERS.append(name)


_mount_routers()


@app.get("/health", tags=["meta"])
def health(request: Request) -> dict:
    """Liveness check. Never behind auth. Operational detail only for a signed-in caller."""
    s = get_settings()
    public = {"status": "ok", "app": s.app_name, "build": {"version": APP_VERSION}}
    keyless_dev = (not s.auth_enabled) and s.allow_keyless
    if not (keyless_dev or current_user(request)):
        return public
    return {
        **public,
        "auth_enabled": s.auth_enabled,
        "providers_configured": s.configured_providers(),
        "precache_interval_min": s.precache_interval_min,
        "routers_missing": MISSING_ROUTERS,
    }


_WEB_DIR = Path(__file__).resolve().parent.parent / "web"


@app.get("/whoami", include_in_schema=False)
def whoami(request: Request) -> dict:
    """Return the signed-in user and the role. Nulls when auth is off."""
    user = current_user(request)
    return {
        "auth_enabled": settings.auth_enabled,
        "user": user,
        "role": users.role(user),
        "staff": is_staff(users.role(user)),
        "owner": is_primary_owner(request),
        "registration_open": settings.registration_open,
    }


@app.get("/register", include_in_schema=False)
def register_page() -> HTMLResponse:
    """Serve the sign-up page. It is open only when `registration_open` is set."""
    closed = "" if settings.registration_open else (
        '<p class="err">Registration is closed. Ask an admin for an account.</p>'
    )
    html = (_WEB_DIR / "register.html").read_text(encoding="utf-8").replace("<!--CLOSED-->", closed)
    return HTMLResponse(html)


@app.post("/register", include_in_schema=False)
async def register_submit(request: Request):
    """Create a 'user' account and sign it in, when registration is open."""
    if not settings.registration_open:
        raise HTTPException(status_code=403, detail="registration is closed")
    form = await request.form()
    username = str(form.get("username", "")).strip()
    password = str(form.get("password", ""))
    if len(username) < 3 or len(password) < 8:
        raise HTTPException(status_code=400, detail="username >= 3 chars, password >= 8 chars")
    if not users.create(username, password, role="user",
                        audit={"actor": username, "via": "register"}):
        raise HTTPException(status_code=409, detail="username already taken")
    resp = RedirectResponse("/", status_code=303)
    set_session_cookie(resp, username, secure=request.url.scheme == "https")
    return resp


@app.get("/admin/users", include_in_schema=False)
def admin_list_users(request: Request) -> dict:
    """List the accounts, and what this caller may change. Needs `users.list`."""
    require(request, "users.list")
    actor_role = users.role(session_user(request))
    rows = [{**u, "can_manage": can_manage(actor_role, u["role"])} for u in users.list()]
    return {
        "users": rows,
        "registration_open": settings.registration_open,
        "actor_role": actor_role,
        "creatable_roles": [r for r in (ROLE_USER, ROLE_ADMIN) if can_manage(actor_role, r)],
        "audit": _db.account_audit_list(50),
    }


def _refuse_unless_below(actor: str, target_role: str | None) -> None:
    """Refuse a change to an account that is not below the role of the actor."""
    if not can_manage(users.role(actor), target_role):
        raise HTTPException(
            status_code=403,
            detail="you can only manage accounts below your own role"
                   + (" - a super-admin changes only through the box command"
                      if target_role == ROLE_SUPER_ADMIN else ""))


class _NewUser(BaseModel):
    username: str
    password: str
    role: str = "user"


@app.post("/admin/users", include_in_schema=False)
def admin_create_user(request: Request, body: _NewUser) -> dict:
    """Create an account below the role of the actor. Each creation is audited."""
    actor = require(request, "users.manage")
    if body.role not in ROLE_RANK:
        raise HTTPException(status_code=400,
                            detail="role must be 'user' or 'admin' (super_admin: box command)")
    if body.role == ROLE_ADMIN:
        require(request, "users.grant_admin")
    _refuse_unless_below(actor, body.role)
    if len(body.username.strip()) < 3 or len(body.password) < 8:
        raise HTTPException(status_code=400, detail="username >= 3 chars, password >= 8 chars")
    if not users.create(body.username.strip(), body.password, role=body.role,
                        audit={"actor": actor, "via": "http"}):
        raise HTTPException(status_code=409, detail="username already taken")
    return {"ok": True, "users": users.list()}


@app.post("/admin/users/{username}/disabled", include_in_schema=False)
def admin_set_disabled(request: Request, username: str, disabled: bool = True) -> dict:
    """Enable or disable an account below the role of the actor. Each change is audited."""
    actor = require(request, "users.manage")
    target_role = users.stored_role(username)
    if target_role is None:
        raise HTTPException(status_code=404, detail="no such account")
    _refuse_unless_below(actor, target_role)
    users.set_disabled(username, disabled, audit={"actor": actor, "via": "http"})
    return {"ok": True, "users": users.list()}


def _login_html(next_url: str = "/", error: str = "") -> str:
    """Render the login page with the redirect target and an error, if any."""
    html = (_WEB_DIR / "login.html").read_text(encoding="utf-8")
    html = html.replace("__NEXT__", escape(safe_redirect_target(next_url), quote=True))
    if error:
        html = html.replace("<!--ERROR-->", f'<p class="err">{escape(error)}</p>')
    return html


@app.get("/login", include_in_schema=False)
def login_page(next: str = "/") -> HTMLResponse:
    """Serve the login form."""
    return HTMLResponse(_login_html(next))


@app.post("/login", include_in_schema=False)
async def login_submit(request: Request):
    """Check the credentials, set the session cookie and redirect. Rate limited per source IP."""
    form = await request.form()
    username = str(form.get("username", ""))
    password = str(form.get("password", ""))
    next_url = str(form.get("next", "/")) or "/"
    ip_key, user_key = login_rate_limit_keys(request, username)
    rate_keys = (ip_key, user_key)
    retry_after = login_rate_limiter.retry_after((ip_key,))
    if retry_after:
        return HTMLResponse(
            _login_html(next_url, error="Too many login attempts. Try again shortly."),
            status_code=429,
            headers={"Retry-After": str(retry_after)},
        )
    delay = login_rate_limiter.soft_delay(user_key)
    if delay:
        await asyncio.sleep(delay)
    if users.verify_password(username, password):
        login_rate_limiter.reset(rate_keys)
        resp = RedirectResponse(safe_redirect_target(next_url), status_code=303)
        set_session_cookie(resp, username, secure=request.url.scheme == "https")
        return resp
    login_rate_limiter.record_failure(rate_keys)
    return HTMLResponse(
        _login_html(next_url, error="Invalid username or password."), status_code=401
    )


@app.api_route("/logout", methods=["GET", "POST"], include_in_schema=False)
def logout() -> RedirectResponse:
    """Clear the session cookie and go to the login page."""
    resp = RedirectResponse("/login", status_code=303)
    resp.delete_cookie(SESSION_COOKIE, path="/")
    return resp


# The data MCP feed. Mounted before the static files, so it takes precedence.
app.mount("/mcp", _mcp_app, name="mcp")

#: Never cache the shell. A cached shell keeps the old page after a deploy.
_SHELL_CACHE = {"Cache-Control": "no-store, must-revalidate", "Pragma": "no-cache"}

#: A separate front-end build can be mounted at `web/ui`.
_REACT_INDEX = _WEB_DIR / "ui" / "index.html"

_NO_UI_PAGE = (
    "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><title>Market Terminal</title>"
    "</head><body><h1>The UI is not available</h1><p>No UI build is mounted at "
    "<code>web/ui</code>. The API still answers.</p></body></html>"
)


@app.api_route("/", methods=["GET", "HEAD"], include_in_schema=False)
@app.api_route("/index.html", methods=["GET", "HEAD"], include_in_schema=False)
def spa_shell() -> Response:
    """Redirect to the UI at `/ui/`, or answer 503 when no UI build is mounted."""
    if not _REACT_INDEX.is_file():
        return HTMLResponse(_NO_UI_PAGE, status_code=503, headers=_SHELL_CACHE)
    return RedirectResponse("/ui/", status_code=302, headers=_SHELL_CACHE)


@app.api_route("/ui/", methods=["GET", "HEAD"], include_in_schema=False)
@app.api_route("/ui/index.html", methods=["GET", "HEAD"], include_in_schema=False)
def react_shell() -> Response:
    """Serve the mounted UI index.html, never cached. 404 when no build is mounted."""
    if not _REACT_INDEX.is_file():
        raise HTTPException(status_code=404, detail="Not Found")
    return FileResponse(_REACT_INDEX, media_type="text/html", headers=_SHELL_CACHE)


# Serve web/ at the root. Mounted last, so every API route above takes precedence.
app.mount("/", StaticFiles(directory=str(_WEB_DIR), html=True), name="web")
