"""Access control for the public deploy (Phase A8).

The terminal is single-user research today, but once it's reachable on the
internet the web UI, REST API, and mounted MCP feed all have to be gated. This
module is that gate, with two credential paths that share **one** identity
layer:

* **Browser** → a `/login` page sets a signed **session cookie**.
* **Programmatic clients** (Alice / MCP / API) → an `Authorization: Bearer
  <token>` header.

Both resolve through `Users`, which today is a single admin from the
environment. It is deliberately shaped so a **database-backed user store +
self-service registration** drops in later by replacing `Users` alone — the
middleware, cookie signing, and routes never need to change.

When neither a token nor an admin password is configured (`auth_enabled` is
false), the middleware is a no-op, so keyless local dev is unchanged.

Cookie signing is dependency-free (HMAC-SHA256), so this adds no new packages.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import os
import secrets
import threading
import time
from collections import defaultdict, deque
from contextvars import ContextVar
from dataclasses import dataclass
from math import ceil
from urllib.parse import quote

from fastapi import HTTPException
from starlette.requests import Request
from starlette.responses import JSONResponse, RedirectResponse, Response

from app import db
from config import get_settings

SESSION_COOKIE = "mt_session"
SESSION_TTL = 7 * 24 * 60 * 60  # one week
LOGIN_RATE_LIMIT = 5
LOGIN_RATE_WINDOW = 5 * 60  # five minutes
# The account-identifier key is throttled with a bounded SOFT DELAY instead of a hard
# block. A hard block on the account key is an account-lockout DoS: anyone who knows a
# username can flood failures from throwaway IPs and keep the real owner locked out
# (the block only clears on a successful login the owner can no longer perform). A soft
# delay slows online password-guessing of one account without ever denying the true
# owner — a correct password still succeeds after at most SOFT_DELAY_CAP seconds.
LOGIN_SOFT_DELAY_STEP = 0.5
LOGIN_SOFT_DELAY_CAP = 3.0

# Paths reachable without authentication: liveness, the login/registration flows,
# and the favicon (browsers request it pre-login).
# /webhook/tradingview is open because TradingView can't send a Bearer header; it
# is secret-gated instead (tv_webhook_secret) inside the route (ROADMAP G3).
OPEN_PATHS = {"/health", "/login", "/logout", "/register", "/favicon.ico",
              "/styles.css", "/webhook/tradingview"}

_PBKDF2_ITERATIONS = 200_000


def hash_password(password: str) -> str:
    """Salted PBKDF2-SHA256 hash → "iterations$salt_hex$hash_hex" (stdlib only)."""
    salt = os.urandom(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, _PBKDF2_ITERATIONS)
    return f"{_PBKDF2_ITERATIONS}${salt.hex()}${dk.hex()}"


def verify_hash(password: str, stored: str) -> bool:
    """Constant-time check of a password against a stored PBKDF2 hash."""
    try:
        iterations, salt_hex, hash_hex = stored.split("$")
        dk = hashlib.pbkdf2_hmac(
            "sha256", password.encode(), bytes.fromhex(salt_hex), int(iterations)
        )
    except Exception:  # noqa: BLE001 — a malformed hash is just "no match"
        return False
    return secure_equals(dk.hex(), hash_hex)


# --------------------------------------------------------------------------- #
# Roles — staff axis A of docs/permissions.md §2, lowest to highest.            #
# --------------------------------------------------------------------------- #
#: A role is DATA in `users.role`, never a scattered literal. `super_admin` is the only role that
#: may grant `admin` (`users.grant_admin`); it holds everything `admin` holds.
ROLE_USER = "user"
ROLE_ADMIN = "admin"
ROLE_SUPER_ADMIN = "super_admin"
ROLE_RANK: dict[str, int] = {ROLE_USER: 0, ROLE_ADMIN: 1, ROLE_SUPER_ADMIN: 2}
#: Roles that pass every admin gate. Checking `role == "admin"` instead is the bug this exists to
#: prevent: it would silently strip a super-admin of every admin power.
STAFF_ROLES = frozenset({ROLE_ADMIN, ROLE_SUPER_ADMIN})


def is_staff(role: str | None) -> bool:
    """Whether `role` passes an admin gate (admin or super-admin)."""
    return role in STAFF_ROLES


def can_manage(actor_role: str | None, target_role: str | None) -> bool:
    """STRICT HIERARCHY (owner decision 2026-09-27): a staff account creates, disables or
    re-enables only accounts strictly BELOW its own role. So an admin manages users, a
    super-admin manages users and admins, and nobody manages a peer or a superior — which is what
    stops one admin locking out another, or a super-admin, through the UI. A super-admin account
    is changed only through the audited box command (`python -m app.accounts`)."""
    if not is_staff(actor_role):
        return False
    return ROLE_RANK.get(target_role or "", 99) < ROLE_RANK[actor_role]


# --------------------------------------------------------------------------- #
# Identity — DB-backed user store (ROADMAP F2) with an env-admin bootstrap.     #
# --------------------------------------------------------------------------- #
#: Owner keys the system itself uses (the global token's principal, keyless local mode's tenant):
#: no real account may take one. Spelled literally — `GLOBAL_TOKEN_OWNER` is defined further down.
_RESERVED_USERNAMES = frozenset({"token", db.LOCAL_DATA_OWNER})


class Users:
    """Account store: a SQLite `users` table, plus the env admin
    (ADMIN_USERNAME/ADMIN_PASSWORD) as an always-available bootstrap login."""

    def _is_env_admin(self, username: str, password: str) -> bool:
        s = get_settings()
        if not s.admin_password:
            return False
        # Both operands are form fields, so both must survive non-ASCII: an accented character
        # in a password made this raise, and login answered 500 instead of "wrong password".
        return secure_equals(username, s.admin_username) and secure_equals(
            password, s.admin_password
        )

    def verify_password(self, username: str, password: str) -> bool:
        """True if the credentials match an enabled DB user or the env admin."""
        u = db.user_get(username)
        if u and not u["disabled"] and verify_hash(password, u["pw_hash"]):
            return True
        return self._is_env_admin(username, password)

    def role(self, username: str | None) -> str | None:
        """The role (`ROLE_*`) of a known, enabled account; else None.

        The env admin is the BREAK-GLASS super-admin (owner decision 2026-09-27): it exists by
        configuration on the box, outside the database, so no database change can lock the
        operator out of granting and revoking staff roles."""
        if not username:
            return None
        u = db.user_get(username)
        if u:
            return None if u["disabled"] else u["role"]
        s = get_settings()
        if s.admin_password and secure_equals(username, s.admin_username):
            return ROLE_SUPER_ADMIN
        return None

    def stored_role(self, username: str) -> str | None:
        """The role an account HOLDS, disabled or not — what the hierarchy compares against when
        re-enabling one. `role()` answers None for a disabled account, which is right for access
        and wrong for "may you manage this account". None only for an unknown username."""
        u = db.user_get(username)
        if u:
            return u["role"]
        s = get_settings()
        if s.admin_password and username == s.admin_username:
            return ROLE_SUPER_ADMIN
        return None

    def exists(self, username: str) -> bool:
        if db.user_get(username) is not None:
            return True
        s = get_settings()
        return bool(s.admin_password and username == s.admin_username)

    def create(self, username: str, password: str, role: str = ROLE_USER,
               audit: dict | None = None) -> bool:
        """Create a user; False if the username is taken. With `audit` ({actor, via}), the
        account and its `account_audit` row are written in ONE transaction.

        🔴 The pseudo-owners are TAKEN by the system (brief 19 review F2, 2026-09-30): a session
        cookie's owner is its username, so an account named `token` would BE the global token's
        principal — which `db.registry_tenant` (D10) maps to the operator's registry — and one
        named `__local__` would be keyless local mode's tenant. Refused like any taken name."""
        if role not in ROLE_RANK:
            raise ValueError(f"unknown role {role!r}")
        if (username or "").strip().lower() in _RESERVED_USERNAMES or self.exists(username):
            return False
        return db.user_create(username, hash_password(password), role, audit=audit)

    def list(self) -> list[dict]:
        return db.user_list()

    def set_disabled(self, username: str, disabled: bool, audit: dict | None = None) -> bool:
        return db.user_set_disabled(username, disabled, audit=audit)

    def set_role(self, username: str, role: str, audit: dict) -> bool:
        """Change a DB account's role, audited in the same transaction. Only the box command
        (`app/accounts.py`) calls this; no HTTP route changes an existing account's role."""
        if role not in ROLE_RANK:
            raise ValueError(f"unknown role {role!r}")
        return db.user_set_role(username, role, audit=audit)


users = Users()


def secure_equals(presented: str | bytes | None, expected: str | bytes | None) -> bool:
    """Constant-time equality that CANNOT raise on hostile input.

    🔴 `hmac.compare_digest` raises `TypeError` on `str` arguments containing non-ASCII
    characters. Every credential comparison here takes an attacker-controlled string — a Bearer
    header, a `?token=`, a login form field, a cookie signature, a webhook secret — so a single
    non-ASCII byte turned an authentication FAILURE into an unhandled 500. Found on the box
    2026-08-09: `Authorization: Bearer mt_…` (a U+2026 ellipsis) returned 500 where 401 was the
    only correct answer.

    That is three defects in one: an unauthenticated request could crash a surface (the rule is
    that a read degrades, never crashes), a 500 leaks that the input reached the comparison at
    all, and any account whose PASSWORD contained a non-ASCII character could never log in.

    Comparing the UTF-8 BYTES is both the fix and the more correct comparison: credentials are
    byte strings, and `compare_digest` on bytes has no such restriction. Timing behaviour is
    unchanged. A `None` or missing value compares as empty rather than raising.
    """
    if isinstance(presented, str):
        presented = presented.encode("utf-8", "surrogatepass")
    if isinstance(expected, str):
        expected = expected.encode("utf-8", "surrogatepass")
    return hmac.compare_digest(presented or b"", expected or b"")


def verify_token(token: str) -> bool:
    """True if `token` is the configured global Bearer token (constant-time)."""
    s = get_settings()
    if not s.auth_token:
        return False
    return secure_equals(token, s.auth_token)


# --------------------------------------------------------------------------- #
# Per-user API tokens — the tenant fix (docs/vision.md §8).                     #
# --------------------------------------------------------------------------- #
#: Recognisable, greppable, and it makes an accidentally-committed key findable in a secret
#: scan. `<PREFIX>_<public lookup id>_<secret>`.
_TOKEN_PREFIX = "mt"
#: The prefix is HEX, not urlsafe-base64, on purpose: `secrets.token_urlsafe` can emit "_", and
#: the prefix is parsed out by splitting on "_" — an underscore inside it would silently yield
#: the wrong lookup key and the token would never resolve. The secret may contain underscores
#: safely because it is the final split field and is hashed whole.
_PREFIX_BYTES = 6          # → 12 hex chars; public, indexed, not secret
_SECRET_BYTES = 32         # 256 bits — why a plain SHA-256 is right here (see below)


def _token_hash(token: str) -> str:
    """SHA-256 of the whole token.

    Deliberately NOT PBKDF2. A password is low-entropy and needs a slow KDF to survive an
    offline guess; an API token is 32 bytes of `secrets` entropy, so there is nothing to
    brute-force and a slow hash would only add latency to every single API request. The
    comparison is still constant-time.
    """
    return hashlib.sha256(token.encode()).hexdigest()


#: What a token is allowed to do. Deliberately COARSE — three scopes a person can reason about
#: at mint time, not a permission matrix nobody will read.
#:
#:   read   — GET/HEAD anything the OWNER could read (their tenant, never another's)
#:   write  — POST/PUT/PATCH/DELETE, i.e. mutate the owner's data
#:   mcp    — reach the agent feed at /mcp
#:
#: 🔴 A SCOPE NARROWS; IT NEVER WIDENS. A token can only ever do what its OWNER could do — the
#: account's role is still checked separately, so "mint a key with mcp scope" is not a route to
#: privilege an ordinary account does not have. Scopes exist so a key can be given LESS than its
#: owner (a read-only dashboard key, a write key that cannot reach the agent feed), which is the
#: whole point of least privilege.
API_SCOPES = ("read", "write", "mcp")

#: A key that can ONLY post TradingView alerts into its owner's tenant (database phase 2, P0.4 /
#: D6). It carries none of `read`/`write`/`mcp`, so as a Bearer it is refused on every route
#: (`_scope_for_request`), and it lives in a webhook URL, where TradingView puts it. Never part
#: of a FULL key: a key minted for a dashboard must not double as a webhook credential.
WEBHOOK_TRADINGVIEW = "webhook:tradingview"
#: Every scope a caller may request, in display order.
MINTABLE_SCOPES = (*API_SCOPES, WEBHOOK_TRADINGVIEW)

#: A token minted before scopes existed. Treated as FULL rather than empty: narrowing a key
#: someone already deployed would break their integration on an upgrade they did not request.
_LEGACY_FULL_SCOPES = frozenset(API_SCOPES)


def normalize_scopes(scopes: object) -> list[str]:
    """Clean a caller-supplied scope list down to the known set, order-stable and deduped.

    An unknown scope is DROPPED, never an error: a client sending a scope from a newer version
    should get less power, not a 500. Dropping is the safe direction.
    """
    if scopes is None:
        return list(API_SCOPES)
    if isinstance(scopes, str):
        scopes = scopes.split(",")
    wanted = {str(s).strip().lower() for s in scopes}
    return [s for s in MINTABLE_SCOPES if s in wanted]


def issue_api_token(username: str, name: str | None = None,
                    scopes: list[str] | None = None) -> str:
    """Mint a token for `username` and return it ONCE — the secret is never stored, so it can
    never be shown again. The caller must surface that to the user.

    `scopes=None` mints a FULL key (every scope its owner could use), which is what every caller
    got before scopes existed — so an unchanged call site keeps its behaviour exactly.
    """
    prefix = secrets.token_hex(_PREFIX_BYTES)
    secret = secrets.token_urlsafe(_SECRET_BYTES)
    token = f"{_TOKEN_PREFIX}_{prefix}_{secret}"
    db.api_token_add(prefix, username, _token_hash(token), name,
                     ",".join(normalize_scopes(scopes)))
    return token


def token_scopes(token: str) -> frozenset[str]:
    """The scopes carried by this token. A legacy (NULL-scope) token reads as FULL.

    ⚠️ Goes through the SAME verified resolution as `resolve_api_token` — hash comparison and the
    account check included. A separate prefix-only lookup here would answer for a token whose
    SECRET never matched, and two lookup paths for one credential is how they drift apart.

    An unresolvable token returns an EMPTY set rather than raising — the caller is a gate, and a
    gate that raises on a bad credential turns an auth failure into a 500 (see `secure_equals`).
    """
    resolved = resolve_api_token_full(token)
    return resolved[1] if resolved else frozenset()


def _scope_for_request(path: str, method: str) -> str:
    """Which scope this request needs. Method-based, so a new route inherits the rule for free.

    ⚠️ The MCP feed needs `mcp` REGARDLESS of method — a JSON-RPC call is a POST whose body may
    be a pure read, so classifying it by HTTP method would demand `write` for reading the board.
    """
    if path.rstrip("/") == "/mcp":
        return "mcp"
    return "read" if method.upper() in ("GET", "HEAD", "OPTIONS") else "write"


def resolve_api_token(token: str) -> str | None:
    """The username owning this API token, or None. See `resolve_api_token_full`."""
    resolved = resolve_api_token_full(token)
    return resolved[0] if resolved else None


def resolve_api_token_full(token: str) -> tuple[str, frozenset[str]] | None:
    """`(username, scopes)` for a VALID token, else None.

    🔴 THIS IS THE TENANT BOUNDARY. Returning a real username is the whole point: before per-user
    tokens every Bearer client resolved to the single sentinel `"token"`, so one operator's API
    writes were invisible to their own browser session, and two accounts with API access would
    have shared one tenant outright.

    A disabled or deleted account's token stops working here rather than at some later check —
    the account is the authority, and a key that outlives it is a standing hole.
    """
    if not token or not token.startswith(f"{_TOKEN_PREFIX}_"):
        return None
    parts = token.split("_", 2)
    if len(parts) != 3 or not parts[1]:
        return None
    row = db.api_token_get(parts[1])
    if row is None:
        return None
    if not secure_equals(_token_hash(token), str(row["token_hash"])):
        return None
    username = str(row["username"])
    if users.role(username) is None:            # disabled / removed account
        return None
    db.api_token_touch(parts[1])
    raw = row["scopes"] if "scopes" in row.keys() else None
    scopes = _LEGACY_FULL_SCOPES if raw is None or str(raw).strip() == "" \
        else frozenset(normalize_scopes(raw))
    return username, scopes


# --------------------------------------------------------------------------- #
# Signed session cookie (HMAC-SHA256, no external dependency).                  #
# --------------------------------------------------------------------------- #
def _secret() -> bytes:
    """Key for cookie signatures. Prefers an explicit SESSION_SECRET so logins
    survive redeploys; falls back to the Bearer token, then the admin password.
    The fallback keeps admin-password-only deployments secure while making a
    password rotation invalidate existing sessions. All inputs are hashed so
    the raw secret never becomes the literal HMAC key."""
    s = get_settings()
    raw = s.session_secret or s.auth_token or s.admin_password
    if not raw:
        raise RuntimeError("cannot sign sessions without configured credentials")
    return hashlib.sha256(raw.encode()).digest()


def can_sign_sessions() -> bool:
    """True when a signing secret can be derived (see `_secret`).

    False only in keyless local dev (no session_secret / auth_token / admin_password),
    where `auth_enabled` is also false — so the middleware is a no-op and a session
    cookie is neither signable nor needed. Any real deploy configures a credential, so
    this is always true there.
    """
    s = get_settings()
    return bool(s.session_secret or s.auth_token or s.admin_password)


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _sign(body: str) -> str:
    return _b64(hmac.new(_secret(), body.encode(), hashlib.sha256).digest())


def issue_session(username: str) -> str:
    """Mint a signed `body.signature` session value for `username`."""
    exp = int(time.time()) + SESSION_TTL
    body = _b64(f"{username}:{exp}".encode())
    return f"{body}.{_sign(body)}"


def verify_session(cookie: str) -> str | None:
    """Return the username if the cookie is well-formed, unexpired, and the
    signature checks out. DB-backed accounts must also still be enabled."""
    try:
        body, sig = cookie.rsplit(".", 1)
    except ValueError:
        return None
    try:
        # `sig` comes straight off the cookie, so it can carry anything a client sends.
        valid_signature = secure_equals(sig, _sign(body))
    except RuntimeError:
        return None
    if not valid_signature:
        return None
    try:
        pad = "=" * (-len(body) % 4)
        username, exp_raw = base64.urlsafe_b64decode(body + pad).decode().rsplit(":", 1)
        exp = int(exp_raw)
    except Exception:  # noqa: BLE001 — any decode failure is just "invalid"
        return None
    if exp < int(time.time()):
        return None
    if username == "token":
        return username
    return username if users.role(username) is not None else None


def safe_redirect_target(target: str) -> str:
    """Return a same-origin absolute path, or ``/`` for an unsafe target."""
    if (
        not target.startswith("/")
        or target.startswith("//")
        or target.startswith("/\\")
        or "\r" in target
        or "\n" in target
    ):
        return "/"
    return target


class LoginRateLimiter:
    """Small in-process sliding-window limiter for failed login attempts."""

    def __init__(
        self,
        *,
        limit: int = LOGIN_RATE_LIMIT,
        window: int = LOGIN_RATE_WINDOW,
    ) -> None:
        self.limit = limit
        self.window = window
        self._failures: dict[str, deque[float]] = defaultdict(deque)
        self._lock = threading.Lock()

    def retry_after(self, keys: tuple[str, ...], *, now: float | None = None) -> int:
        """Seconds until all supplied keys may try again; zero means allowed.

        Read-only: never creates a bucket (so probing /login with fresh
        usernames/IPs can't grow the map) and evicts a bucket that prunes empty.
        """
        current = time.monotonic() if now is None else now
        retry = 0
        with self._lock:
            for key in keys:
                attempts = self._failures.get(key)
                if attempts is None:
                    continue
                self._prune(attempts, current)
                if not attempts:
                    self._failures.pop(key, None)
                    continue
                if len(attempts) >= self.limit:
                    retry = max(retry, ceil(self.window - (current - attempts[0])))
        return max(0, retry)

    def soft_delay(self, key: str, *, now: float | None = None) -> float:
        """Seconds to *throttle* (not block) a single key from its recent failures.

        Unlike :meth:`retry_after` this never denies access — it returns a small,
        capped delay that grows with the failure count past the limit — so it is
        safe to apply to the account identifier without creating a lockout DoS.
        Read-only: prunes and evicts an empty bucket, never creates one.
        """
        current = time.monotonic() if now is None else now
        with self._lock:
            attempts = self._failures.get(key)
            if attempts is None:
                return 0.0
            self._prune(attempts, current)
            if not attempts:
                self._failures.pop(key, None)
                return 0.0
            excess = len(attempts) - self.limit + 1
            if excess <= 0:
                return 0.0
            return min(LOGIN_SOFT_DELAY_CAP, LOGIN_SOFT_DELAY_STEP * excess)

    def record_failure(self, keys: tuple[str, ...], *, now: float | None = None) -> None:
        current = time.monotonic() if now is None else now
        with self._lock:
            for key in keys:
                attempts = self._failures[key]
                self._prune(attempts, current)
                attempts.append(current)

    def reset(self, keys: tuple[str, ...]) -> None:
        with self._lock:
            for key in keys:
                self._failures.pop(key, None)

    def clear(self) -> None:
        """Clear all buckets."""
        with self._lock:
            self._failures.clear()

    def _prune(self, attempts: deque[float], now: float) -> None:
        cutoff = now - self.window
        while attempts and attempts[0] <= cutoff:
            attempts.popleft()


login_rate_limiter = LoginRateLimiter()


def _client_ip(request: Request) -> str:
    """Best-effort real client IP for rate-limiting.

    The terminal runs behind a single trusted reverse proxy (Caddy), so
    ``request.client.host`` is the proxy's address — identical for every browser
    client, which would turn a per-source limiter into a global lockout. The
    proxy appends the peer it accepted the connection from to ``X-Forwarded-For``,
    so the RIGHTMOST hop is the address it actually saw (a client-supplied
    left-hand value can't displace it). Fall back to the socket peer when no
    proxy header is present (direct/local access, tests)."""
    xff = request.headers.get("x-forwarded-for", "")
    if xff:
        last = xff.split(",")[-1].strip()
        if last:
            return last
    return request.client.host if request.client else "unknown"


def login_rate_limit_keys(request: Request, username: str) -> tuple[str, str]:
    """Rate-limit both the source address and normalized account identifier."""
    return f"ip:{_client_ip(request)}", f"user:{username.strip().casefold()}"


def set_session_cookie(resp: Response, username: str, *, secure: bool) -> None:
    """Attach a fresh session cookie for `username` to `resp`.

    No-op when sessions can't be signed (keyless dev): `issue_session` would raise
    `RuntimeError` from `_secret()` → an uncaught HTTP 500 on login/register. In that
    mode auth is disabled, so every request is already allowed without a cookie."""
    if not can_sign_sessions():
        return
    resp.set_cookie(
        SESSION_COOKIE,
        issue_session(username),
        max_age=SESSION_TTL,
        httponly=True,
        samesite="lax",
        secure=secure,
        path="/",
    )


def _wants_html(request: Request) -> bool:
    """A browser navigation (GET expecting HTML) — redirect it to /login rather
    than returning a JSON 401."""
    return request.method == "GET" and "text/html" in request.headers.get("accept", "")


# --------------------------------------------------------------------------- #
# The middleware.                                                              #
#: The tenant a request authenticated with the single GLOBAL `AUTH_TOKEN` lands in. Kept as a
#: distinct pseudo-account, unchanged, so existing rows and existing integrations (Alice,
#: `deploy/verify.sh`) keep working exactly as before. It is a SHARED identity by
#: construction — every holder of that one secret is this same tenant — which is precisely why
#: per-user tokens exist and why this should be treated as legacy.
GLOBAL_TOKEN_OWNER = "token"


def current_user(request: Request) -> str | None:
    """Who's making this request: a username from a valid session cookie or a **per-user API
    token**, the legacy sentinel `token` for the shared global Bearer secret, or None.

    Per-user tokens are checked FIRST. They carry a real account, so resolving one means the
    request lands in that person's tenant instead of the shared `token` bucket — the whole point
    of the change (docs/vision.md §8).
    """
    auth = request.headers.get("authorization", "")
    if auth.startswith("Bearer "):
        presented = auth[7:]
        owner = resolve_api_token(presented)
        if owner:
            return owner
        if verify_token(presented):
            return GLOBAL_TOKEN_OWNER
    cookie = request.cookies.get(SESSION_COOKIE)
    return verify_session(cookie) if cookie else None


def session_user(request: Request) -> str | None:
    """The username ONLY when the request carries a real session cookie — never an API key.

    🔴 `data_owner` deliberately cannot tell these apart: a per-user token resolves to its
    owner's username, which is the entire point. But some actions must require the HUMAN
    credential, and "who are you" is a different question from "how did you prove it".

    Minting an API token is the motivating case. A key that can mint keys makes revocation
    meaningless — revoke the leaked one and it has already issued three replacements. Caught by
    its own test, which passed a per-user token to `POST /api-tokens` and got a 201.
    """
    cookie = request.cookies.get(SESSION_COOKIE)
    if not cookie:
        return None
    username = verify_session(cookie)
    # The `?token=` convenience path drops a cookie for the global-token pseudo-account; that is
    # still not a person, so it does not count as a human credential here.
    return None if username == GLOBAL_TOKEN_OWNER else username


def data_owner(request: Request) -> str:
    """Stable tenant key for account-owned rows, including explicit keyless local mode."""
    return current_user(request) or db.LOCAL_DATA_OWNER


def resolve_tenant(owner: str) -> str:
    """The shared global-token pseudo-account resolved to the operator's tenant (owner decision
    D10, 2026-09-27: only the operator and the operator's own tools hold `AUTH_TOKEN`).

    Applied where a table became per-tenant AFTER that decision (TradingView signals and the old
    executor tables, P0.4), so writes on the global token and the
    operator's browser session read the same rows. Older tables still stamp `token` and are
    mapped by the Postgres backfill (docs/database-phase2.md §4.2), not here.
    """
    return db.primary_owner() if owner == GLOBAL_TOKEN_OWNER else owner


def tenant_owner(request: Request) -> str:
    """`data_owner`, with the global token resolved to the operator's tenant (`resolve_tenant`)."""
    return resolve_tenant(data_owner(request))


@dataclass(frozen=True)
class Principal:
    """WHO the HTTP request in flight is — tenant, role, and (for an API key) its scopes.

    🔴 THIS EXISTS FOR THE TOOL LAYERS, AND FOR NOTHING ELSE. A FastMCP tool and the assistant's
    LLM tool dispatch are called by a framework that passes them their declared arguments and
    nothing more — there is no request parameter to add. Before this, both resolved to the
    OPERATOR's registry regardless of whose key called, which is correct for one operator and a
    cross-tenant read with two customers.

    ⚠️ A ROUTER MUST NEVER READ THIS. Routers have a `Request`; `data_owner(request)` and
    `require_admin(request)` are explicit, testable, and cannot be wrong. An ambient value read
    from the wrong place is exactly the class of bug tenancy work exists to remove — so this is
    deliberately awkward to reach for.

    * `role`   — `super_admin` / `admin` / `user`, or **None for an unauthenticated request**. The gate below
      answers most of those with a 401, but OPEN_PATHS reach the app without a credential, so
      "a request with no role" is a real state and must be distinguishable from "no request".
    * `scopes` — the scopes of the API key that authenticated this request, or **None when the
      caller is not a scoped key** (a session cookie, the legacy global token, keyless dev).
      `None` therefore means "unrestricted by scope", never "no scopes".
    """

    owner: str
    role: str | None
    scopes: frozenset[str] | None


#: The principal of the HTTP request in flight, for code that has NO `Request` to hand.
#: `None` means there is no HTTP request AT ALL — see `current_principal`.
_CURRENT_PRINCIPAL: ContextVar[Principal | None] = ContextVar(
    "mt_current_principal", default=None
)


def current_principal() -> Principal | None:
    """The principal of the HTTP request in flight, or **None when there is no request at all**.

    `None` is a real answer, not a failure: `python mcp_server.py` over stdio has no HTTP layer,
    and neither does a background job or a test. The caller decides what that means — it must
    NOT be quietly turned into a principal here, because "nobody asked" and "the operator asked"
    are different facts.
    """
    return _CURRENT_PRINCIPAL.get()


def current_owner() -> str | None:
    """The tenant of the HTTP request in flight, or None when there is no request at all."""
    principal = _CURRENT_PRINCIPAL.get()
    return principal.owner if principal else None


def resolve_principal(request: Request) -> Principal:
    """Everything the gate knows about this caller, resolved ONCE.

    The tenant half is exactly `data_owner`'s answer (same credential order: per-user key, then
    the legacy global token, then the session cookie) — this adds the role and scopes beside it
    so the tool layers can enforce per-tool access without a second credential resolution.

    The legacy global `AUTH_TOKEN` resolves to **admin**, matching `require_admin`, which has
    always treated it as privileged: it is the operator's own secret from `.env` and already
    reaches every admin REST route.
    """
    auth = request.headers.get("authorization", "")
    if auth.startswith("Bearer "):
        presented = auth[7:]
        resolved = resolve_api_token_full(presented)
        if resolved:
            username, scopes = resolved
            return Principal(owner=username, role=users.role(username), scopes=scopes)
        if verify_token(presented):
            return Principal(owner=GLOBAL_TOKEN_OWNER, role="admin", scopes=None)

    cookie = request.cookies.get(SESSION_COOKIE)
    username = verify_session(cookie) if cookie else None
    if username == GLOBAL_TOKEN_OWNER:
        return Principal(owner=GLOBAL_TOKEN_OWNER, role="admin", scopes=None)
    if username:
        return Principal(owner=username, role=users.role(username), scopes=None)

    settings = get_settings()
    if not settings.auth_enabled and settings.allow_keyless:
        # Explicit keyless local dev: every surface is open, so the local operator IS admin —
        # the same answer `require_admin` gives in this mode.
        return Principal(owner=db.LOCAL_DATA_OWNER, role="admin", scopes=None)
    return Principal(owner=db.LOCAL_DATA_OWNER, role=None, scopes=None)


def set_current_principal(principal: Principal | None):
    """Bind the request's principal for the duration of the request. Returns the reset token.

    The middleware owns this. A contextvar (not a global) because concurrent requests are the
    normal case here — the scheduler sweeps while a browser reads — and a module-level global
    would let one request's caller leak into another's tool call.
    """
    return _CURRENT_PRINCIPAL.set(principal)


def reset_current_principal(token) -> None:
    """Unbind after the response. ALWAYS call this in a `finally`: a leaked binding would make
    the NEXT request on this task inherit the previous caller's identity."""
    _CURRENT_PRINCIPAL.reset(token)


def require_admin(request: Request) -> str:
    """Return the privileged principal or raise 403 for an ordinary account."""
    principal = current_user(request)
    settings = get_settings()
    if principal == "token":
        return principal
    if not settings.auth_enabled and settings.allow_keyless:
        return db.LOCAL_DATA_OWNER
    if is_staff(users.role(principal)):
        return str(principal)
    raise HTTPException(status_code=403, detail="admin access required")


def is_admin(request: Request) -> bool:
    """Whether this request is privileged — the non-raising sibling of `require_admin`.

    For surfaces that must DEGRADE rather than 403 for an ordinary account: an operator-only
    panel returns its empty shell with a reason (the repo's `{ok: False, reason}` shape) instead
    of erroring, so a customer sees "not available for your account", never a stack trace and
    never someone else's data. Use `require_admin` when the action must be refused outright.
    """
    try:
        require_admin(request)
    except HTTPException:
        return False
    return True


def is_primary_owner(request: Request) -> bool:
    """Whether this request is the OPERATOR'S OWN tenant (`db.primary_owner`) — not "any staff".

    For operator-only surfaces: the axis is *whose* tenant, not which role the caller holds
    (docs/permissions.md). A second admin account is refused like any customer. The
    global token resolves to the operator (D10, `resolve_tenant`); keyless local dev is the
    owner only when no account exists at all (`primary_owner` is then `__local__`)."""
    user = current_user(request)
    if user is None:
        settings = get_settings()
        return (not settings.auth_enabled and settings.allow_keyless
                and db.primary_owner() == db.LOCAL_DATA_OWNER)
    return resolve_tenant(user) == db.primary_owner()


def require_primary_owner(request: Request) -> str:
    """The operator's tenant, or 403 for every other account — staff included."""
    if not is_primary_owner(request):
        raise HTTPException(status_code=403, detail="owner only")
    return db.primary_owner()


# --------------------------------------------------------------------------- #
async def auth_middleware(request: Request, call_next):
    """Gate every request unless it carries a valid Bearer token (programmatic)
    or session cookie (browser). No-op when auth is disabled."""
    # Bind the caller (tenant + role + scopes) for the whole request, wrapping the gate rather
    # than repeating it at each `return await call_next(...)` below — there are five such paths
    # and a new one would silently miss the binding. `finally` guarantees the unbind even on a
    # raised gate.
    token = set_current_principal(resolve_principal(request))
    try:
        return await _auth_middleware(request, call_next)
    finally:
        reset_current_principal(token)


async def _auth_middleware(request: Request, call_next):
    """The gate itself — see `auth_middleware`, which binds the tenant around this."""
    path = request.url.path

    # MCP health probe: our stateless Streamable-HTTP feed serves real JSON-RPC over
    # POST and returns 405 for GET (spec-compliant — no server-initiated SSE stream).
    # Some MCP clients (e.g. the TradingView AI Chart Copilot / tvremix) "Test" the
    # endpoint with a GET and treat that 405 as "server down", so they never load the
    # tools. Short-circuit GET /mcp with a friendly 200 here (in middleware, before
    # routing — a Starlette GET route would 405 the real POST traffic). Open by design;
    # it exposes nothing sensitive, and real MCP calls (POST) still require auth below.
    if request.method in ("GET", "HEAD") and path.rstrip("/") == "/mcp":
        return JSONResponse({"ok": True, "server": "market-terminal",
                             "transport": "streamable-http", "methods": ["POST"],
                             "note": "MCP endpoint — send JSON-RPC over POST"})

    settings = get_settings()
    if not settings.auth_enabled:
        # No credentials configured. FAIL CLOSED (security audit 2026-07): serve open ONLY
        # when keyless mode is explicitly opted into (local dev). Otherwise refuse data —
        # a public deploy that forgot AUTH_TOKEN/ADMIN_PASSWORD must not sit wide open.
        # OPEN_PATHS (health/login/static) stay reachable so the misconfig is visible.
        if settings.allow_keyless or path in OPEN_PATHS:
            return await call_next(request)
        return JSONResponse(
            status_code=503,
            content={"detail": "authentication not configured — set AUTH_TOKEN or "
                               "ADMIN_PASSWORD (or ALLOW_KEYLESS=true for local dev)"},
        )

    if path in OPEN_PATHS:
        return await call_next(request)

    # 🔴 `/mcp` IS NO LONGER GATED ON AN ADMIN ACCOUNT HERE, AND THE ORDER OF THAT CHANGE WAS THE
    # WHOLE SAFETY ARGUMENT. A blanket path gate meant a paying customer could not use the agent
    # feed at all; removing it is only safe because every tool now carries its own access level
    # (`app.permissions.TOOL_LEVELS`, unmapped ⇒ admin) enforced per call by `mcp_server._guard`.
    # The `mcp` scope below still decides who reaches the feed; the tool level decides what they
    # may do once inside. **Never remove a coarse gate before the fine one is enforced.**
    #
    # 1) Bearer token — Alice / MCP / API clients.
    auth = request.headers.get("authorization", "")
    if auth.startswith("Bearer "):
        presented = auth[7:]
        resolved = resolve_api_token_full(presented)
        api_user = resolved[0] if resolved else None
        if api_user:
            # SCOPES NARROW WHAT A KEY MAY DO — checked BEFORE the role gate below, so a
            # read-only key is refused even on a path its owner is allowed to use. The role
            # check still runs after: a scope can only ever subtract from what the OWNER has.
            needed = _scope_for_request(path, request.method)
            if needed not in resolved[1]:
                return JSONResponse(
                    {"error": "insufficient_scope",
                     "detail": f"this API key lacks the '{needed}' scope",
                     "required": needed, "granted": sorted(resolved[1])},
                    status_code=403,
                )
            return await call_next(request)
        if verify_token(presented):
            return await call_next(request)

    secure = request.url.scheme == "https"

    # 2) ?token=<bearer> convenience for a browser the first time: unlock and
    #    drop a session cookie so subsequent requests don't need the query.
    qtoken = request.query_params.get("token")
    if qtoken and verify_token(qtoken):
        resp = await call_next(request)
        set_session_cookie(resp, "token", secure=secure)
        return resp

    # 3) Session cookie — a logged-in browser.
    cookie = request.cookies.get(SESSION_COOKIE)
    username = verify_session(cookie) if cookie else None
    if username:
        return await call_next(request)

    # Unauthenticated: send browsers to the login page, everyone else a 401.
    if _wants_html(request):
        return RedirectResponse(f"/login?next={quote(path)}", status_code=303)
    return JSONResponse(
        {"error": "unauthorized", "detail": "Provide a valid session cookie or Bearer token."},
        status_code=401,
    )
