"""Per-user API tokens — self-service keys that carry a real account.

`GET /api-tokens` · `POST /api-tokens` · `DELETE /api-tokens/{prefix}`.

**Why these exist (docs/vision.md §8).** One global `AUTH_TOKEN` served every programmatic
client, so a Bearer request resolved to the single sentinel tenant `token`. That split the
operator's own data in half — an MCP write landed on `token` while their browser wrote as their
username — and with more than one account holding API access it would have put every one of
them in the same tenant. A key minted here belongs to one account, so the request lands in that
person's tenant.

**Scoping is enforced in the query, not in a check the caller could forget.** Every route acts
on the caller's own account: you can only ever list or revoke your own keys, and a guessed
prefix belonging to someone else simply matches no row.

**Session-only, deliberately.** These routes use `session_user`, NOT `data_owner` — a key must
not be able to mint another key. That would make one leaked token permanent: revoke it and it
has already issued three more, so revocation would not contain the breach. `data_owner` cannot
express this, because a per-user token legitimately resolves to its owner's username; the
question here is not "who are you" but "how did you prove it". Minting requires the human
credential.
"""
from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

from app import db
from app.auth import MINTABLE_SCOPES, issue_api_token, normalize_scopes, session_user
from app.schemas import Envelope

router = APIRouter(prefix="/api-tokens", tags=["meta"])

#: A person can hold several keys (one per integration, revoked independently) but not an
#: unbounded number — an unbounded mint is a cheap way to bloat the table.
_MAX_PER_USER = 20


class TokenRequest(BaseModel):
    name: str | None = Field(None, max_length=60,
                             description="What this key is for, e.g. 'Alice' or 'laptop'")
    #: Omitted means a FULL key — every scope the owner could use, which is what minting did
    #: before scopes existed. An explicit list NARROWS it (`["read"]` = a key that can only
    #: read and cannot reach the agent feed). Unknown scopes are dropped, never an error.
    scopes: list[str] | None = Field(
        None, description=f"Subset of {list(MINTABLE_SCOPES)}; omit for a full-access key (read, write, mcp)")


def _require_account(request: Request) -> str:
    """The requesting ACCOUNT, or 403.

    A key cannot mint a key: a Bearer client authenticated by the shared global token has no
    account of its own, and letting a per-user key create more would mean revoking a leaked key
    does not contain the breach — it could already have issued replacements.
    """
    owner = session_user(request)
    if not owner:
        raise HTTPException(
            status_code=403,
            detail="sign in with an account to manage API tokens — a token cannot mint tokens")
    return owner


@router.get("", response_model=Envelope, summary="Your API tokens (never the secrets)")
def list_tokens(request: Request) -> Envelope:
    owner = _require_account(request)
    return Envelope(data={"ok": True, "tokens": db.api_tokens_list(owner), "owner": owner},
                    provider="auth", freshness="live")


@router.post("", response_model=Envelope, status_code=201,
             summary="Mint a token — shown ONCE, never recoverable")
def create_token(req: TokenRequest, request: Request) -> Envelope:
    owner = _require_account(request)
    live = [t for t in db.api_tokens_list(owner) if not t.get("revoked_at")]
    if len(live) >= _MAX_PER_USER:
        raise HTTPException(status_code=400,
                            detail=f"at most {_MAX_PER_USER} active tokens — revoke one first")
    granted = normalize_scopes(req.scopes)
    if not granted:
        # An empty scope set would mint a key that can do NOTHING while looking like a working
        # credential — a support ticket disguised as a token. Refuse it with the reason.
        raise HTTPException(
            status_code=400,
            detail=f"no valid scopes requested — choose from {list(MINTABLE_SCOPES)}")
    token = issue_api_token(owner, (req.name or "").strip() or None, scopes=granted)
    return Envelope(
        data={"ok": True, "token": token, "owner": owner, "scopes": granted,
              "note": "Copy this now — only its hash is stored, so it cannot be shown again."},
        provider="auth", freshness="live")


@router.delete("/{prefix}", response_model=Envelope, summary="Revoke one of your tokens")
def revoke_token(prefix: str, request: Request) -> Envelope:
    owner = _require_account(request)
    # Revocation is scoped to the caller INSIDE the UPDATE, so another account's prefix simply
    # matches nothing — there is no window where the wrong row could be touched.
    if not db.api_token_revoke(prefix, owner):
        raise HTTPException(status_code=404, detail="no such active token for this account")
    return Envelope(data={"ok": True, "revoked": prefix}, provider="auth", freshness="live")
