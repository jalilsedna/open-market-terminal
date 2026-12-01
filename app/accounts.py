"""The audited box command for account roles — `python -m app.accounts` (docs/permissions.md §7 step 2).

Owner decision 2026-09-27: a role is DATA in `users.role`, and the ONLY way an existing account's
role changes — including making someone a super-admin — is this command, run on the box, with an
append-only `account_audit` row written in the same transaction as the change. There is no HTTP
route for it on purpose: the Admin tab manages accounts strictly below the caller's role
(`app.auth.can_manage`), so nothing reachable from a browser can create a peer or a superior.

    python -m app.accounts list
    python -m app.accounts audit [--limit 20]
    python -m app.accounts set-role USERNAME {user,admin,super_admin}
    python -m app.accounts disable USERNAME
    python -m app.accounts enable USERNAME

`--by NAME` records who ran it; the default is `cli:<os user>`.

🔒 LOCKOUT GUARD. Demoting or disabling the last active super-admin is refused. The env admin
(`ADMIN_USERNAME`/`ADMIN_PASSWORD` in `deploy/.env`) is the break-glass super-admin: it has no
database row, so this command cannot change it, and while it is configured it always counts.

Exit 0 = done (or already so). Exit 1 = refused, with the reason. Exit 2 = bad usage.
"""
from __future__ import annotations

import argparse
import getpass
import sys

from app import db
from app.auth import ROLE_RANK, ROLE_SUPER_ADMIN, users
from config import get_settings


def _env_admin() -> str | None:
    s = get_settings()
    return s.admin_username if s.admin_password else None


def _active_super_admins() -> set[str]:
    names = {u["username"] for u in db.user_list()
             if u["role"] == ROLE_SUPER_ADMIN and not u["disabled"]}
    env = _env_admin()
    if env and db.user_get(env) is None:
        names.add(env)
    return names


def _refuse(msg: str) -> int:
    print(f"REFUSED: {msg}", file=sys.stderr)
    return 1


def _check_target(username: str) -> tuple[dict | None, int | None]:
    """The DB row for `username`, or the refusal to return."""
    if db.user_get(username) is None:
        if username == _env_admin():
            return None, _refuse(f"'{username}' is the env admin (the break-glass super-admin); it "
                                 "is configured in deploy/.env, not in the database.")
        return None, _refuse(f"no account named '{username}'.")
    return db.user_get(username), None


def _would_lock_out(row: dict) -> bool:
    return (row["role"] == ROLE_SUPER_ADMIN and not row["disabled"]
            and _active_super_admins() == {row["username"]})


def cmd_list(_args) -> int:
    env = _env_admin()
    if env and db.user_get(env) is None:
        print(f"{env}\t{ROLE_SUPER_ADMIN}\tactive\t(env admin — break-glass)")
    for u in db.user_list():
        print(f"{u['username']}\t{u['role']}\t{'disabled' if u['disabled'] else 'active'}")
    return 0


def cmd_audit(args) -> int:
    for r in db.account_audit_list(args.limit):
        change = (f"{r['old_role'] or '-'} -> {r['new_role'] or '-'}"
                  if r["old_role"] != r["new_role"] else (r["new_role"] or "-"))
        print(f"{r['ts']}\t{r['actor']}\t{r['via']}\t{r['action']}\t{r['target']}\t{change}")
    return 0


def cmd_set_role(args) -> int:
    row, refused = _check_target(args.username)
    if refused is not None:
        return refused
    if row["role"] == args.role:
        print(f"{args.username} is already {args.role}; nothing changed.")
        return 0
    if args.role != ROLE_SUPER_ADMIN and _would_lock_out(row):
        return _refuse(f"'{args.username}' is the last active super-admin; demoting it would leave "
                       "nobody able to grant or revoke admin. Make another super-admin first.")
    users.set_role(args.username, args.role, audit={"actor": args.by, "via": "cli"})
    print(f"{args.username}: {row['role']} -> {args.role} (audited, by {args.by})")
    return 0


def _cmd_disabled(args, disabled: bool) -> int:
    row, refused = _check_target(args.username)
    if refused is not None:
        return refused
    if bool(row["disabled"]) == disabled:
        print(f"{args.username} is already {'disabled' if disabled else 'active'}; nothing changed.")
        return 0
    if disabled and _would_lock_out(row):
        return _refuse(f"'{args.username}' is the last active super-admin; disabling it would "
                       "leave nobody able to grant or revoke admin.")
    users.set_disabled(args.username, disabled, audit={"actor": args.by, "via": "cli"})
    print(f"{args.username}: {'disabled' if disabled else 'enabled'} (audited, by {args.by})")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m app.accounts",
                                     description="Audited account-role changes (run on the box).")
    parser.add_argument("--by", default=None, help="who is running this (default: cli:<os user>)")
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list", help="every account and its role")
    p_audit = sub.add_parser("audit", help="the newest account-audit rows")
    p_audit.add_argument("--limit", type=int, default=20)
    p_role = sub.add_parser("set-role", help="change an account's role (audited)")
    p_role.add_argument("username")
    p_role.add_argument("role", choices=sorted(ROLE_RANK, key=ROLE_RANK.get))
    for name in ("disable", "enable"):
        sub.add_parser(name, help=f"{name} an account (audited)").add_argument("username")
    args = parser.parse_args(argv)
    if args.by is None:
        try:
            args.by = f"cli:{getpass.getuser()}"
        except Exception:  # noqa: BLE001 — no passwd entry in a slim container
            args.by = "cli:unknown"
    handlers = {"list": cmd_list, "audit": cmd_audit, "set-role": cmd_set_role,
                "disable": lambda a: _cmd_disabled(a, True),
                "enable": lambda a: _cmd_disabled(a, False)}
    return handlers[args.cmd](args)


if __name__ == "__main__":
    sys.exit(main())
