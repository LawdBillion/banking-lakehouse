"""Authentication (OAuth2 password flow -> JWT) and role-based access control.

Permission model (roles are looked up in the database on EVERY request, so disabling a user or
changing their role takes effect immediately instead of when their token expires):

  permission     meaning
  -------------  ----------------------------------------------------------
  data:core      customers, accounts, transactions + curated analytics views
  data:sensitive payments, loans
  pii:read       see unmasked email / phone / date of birth / beneficiary account
  ops:read       pipeline run history
  audit:read     API access audit log

  analyst        data:core
  data_engineer  data:core, data:sensitive, ops:read
  auditor        data:core, data:sensitive, pii:read, audit:read
  admin          all

Users live in a local table and tokens are HS256 JWTs.
"""

from __future__ import annotations

import logging
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import jwt
from fastapi import Depends, HTTPException, Request, status
from fastapi.security import OAuth2PasswordBearer
from sqlalchemy import select
from sqlalchemy.engine import Engine

from lakehouse.serving.warehouse import audit_table, hash_password, users_table, verify_password

log = logging.getLogger(__name__)
ALGORITHM = "HS256"
ROLE_PERMISSIONS: dict[str, frozenset[str]] = {
    "analyst": frozenset({"data:core"}),
    "data_engineer": frozenset({"data:core", "data:sensitive", "ops:read"}),
    "auditor": frozenset({"data:core", "data:sensitive", "pii:read", "audit:read"}),
    "admin": frozenset({"data:core", "data:sensitive", "pii:read", "ops:read", "audit:read"}),
}
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/token", auto_error=False)
_DUMMY_HASH = hash_password("not-a-real-password", salt=b"0" * 16)  # equalises timing for unknown users


@dataclass(frozen=True)
class CurrentUser:
    username: str
    role: str

    @property
    def permissions(self) -> frozenset[str]:
        return ROLE_PERMISSIONS.get(self.role, frozenset())

    def can(self, permission: str) -> bool:
        return permission in self.permissions


class LoginThrottle:
    """Per-username failed-login limiter (in-memory; use Redis/gateway limits for multi-instance)."""

    def __init__(self, max_failures: int = 5, window_s: int = 300):
        self.max_failures, self.window_s = max_failures, window_s
        self._fails: dict[str, deque[float]] = defaultdict(deque)

    def _prune(self, user: str) -> deque[float]:
        q, cutoff = self._fails[user], time.monotonic() - self.window_s
        while q and q[0] < cutoff:
            q.popleft()
        return q

    def blocked(self, user: str) -> bool:
        return len(self._prune(user)) >= self.max_failures

    def fail(self, user: str) -> None:
        self._prune(user).append(time.monotonic())

    def reset(self, user: str) -> None:
        self._fails.pop(user, None)


def create_token(username: str, role: str, secret: str, ttl_minutes: int) -> tuple[str, int]:
    now = datetime.now(UTC)
    exp = now + timedelta(minutes=ttl_minutes)
    token = jwt.encode({"sub": username, "role": role, "iat": now, "exp": exp}, secret, algorithm=ALGORITHM)
    return token, ttl_minutes * 60


def authenticate(engine: Engine, username: str, password: str) -> CurrentUser | None:
    with engine.connect() as conn:
        row = conn.execute(select(users_table).where(users_table.c.username == username)).mappings().first()
    ok = verify_password(password, row["password_hash"] if row else _DUMMY_HASH)
    if not row or not ok or row["disabled"]:
        return None
    return CurrentUser(row["username"], row["role"])


def write_audit(engine: Engine, user: CurrentUser | None, request: Request, status_code: int, *,
                pii_unmasked: bool = False, rows: int | None = None) -> None:
    """Best-effort: an audit-write failure is logged loudly but never breaks the response."""
    try:
        with engine.begin() as conn:
            conn.execute(audit_table.insert().values(
                ts=datetime.now(UTC), username=user.username if user else None,
                role=user.role if user else None, method=request.method, path=request.url.path[:256],
                status_code=status_code, pii_unmasked=pii_unmasked, rows_returned=rows))
    except Exception:  # noqa: BLE001
        log.exception("AUDIT WRITE FAILED for %s %s", request.method, request.url.path)


def get_current_user(request: Request, token: str | None = Depends(oauth2_scheme)) -> CurrentUser:
    unauthorized = HTTPException(status.HTTP_401_UNAUTHORIZED, "Not authenticated",
                                 headers={"WWW-Authenticate": "Bearer"})
    if not token:
        raise unauthorized
    try:
        claims = jwt.decode(token, request.app.state.settings.jwt_secret, algorithms=[ALGORITHM],
                            options={"require": ["exp", "sub"]})
    except jwt.PyJWTError:
        raise unauthorized from None
    with request.app.state.engine.connect() as conn:
        row = conn.execute(select(users_table.c.username, users_table.c.role, users_table.c.disabled)
                           .where(users_table.c.username == claims["sub"])).first()
    if not row or row.disabled:
        raise unauthorized
    return CurrentUser(row.username, row.role)  # role comes from the DB, not from the token


def require(permission: str):
    """Dependency factory: 403 (and an audit row) unless the caller's role grants `permission`."""

    def dep(request: Request, user: CurrentUser = Depends(get_current_user)) -> CurrentUser:
        if not user.can(permission):
            write_audit(request.app.state.engine, user, request, 403)
            raise HTTPException(status.HTTP_403_FORBIDDEN, f"Your role ({user.role}) lacks permission '{permission}'")
        return user

    return dep
