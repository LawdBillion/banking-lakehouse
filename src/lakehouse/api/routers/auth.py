"""Login and identity endpoints."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request, status
from fastapi.security import OAuth2PasswordRequestForm

from lakehouse.api import schemas as S
from lakehouse.api.security import CurrentUser, LoginThrottle, authenticate, create_token, get_current_user

router = APIRouter(prefix="/auth", tags=["auth"])


@router.post("/token", response_model=S.TokenOut)
def login(request: Request, form: OAuth2PasswordRequestForm = Depends()):
    settings = request.app.state.settings
    throttle: LoginThrottle = request.app.state.throttle
    if throttle.blocked(form.username):
        raise HTTPException(status.HTTP_429_TOO_MANY_REQUESTS, "Too many failed logins; try again later")
    user = authenticate(request.app.state.engine, form.username, form.password)
    if not user:
        throttle.fail(form.username)
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Incorrect username or password",
                            headers={"WWW-Authenticate": "Bearer"})
    throttle.reset(form.username)
    token, ttl = create_token(user.username, user.role, settings.jwt_secret, settings.jwt_ttl_minutes)
    return S.TokenOut(access_token=token, expires_in=ttl, role=user.role)


@router.get("/me", response_model=S.UserOut)
def me(user: CurrentUser = Depends(get_current_user)):
    return S.UserOut(username=user.username, role=user.role, permissions=sorted(user.permissions))
