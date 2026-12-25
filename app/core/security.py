import asyncio
import math
import time
from dataclasses import dataclass
from typing import Literal

import jwt
from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError
from fastapi import Depends, Query
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.core.config import get_settings
from app.core.exceptions import AppError, forbidden

Role = Literal["customer", "restaurant", "rider", "admin"]
ISSUER = "tomato-live"
_hasher = PasswordHasher()
_bearer = HTTPBearer(auto_error=False)
# Verified when the e-mail is unknown, so response time does not reveal which accounts exist.
_DUMMY_HASH = _hasher.hash("not-a-real-password")


@dataclass(frozen=True, slots=True)
class Principal:
    id: str
    role: Role
    expires_at: float = math.inf  # epoch seconds; long-lived streams must stop then


def create_token(user_id: str, role: str) -> str:
    s = get_settings()
    now = int(time.time())
    claims = {"sub": user_id, "role": role, "iss": ISSUER, "iat": now, "exp": now + s.jwt_ttl_seconds}
    return jwt.encode(claims, s.jwt_secret, algorithm="HS256")


def decode_token(token: str) -> Principal:
    try:
        claims = jwt.decode(
            token,
            get_settings().jwt_secret,
            algorithms=["HS256"],
            issuer=ISSUER,
            options={"require": ["sub", "role", "exp"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise _unauthenticated("TOKEN_EXPIRED", "Token has expired") from exc
    except jwt.PyJWTError as exc:
        raise _unauthenticated("INVALID_TOKEN", "Token is invalid") from exc
    if claims["role"] not in ("customer", "restaurant", "rider", "admin"):
        raise _unauthenticated("INVALID_TOKEN", "Token is invalid")
    return Principal(claims["sub"], claims["role"], float(claims["exp"]))


def _unauthenticated(code: str, message: str) -> AppError:
    return AppError(401, code, message, headers={"WWW-Authenticate": "Bearer"})


async def current_user(creds: HTTPAuthorizationCredentials | None = Depends(_bearer)) -> Principal:
    if creds is None:
        raise _unauthenticated("UNAUTHENTICATED", "Send Authorization: Bearer <token>")
    return decode_token(creds.credentials)


async def stream_user(
    creds: HTTPAuthorizationCredentials | None = Depends(_bearer),
    token: str | None = Query(None, description="For browser EventSource, which cannot send headers"),
) -> Principal:
    raw = creds.credentials if creds else token
    if not raw:
        raise _unauthenticated("UNAUTHENTICATED", "Send a bearer token or ?token=")
    return decode_token(raw)


def require(*roles: Role):
    async def check(user: Principal = Depends(current_user)) -> Principal:
        if user.role not in roles:
            raise forbidden(f"Requires role: {', '.join(roles)}")
        return user

    return check


async def hash_password(password: str) -> str:
    return await asyncio.to_thread(_hasher.hash, password)


async def verify_password(password: str, stored: str | None) -> bool:
    def check() -> bool:
        try:
            return _hasher.verify(stored or _DUMMY_HASH, password) and stored is not None
        except (VerificationError, InvalidHashError):
            return False

    return await asyncio.to_thread(check)
