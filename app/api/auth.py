from uuid import uuid4

from fastapi import APIRouter, Depends, Request
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.core.config import get_settings
from app.core.exceptions import AppError, conflict
from app.core.ratelimit import by_ip, client_ip, enforce
from app.core.security import Principal, create_token, current_user, hash_password, verify_password
from app.infrastructure.database import session
from app.models import Restaurant, Rider, User
from app.schemas import Login, Register, Token

router = APIRouter(prefix="/api/auth", tags=["auth"])


def _token(user_id: str, role: str) -> Token:
    return Token(id=user_id, role=role, token=create_token(user_id, role), expires_in=get_settings().jwt_ttl_seconds)


@router.post("/register", status_code=201, response_model=Token, dependencies=[by_ip("signup")])
async def register(body: Register):
    """Create a customer, restaurant or rider. Admins are created with `scripts/seed.py` only."""
    if body.role == "restaurant" and body.location is None:
        raise AppError(422, "LOCATION_REQUIRED", "A restaurant needs a location")
    user = User(
        id=str(uuid4()),
        role=body.role,
        email=body.email,
        name=body.name,
        password_hash=await hash_password(body.password),
        default_lat=body.location.lat if body.location else None,
        default_lng=body.location.lng if body.location else None,
    )
    try:
        async with session() as db, db.begin():
            db.add(user)
            await db.flush()
            if body.role == "restaurant" and body.location:
                db.add(
                    Restaurant(
                        id=user.id,
                        name=body.name,
                        lat=body.location.lat,
                        lng=body.location.lng,
                        prep_seconds=body.prep_minutes * 60,
                    )
                )
            elif body.role == "rider":
                db.add(Rider(id=user.id, capacity=body.capacity))
    except IntegrityError as exc:
        raise conflict("EMAIL_TAKEN", "An account with this e-mail exists") from exc
    return _token(user.id, user.role)


@router.post("/login", response_model=Token)
async def login(body: Login, request: Request):
    await enforce("login_ip", client_ip(request))
    await enforce("auth", f"{client_ip(request)}:{body.email.lower()}")
    async with session() as db:
        user = (await db.scalars(select(User).where(User.email == body.email.lower()))).one_or_none()
    if not await verify_password(body.password, user.password_hash if user else None) or user is None:
        raise AppError(401, "BAD_CREDENTIALS", "E-mail or password is wrong")
    return _token(user.id, user.role)


@router.get("/me")
async def me(user: Principal = Depends(current_user)) -> dict[str, str]:
    return {"id": user.id, "role": user.role}
