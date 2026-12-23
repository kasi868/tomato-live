from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse

from app.api import (
    admin,
    auth,
    evaluation,
    orders,
    payments,
    restaurants,
    riders,
    support,
    system,
    tracking,
)
from app.core.config import get_settings
from app.core.exceptions import ErrorResponse, install_handlers
from app.core.logging import setup_logging
from app.core.middleware import RequestContextMiddleware
from app.infrastructure.database import close_db
from app.infrastructure.redis import close_redis
from app.services.tracking_service import hub

DESCRIPTION = """Order dispatch and live tracking.

**Flow:** customer places an order → signed payment webhook → restaurant `ACCEPTED` → `READY` →
nearest rider gets an offer (30 s) → rider accepts → `PICKED_UP` → `DELIVERED`.

Every error has the shape `{"error": {"code", "message", "details"}}`."""


@asynccontextmanager
async def lifespan(_: FastAPI):
    setup_logging()
    hub.start()
    yield
    await hub.stop()
    await close_redis()
    await close_db()


def create_app() -> FastAPI:
    s = get_settings()
    app = FastAPI(
        title="Tomato Live",
        version="1.0.0",
        description=DESCRIPTION,
        lifespan=lifespan,
        responses={
            "4XX": {"model": ErrorResponse, "description": "Client error"},
            "5XX": {"model": ErrorResponse, "description": "Server error"},
        },
    )
    install_handlers(app)
    if origins := [o.strip() for o in s.cors_origins.split(",") if o.strip()]:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=origins,
            allow_methods=["GET", "POST"],
            allow_headers=["Authorization", "Content-Type", "Idempotency-Key", "Last-Event-ID"],
        )
    app.add_middleware(RequestContextMiddleware)
    for module in (auth, orders, tracking, riders, payments, support, restaurants, admin, system):
        app.include_router(module.router)
    if s.eval_enabled:
        app.include_router(evaluation.router)

    @app.get("/", include_in_schema=False)
    async def root():
        return RedirectResponse("/docs")

    return app


app = create_app()
