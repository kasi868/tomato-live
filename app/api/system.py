import asyncio
import hmac
from typing import Annotated

from fastapi import APIRouter, Header
from fastapi.responses import JSONResponse, PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import text

from app.core.config import get_settings
from app.core.exceptions import AppError
from app.core.metrics import QUEUE_DEPTH
from app.infrastructure.database import session
from app.infrastructure.redis import redis

router = APIRouter(tags=["system"])


@router.get("/health")
async def health() -> dict[str, str]:
    """The process is up."""
    return {"status": "ok"}


@router.get("/ready", responses={503: {"description": "A dependency is down"}})
async def ready():
    """PostgreSQL and Redis answer, and a dispatch worker (which needs RabbitMQ) is alive."""

    async def database() -> bool:
        async with session() as db:
            return (await db.execute(text("SELECT 1"))).scalar_one() == 1

    async def cache() -> bool:
        return bool(await redis().ping())

    async def workers() -> bool:
        roles = {key.split(":")[1] async for key in redis().scan_iter("worker:*")}
        return {"dispatch", "outbox", "expiry"} <= roles

    checks = {"database": database, "redis": cache, "workers": workers}
    results = await asyncio.gather(*(asyncio.wait_for(check(), 3) for check in checks.values()), return_exceptions=True)
    state = {name: "ok" if r is True else "down" for name, r in zip(checks, results, strict=True)}
    up = all(v == "ok" for v in state.values())
    return JSONResponse({"status": "ready" if up else "not_ready", "checks": state}, 200 if up else 503)


@router.get("/metrics", response_class=PlainTextResponse)
async def metrics(authorization: Annotated[str | None, Header()] = None):
    """Prometheus format. Needs `Authorization: Bearer $METRICS_TOKEN`; without a token set it is closed."""
    expected = get_settings().metrics_token
    if not expected or not hmac.compare_digest((authorization or "").encode(), f"Bearer {expected}".encode()):
        raise AppError(401, "UNAUTHENTICATED", "Metrics need the metrics token")
    for queue, depth in (await redis().hgetall("queues:depth")).items():
        QUEUE_DEPTH.labels(queue).set(int(depth))
    return PlainTextResponse(generate_latest(), media_type=CONTENT_TYPE_LATEST)
