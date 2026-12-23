from collections import Counter
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query
from pydantic import Field
from sqlalchemy import func, select

from app.ai import delay_classifier
from app.core.security import Principal, require
from app.infrastructure.database import session
from app.infrastructure.redis import redis
from app.models import Order, OutboxEvent
from app.schemas import Body, OrderOut
from app.services import dispatch_service, order_service

Admin = Annotated[Principal, Depends(require("admin"))]
router = APIRouter(prefix="/api/admin", tags=["ops"])


class Unassign(Body):
    reason: str = Field(min_length=1, max_length=200)


@router.get("/delays")
async def delays(_: Admin, limit: Annotated[int, Query(ge=1, le=500)] = 200) -> dict[str, Any]:
    """Delay reasons of open orders, oldest first: every order that is late or held up."""
    open_orders = (
        select(Order)
        .where(Order.status.in_(("PLACED", "ACCEPTED", "READY", "PICKED_UP")))
        .order_by(Order.created_at)
        .limit(limit)
    )
    async with session() as db:
        found = []
        for order in (await db.scalars(open_orders)).all():
            report = delay_classifier.classify(await delay_classifier.gather(db, order))
            if report.reason:
                found.append({"order_id": order.id, "status": order.status, **report.dict()})
    return {"by_reason": Counter(f["reason"] for f in found), "orders": found}


@router.get("/system")
async def system(_: Admin) -> dict[str, Any]:
    """Worker heartbeats, queue depths and backlog."""
    async with session() as db:
        waiting = select(func.count()).where(Order.next_dispatch_at.is_not(None))
        unpublished = select(func.count()).where(OutboxEvent.published_at.is_(None))
        backlog = {
            "orders_waiting_for_rider": (await db.execute(waiting)).scalar_one(),
            "outbox_unpublished": (await db.execute(unpublished)).scalar_one(),
        }
    workers = {}
    async for key in redis().scan_iter("worker:*"):
        workers[key.removeprefix("worker:")] = await redis().get(key)
    queues = await redis().hgetall("queues:depth")
    return {"workers": workers, "queues": {k: int(v) for k, v in queues.items()}, **backlog}


@router.post("/orders/{id}/unassign", response_model=OrderOut)
async def unassign(id: str, body: Unassign, user: Admin):
    """Take an order away from its rider before pickup and dispatch it again."""
    order = await dispatch_service.unassign(order_service.parse_id(id, "order"), user.id, body.reason)
    return order_service.present(order)
