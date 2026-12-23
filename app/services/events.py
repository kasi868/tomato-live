"""Transactional outbox writes: an event exists if and only if its transaction committed."""

from datetime import datetime

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Order, OutboxEvent

DISPATCH = "dispatch"
REALTIME = "realtime"


async def db_now(db: AsyncSession) -> datetime:
    """Wall-clock time in the database (not transaction start): valid after a lock wait."""
    return (await db.execute(select(func.clock_timestamp()))).scalar_one()


def request_dispatch(db: AsyncSession, order_id: str, priority: int = 0) -> None:
    db.add(OutboxEvent(topic=DISPATCH, payload={"order_id": order_id, "priority": priority}))


def order_changed(db: AsyncSession, order: Order, kind: str, former_rider: str | None = None) -> None:
    """Record a change for live tracking. `version` lets consumers drop stale events."""
    order.version += 1
    payload = {
        "type": kind,
        "order_id": order.id,
        "version": order.version,
        "status": order.status,
        "rider_id": order.rider_id,
        "former_rider_id": former_rider,
        "pickup": [order.pickup_lat, order.pickup_lng],
        "drop": [order.drop_lat, order.drop_lng],
        "ready_by": ready_by(order),
    }
    db.add(OutboxEvent(topic=REALTIME, payload=payload))


def ready_by(order: Order) -> float | None:
    """Epoch seconds when food should be ready; None once it is."""
    if order.status == "PLACED":
        start = order.paid_at or order.created_at
        return start.timestamp() + order.prep_seconds if start else None
    if order.status == "ACCEPTED" and order.accepted_at:
        return order.accepted_at.timestamp() + order.prep_seconds
    return None
