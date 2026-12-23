"""Rider capacity. riders.active_load always equals the number of live reservations.

Lock order everywhere: order row first, then rider row. No code path takes a second
order lock while holding a rider lock (the wake-up below skips locked rows)."""

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import CapacityReservation, Order, Rider


async def try_reserve(db: AsyncSession, rider_id: str) -> bool:
    """Atomic check-and-take of one slot; concurrent callers serialise on the rider row."""
    taken = await db.execute(
        update(Rider)
        .where(Rider.id == rider_id, Rider.is_available, Rider.active_load < Rider.capacity)
        .values(active_load=Rider.active_load + 1)
        .returning(Rider.id)
        .execution_options(synchronize_session=False)
    )
    return taken.first() is not None


async def release(db: AsyncSession, order_id: str) -> str | None:
    """Free the order's slot exactly once: only the caller that flips the reservation
    to RELEASED decrements the counter. The caller must hold the order lock."""
    rider_id = (
        await db.execute(
            update(CapacityReservation)
            .where(CapacityReservation.order_id == order_id, CapacityReservation.state != "RELEASED")
            .values(state="RELEASED", released_at=func.clock_timestamp())
            .returning(CapacityReservation.rider_id)
            .execution_options(synchronize_session=False)
        )
    ).scalar_one_or_none()
    if rider_id is None:
        return None
    await db.execute(
        update(Rider)
        .where(Rider.id == rider_id)
        .values(active_load=Rider.active_load - 1)
        .execution_options(synchronize_session=False)
    )
    # A slot just opened: retry the longest-waiting orders now instead of at their next backoff.
    waiting = (
        select(Order.id)
        .where(Order.next_dispatch_at > func.clock_timestamp(), Order.id != order_id)
        .order_by(Order.ready_at)
        .limit(2)
        .with_for_update(skip_locked=True, key_share=True)
    )
    ids = (await db.scalars(waiting)).all()
    if ids:
        await db.execute(
            update(Order)
            .where(Order.id.in_(ids))
            .values(next_dispatch_at=func.clock_timestamp())
            .execution_options(synchronize_session=False)
        )
    return rider_id
