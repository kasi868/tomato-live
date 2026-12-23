"""Housekeeping: drop silent riders from the GEO index, repair the Redis view of who carries
what (after a Redis restart), and trim finished outbox rows."""

import asyncio
import logging
import time

from sqlalchemy import delete, func, select, text

from app.infrastructure.database import session
from app.infrastructure.redis import redis
from app.models import IdempotencyRecord, Order, OutboxEvent, ProcessedMessage
from app.services import rider_service
from app.services.dispatch_service import job_of

log = logging.getLogger(__name__)

# Restore a missing entry only; never overwrite what the event stream has already written.
RESTORE = """
if redis.call('EXISTS', KEYS[2]) == 0 then
  redis.call('SET', KEYS[2], ARGV[3], 'EX', 86400)
  redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
end
"""


async def restore_live_orders() -> None:
    """If Redis lost its data, rebuild the rider -> orders index from PostgreSQL."""
    async with session() as db:
        live = await db.scalars(
            select(Order).where(Order.status.in_(("READY", "PICKED_UP")), Order.rider_id.is_not(None))
        )
        orders = live.all()
    for start in range(0, len(orders), 500):
        async with redis().pipeline(transaction=False) as pipe:
            for o in orders[start : start + 500]:
                job = rider_service.encode_job(o.version, job_of(o))
                keys = (rider_service.orders_key(o.rider_id or ""), f"track:{o.id}:version")
                pipe.eval(RESTORE, 2, *keys, o.id, job, o.version)
            await pipe.execute()


async def trim() -> None:
    day_ago = func.now() - text("interval '1 day'")
    async with session() as db, db.begin():
        await db.execute(delete(OutboxEvent).where(OutboxEvent.published_at < day_ago))
        await db.execute(delete(ProcessedMessage).where(ProcessedMessage.processed_at < day_ago))
        week_ago = func.now() - text("interval '7 days'")
        await db.execute(delete(IdempotencyRecord).where(IdempotencyRecord.created_at < week_ago))


async def run() -> None:
    next_restore = next_trim = 0.0
    while True:
        gone = await rider_service.sweep_offline()
        if gone:
            log.info("riders went offline", extra={"count": len(gone)})
        now = time.monotonic()
        if now >= next_restore:
            await restore_live_orders()
            next_restore = now + 15
        if now >= next_trim:
            await trim()
            next_trim = now + 3600
        await asyncio.sleep(5)
