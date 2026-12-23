"""Moves committed events to RabbitMQ (dispatch) and Redis (live tracking).

Each topic has its own loop, so a RabbitMQ outage does not stop tracking or the reverse. A
transaction-scoped advisory lock lets one worker publish a topic at a time, which keeps events in
order; if that worker dies its lock vanishes and another takes over."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from zlib import crc32

from sqlalchemy import func, select, update

from app.core.config import get_settings
from app.infrastructure import rabbitmq
from app.infrastructure.database import session
from app.models import OutboxEvent
from app.services import events, tracking_service

log = logging.getLogger(__name__)
BATCH = 200


async def drain(topic: str, publish: Callable[[OutboxEvent], Awaitable[None]]) -> int:
    """Publish one batch. A crash before commit republishes it: consumers are idempotent."""
    async with session() as db, db.begin():
        lock = select(func.pg_try_advisory_xact_lock(crc32(f"outbox:{topic}".encode())))
        if not (await db.execute(lock)).scalar_one():
            return 0
        rows = (
            await db.scalars(
                select(OutboxEvent)
                .where(OutboxEvent.topic == topic, OutboxEvent.published_at.is_(None))
                .order_by(OutboxEvent.id)
                .limit(BATCH)
            )
        ).all()
        if not rows:
            return 0
        await publish_all(rows, publish)
        await db.execute(
            update(OutboxEvent)
            .where(OutboxEvent.id.in_([r.id for r in rows]))
            .values(published_at=func.clock_timestamp())
            .execution_options(synchronize_session=False)
        )
        return len(rows)


async def publish_all(rows, publish) -> None:
    """Different orders go out in parallel; events of one order stay in sequence."""
    by_order: dict[str, list[OutboxEvent]] = {}
    for row in rows:
        by_order.setdefault(row.payload["order_id"], []).append(row)

    async def one(group: list[OutboxEvent]) -> None:
        for row in group:
            await publish(row)

    await asyncio.gather(*(one(group) for group in by_order.values()))


async def loop(topic: str, publish: Callable[[OutboxEvent], Awaitable[None]]) -> None:
    delay = 0.5
    while True:
        try:
            moved = await drain(topic, publish)
            delay = 0.5
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("outbox publish failed", extra={"topic": topic, "error": repr(exc)[:200]})
            await asyncio.sleep(delay)
            delay = min(delay * 2, 5)
            continue
        if moved < BATCH:
            await asyncio.sleep(get_settings().outbox_poll_seconds)


async def dispatch_loop() -> None:
    while True:  # leaves on failure only through the exception, after which we reconnect
        connection = None
        try:
            connection = await rabbitmq.connect()
            channel = await connection.channel(publisher_confirms=True)
            await rabbitmq.declare(channel)

            async def publish(row: OutboxEvent, channel=channel) -> None:
                await rabbitmq.publish(
                    channel,
                    rabbitmq.dispatch_queue(),
                    {"order_id": row.payload["order_id"]},
                    message_id=f"outbox-{row.id}",
                    priority=row.payload.get("priority", 0),
                )

            await loop(events.DISPATCH, publish)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("RabbitMQ unavailable, retrying", extra={"error": repr(exc)[:200]})
            await asyncio.sleep(1)
        finally:
            if connection is not None:
                await connection.close()


async def realtime(row: OutboxEvent) -> None:
    await tracking_service.publish_status(row.payload)


async def run() -> None:
    async with asyncio.TaskGroup() as group:
        group.create_task(dispatch_loop())
        group.create_task(loop(events.REALTIME, realtime))
