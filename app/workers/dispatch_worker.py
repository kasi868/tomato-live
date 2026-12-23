import asyncio
import json
import logging

from aio_pika.abc import AbstractChannel, AbstractIncomingMessage

from app.core.config import get_settings
from app.infrastructure import rabbitmq
from app.infrastructure.redis import redis
from app.services import dispatch_service

log = logging.getLogger(__name__)


async def handle(message: AbstractIncomingMessage, channel: AbstractChannel) -> None:
    """Ack only after the work is committed: a worker that dies mid-way gets the message redelivered."""
    try:
        order_id = json.loads(message.body)["order_id"]
        await dispatch_service.dispatch(order_id, message.message_id)
    except asyncio.CancelledError:
        await message.nack(requeue=True)
        raise
    except Exception as exc:
        tries = int(str((message.headers or {}).get("x-tries", 0))) + 1
        dead = tries >= get_settings().dispatch_max_retries
        log.exception("dispatch failed", extra={"tries": tries, "dead_lettered": dead})
        queue = rabbitmq.dead_queue() if dead else rabbitmq.retry_queue()
        await rabbitmq.publish(
            channel,
            queue,
            {"raw": message.body.decode("utf-8", "replace")} if dead else json.loads(message.body),
            message.message_id or "unknown",
            headers={"x-tries": tries, "x-error": repr(exc)[:300]},
            ttl_seconds=None if dead else min(30.0, 0.5 * 2**tries),
        )
    await message.ack()


async def run() -> None:
    connection = await rabbitmq.connect()
    async with connection:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=get_settings().dispatch_prefetch)
        queue = await rabbitmq.declare(channel)
        # aio-pika runs the callback as a task per message, up to the prefetch count.
        await queue.consume(lambda message: handle(message, channel))
        while True:
            await asyncio.sleep(5)
            if not connection.connected.is_set():
                continue  # the robust connection is reconnecting and will resume the consumer
            await _report_depth(connection)


async def _report_depth(connection) -> None:
    try:
        async with connection.channel() as channel:
            for name in (rabbitmq.dispatch_queue(), rabbitmq.retry_queue(), rabbitmq.dead_queue()):
                queue = await channel.declare_queue(name, passive=True)
                depth = queue.declaration_result.message_count or 0
                await redis().hset("queues:depth", name, depth)
                if depth and name == rabbitmq.dead_queue():
                    log.error("dead-letter queue is not empty", extra={"depth": depth})
    except Exception as exc:  # monitoring must never stop dispatch
        log.warning("queue depth unavailable", extra={"error": repr(exc)[:200]})
