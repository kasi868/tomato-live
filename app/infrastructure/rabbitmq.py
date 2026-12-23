"""RabbitMQ topology.

<p>.dispatch        durable priority queue, consumed by dispatch workers
<p>.dispatch.retry  failed messages wait here (per-message TTL), then dead-letter back
<p>.dispatch.dlq    messages that failed DISPATCH_MAX_RETRIES times
"""

import json

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractQueue, AbstractRobustConnection

from app.core.config import get_settings

MAX_PRIORITY = 9


def dispatch_queue() -> str:
    return f"{get_settings().queue_prefix}.dispatch"


def retry_queue() -> str:
    return f"{dispatch_queue()}.retry"


def dead_queue() -> str:
    return f"{dispatch_queue()}.dlq"


async def connect() -> AbstractRobustConnection:
    return await aio_pika.connect_robust(get_settings().rabbitmq_url, timeout=10, heartbeat=20, reconnect_interval=1)


async def declare(channel: AbstractChannel) -> AbstractQueue:
    await channel.declare_queue(dead_queue(), durable=True)
    await channel.declare_queue(
        retry_queue(),
        durable=True,
        arguments={"x-dead-letter-exchange": "", "x-dead-letter-routing-key": dispatch_queue()},
    )
    return await channel.declare_queue(dispatch_queue(), durable=True, arguments={"x-max-priority": MAX_PRIORITY})


async def publish(
    channel: AbstractChannel,
    queue: str,
    body: dict,
    message_id: str,
    priority: int = 0,
    headers: dict | None = None,
    ttl_seconds: float | None = None,
) -> None:
    """Persistent publish; returns only after the broker confirms (channels use confirms)."""
    message = aio_pika.Message(
        json.dumps(body).encode(),
        message_id=message_id,
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        content_type="application/json",
        priority=priority,
        headers=headers or {},
        expiration=ttl_seconds,
    )
    await channel.default_exchange.publish(message, routing_key=queue, mandatory=True, timeout=10)
