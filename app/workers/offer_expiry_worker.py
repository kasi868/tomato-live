"""Expires unanswered offers and requeues waiting orders. All timers are database columns, so
nothing is lost when this process stops: the next run picks up whatever is due."""

import asyncio
import logging

from app.core.config import get_settings
from app.services import dispatch_service

log = logging.getLogger(__name__)


async def run() -> None:
    while True:
        expired = await dispatch_service.expire_due()
        requeued = await dispatch_service.requeue_waiting()
        if expired or requeued:
            log.info("sweep", extra={"expired": expired, "requeued": requeued})
        await asyncio.sleep(get_settings().expiry_poll_seconds)
