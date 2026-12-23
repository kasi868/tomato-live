"""python -m app.workers.run [dispatch] [outbox] [expiry] [offline]   (default: all)

Each role is supervised: a crash is logged and the role restarts with backoff. Any number of
processes may run each role; correctness never depends on there being only one."""

import asyncio
import logging
import os
import signal
import socket
import sys
import time
from collections.abc import Awaitable, Callable

from prometheus_client import start_http_server
from redis.exceptions import RedisError

from app.core.config import get_settings
from app.core.logging import setup_logging
from app.infrastructure.database import close_db
from app.infrastructure.redis import close_redis, redis
from app.workers import dispatch_worker, offer_expiry_worker, offline_rider_worker, outbox_worker

log = logging.getLogger(__name__)
ROLES: dict[str, Callable[[], Awaitable[None]]] = {
    "dispatch": dispatch_worker.run,
    "outbox": outbox_worker.run,
    "expiry": offer_expiry_worker.run,
    "offline": offline_rider_worker.run,
}


async def supervise(role: str) -> None:
    """The heartbeat runs only while the role is running, so a crash loop shows as missing."""
    delay = 0.5
    while True:
        started = time.monotonic()
        beat = asyncio.create_task(heartbeat(role))
        try:
            log.info("worker started", extra={"role": role})
            await ROLES[role]()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("worker crashed, restarting", extra={"role": role, "delay": delay})
        finally:
            beat.cancel()
        if time.monotonic() - started > 30:
            delay = 0.5
        await asyncio.sleep(delay)
        delay = min(delay * 2, 10)


async def heartbeat(role: str) -> None:
    key = f"worker:{role}:{socket.gethostname()}-{os.getpid()}"
    while True:
        try:
            await redis().set(key, int(time.time()), ex=20)
        except (RedisError, OSError):
            pass
        await asyncio.sleep(5)


async def main(roles: list[str]) -> None:
    setup_logging()
    if port := get_settings().worker_metrics_port:
        start_http_server(port)
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig, stop.set)
    tasks = [asyncio.create_task(supervise(role)) for role in roles]
    await stop.wait()
    log.info("shutting down")
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await close_redis()
    await close_db()


if __name__ == "__main__":
    chosen = sys.argv[1:] or list(ROLES)
    if unknown := set(chosen) - set(ROLES):
        sys.exit(f"unknown role(s): {', '.join(unknown)}. Choose from: {', '.join(ROLES)}")
    asyncio.run(main(chosen))
