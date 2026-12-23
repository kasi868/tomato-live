"""Container health check: exit 0 if a worker role in this container has a live heartbeat."""

import asyncio
import socket
import sys

from app.infrastructure.redis import close_redis, redis


async def main() -> int:
    try:
        async for _ in redis().scan_iter(f"worker:*:{socket.gethostname()}-*"):
            return 0
        return 1
    finally:
        await close_redis()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
