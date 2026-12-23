"""Distributed token buckets. State and clock both live in Redis, so every API
instance shares one bucket. If Redis is down requests are allowed: losing rate
limiting briefly is better than losing ordering."""

import logging
import math

from fastapi import Depends, Request, Response
from redis.exceptions import RedisError

from app.core.config import get_settings
from app.core.exceptions import AppError
from app.core.metrics import RATE_LIMITED
from app.core.security import Principal, current_user
from app.infrastructure.redis import redis

log = logging.getLogger(__name__)

# name: (burst, refill per second)
LIMITS: dict[str, tuple[float, float]] = {
    "auth": (10, 0.2),  # per IP + e-mail
    "login_ip": (60, 1),  # per IP, against trying one password on many accounts
    "signup": (60, 1),  # per IP
    "orders": (400, 10),  # per customer; a load test may use a single customer
    "location": (20, 2),  # per rider; a normal rider sends 0.2/s
    "support": (20, 0.5),  # per user
    "webhook": (1000, 200),  # per source IP
    "eval": (60, 2),  # per IP
}

BUCKET = """
local t = redis.call('TIME')
local now = t[1] + t[2] / 1e6
local burst, rate = tonumber(ARGV[1]), tonumber(ARGV[2])
local b = redis.call('HMGET', KEYS[1], 'n', 't')
local n = math.min(burst, (tonumber(b[1]) or burst) + math.max(0, now - (tonumber(b[2]) or now)) * rate)
local ok = 0
if n >= 1 then n = n - 1; ok = 1 end
redis.call('HSET', KEYS[1], 'n', tostring(n), 't', string.format('%.6f', now))
redis.call('PEXPIRE', KEYS[1], math.ceil(burst / rate * 1000) + 1000)
return {ok, math.floor(n), tostring((1 - n) / rate)}
"""


async def take(name: str, key: str) -> tuple[bool, int, float]:
    burst, rate = LIMITS[name]
    try:
        ok, left, wait = await redis().eval(BUCKET, 1, f"rl:{name}:{key}", burst, rate)
        return bool(ok), int(left), max(0.0, float(wait))
    except RedisError:
        log.warning("rate limiter unavailable, allowing request", extra={"bucket": name})
        return True, 0, 0.0


async def enforce(name: str, key: str, response: Response | None = None) -> None:
    if not get_settings().rate_limits_enabled:
        return
    ok, left, wait = await take(name, key)
    headers = {"X-RateLimit-Limit": str(int(LIMITS[name][0])), "X-RateLimit-Remaining": str(left)}
    if not ok:
        RATE_LIMITED.labels(name).inc()
        retry = max(1, math.ceil(wait))
        raise AppError(
            429,
            "RATE_LIMITED",
            "Too many requests, slow down",
            {"retry_after_seconds": retry},
            headers | {"Retry-After": str(retry)},
        )
    if response is not None:
        response.headers.update(headers)


def client_ip(request: Request) -> str:
    return request.client.host if request.client else "unknown"


def by_user(name: str):
    async def check(response: Response, user: Principal = Depends(current_user)) -> None:
        await enforce(name, user.id, response)

    return Depends(check)


def by_ip(name: str):
    async def check(request: Request, response: Response) -> None:
        await enforce(name, client_ip(request), response)

    return Depends(check)
