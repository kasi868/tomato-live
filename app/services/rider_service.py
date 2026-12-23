"""Rider locations live in Redis only.

  riders:geo          GEO set, latest position of every online rider
  riders:seen         sorted set, rider -> server time of last ping
  rider:<id>:loc      hash, last known position (kept after going offline)
  rider:<id>:orders   hash, order -> {version, status, pickup, drop} for live fan-out

One ping is one Lua call: O(log n), no PostgreSQL, atomic."""

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from app.core.config import get_settings
from app.infrastructure.redis import redis
from app.services.eta_service import Job
from app.services.geo import Point

GEO, SEEN = "riders:geo", "riders:seen"

PING = """
local t = redis.call('TIME')
local now = t[1] + t[2] / 1e6
local id, lat, lng = ARGV[1], ARGV[2], ARGV[3]
redis.call('ZADD', KEYS[2], string.format('%.3f', now), id)
local sent = tonumber(ARGV[4])
if sent then
  sent = math.min(sent, now)
  local last = tonumber(redis.call('HGET', KEYS[3], 'sent') or '')
  if last and sent < last then return {0, tostring(now), {}} end
else
  sent = now
end
redis.call('GEOADD', KEYS[1], lng, lat, id)
redis.call('HSET', KEYS[3], 'lat', lat, 'lng', lng, 'sent', string.format('%.3f', sent),
           'at', string.format('%.3f', now), 'heading', ARGV[5], 'speed', ARGV[6])
redis.call('EXPIRE', KEYS[3], 86400)
return {1, tostring(now), redis.call('HGETALL', KEYS[4])}
"""


@dataclass(frozen=True, slots=True)
class Nearby:
    rider_id: str
    distance_m: float
    location: Point
    silent_seconds: float = 0


@dataclass(frozen=True, slots=True)
class Ping:
    accepted: bool
    at: float
    jobs: list[tuple[int, Job]]  # (version, job) for each live order


def loc_key(rider_id: str) -> str:
    return f"rider:{rider_id}:loc"


def orders_key(rider_id: str) -> str:
    return f"rider:{rider_id}:orders"


def encode_job(version: int, job: Job) -> str:
    return json.dumps([version, job.status, *job.pickup, *job.drop])


def decode_job(order_id: str, raw: str) -> tuple[int, Job]:
    version, status, plat, plng, dlat, dlng = json.loads(raw)
    return version, Job(order_id, status, Point(plat, plng), Point(dlat, dlng))


async def ping(
    rider_id: str,
    at: Point,
    sent: float | None = None,
    heading: float | None = None,
    speed: float | None = None,
) -> Ping:
    fresh, now, flat = await redis().eval(
        PING,
        4,
        GEO,
        SEEN,
        loc_key(rider_id),
        orders_key(rider_id),
        rider_id,
        at.lat,
        at.lng,
        "" if sent is None else sent,
        "" if heading is None else heading,
        "" if speed is None else speed,
    )
    jobs = [decode_job(k, v) for k, v in zip(flat[::2], flat[1::2], strict=True)]
    return Ping(bool(fresh), float(now), jobs)


async def bring_online(positions: dict[str, Point]) -> None:
    """Bulk first ping, used by the evaluation hook."""
    if not positions:
        return
    seconds, micros = await redis().time()
    now = seconds + micros / 1e6
    async with redis().pipeline(transaction=False) as pipe:
        geo: list[Any] = [v for rid, p in positions.items() for v in (p.lng, p.lat, rid)]
        pipe.geoadd(GEO, geo)
        pipe.zadd(SEEN, {rid: now for rid in positions})
        for rid, p in positions.items():
            pipe.hset(loc_key(rid), mapping={"lat": p.lat, "lng": p.lng, "sent": now, "at": now})
            pipe.expire(loc_key(rid), 86400)
        await pipe.execute()


async def nearby(center: Point, radius_m: float, count: int) -> list[Nearby]:
    """Online riders nearest first. Last-seen is checked on every query, so a silent
    rider is excluded at 60 s even if the clean-up worker is not running."""
    r = redis()
    found = await r.geosearch(
        GEO,
        longitude=center.lng,
        latitude=center.lat,
        radius=radius_m,
        unit="m",
        sort="ASC",
        count=count,
        withdist=True,
        withcoord=True,
    )
    if not found:
        return []
    async with r.pipeline(transaction=False) as pipe:
        pipe.time()
        pipe.zmscore(SEEN, [f[0] for f in found])
        (seconds, _), seen = await pipe.execute()
    return [
        Nearby(rid, float(dist), Point(float(coord[1]), float(coord[0])), seconds - float(at))
        for (rid, dist, coord), at in zip(found, seen, strict=True)
        if at is not None and seconds - float(at) < get_settings().rider_offline_seconds
    ]


async def last_known(rider_id: str) -> dict[str, Any] | None:
    """Last position with its age; `online` is false once the rider has been silent 60 s."""
    r = redis()
    async with r.pipeline(transaction=False) as pipe:
        pipe.time()
        pipe.hgetall(loc_key(rider_id))
        pipe.zscore(SEEN, rider_id)
        (seconds, _), loc, seen = await pipe.execute()
    if not loc:
        return None
    last_seen = float(seen if seen is not None else loc["at"])
    return {
        "lat": float(loc["lat"]),
        "lng": float(loc["lng"]),
        "last_seen": datetime.fromtimestamp(last_seen, UTC),
        "age_seconds": max(0, round(seconds - last_seen)),
        "online": seconds - last_seen < get_settings().rider_offline_seconds,
    }


async def go_offline(*rider_ids: str) -> None:
    if rider_ids:
        async with redis().pipeline() as pipe:
            pipe.zrem(GEO, *rider_ids)
            pipe.zrem(SEEN, *rider_ids)
            await pipe.execute()


SWEEP = """
local now = redis.call('TIME')[1]
local gone = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', now - ARGV[1], 'LIMIT', 0, 500)
if #gone > 0 then
  redis.call('ZREM', KEYS[1], unpack(gone))
  redis.call('ZREM', KEYS[2], unpack(gone))
end
return gone
"""


async def sweep_offline() -> list[str]:
    """Atomic, so a rider who pings during the sweep is never removed by mistake."""
    return await redis().eval(SWEEP, 2, GEO, SEEN, get_settings().rider_offline_seconds)
