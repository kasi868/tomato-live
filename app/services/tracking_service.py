"""Live tracking fan-out.

Producers write one Redis Stream per order (replay after reconnect) and PUBLISH the same
event (live). Each API process holds a single Pub/Sub connection and fans out to its SSE
clients through bounded queues, so clients cost memory, not Redis connections."""

import asyncio
import json
import logging
import time
from collections import defaultdict
from datetime import UTC, datetime
from typing import Any

from redis.exceptions import RedisError, ResponseError

from app.core.config import get_settings
from app.infrastructure.redis import redis
from app.services import rider_service
from app.services.eta_service import Job, eta_seconds
from app.services.geo import Point

log = logging.getLogger(__name__)
LIVE = ("READY", "PICKED_UP")
RESYNC = "resync"  # queue marker: events were lost, send a fresh snapshot
CONTROL = "track:control"

# KEYS: version, stream, new rider's orders, former rider's orders
# ARGV: version, order, job json ('' = remove), event json, maxlen, ttl
STATUS_EVENT = """
local seen = tonumber(redis.call('GET', KEYS[1]) or '0')
if tonumber(ARGV[1]) <= seen then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[6])
redis.call('HDEL', KEYS[4], ARGV[2])
if ARGV[3] == '' then redis.call('HDEL', KEYS[3], ARGV[2])
else redis.call('HSET', KEYS[3], ARGV[2], ARGV[3]) end
local id = redis.call('XADD', KEYS[2], 'MAXLEN', '~', ARGV[5], '*', 'e', ARGV[4])
redis.call('EXPIRE', KEYS[2], ARGV[6])
redis.call('PUBLISH', KEYS[2], id .. '|' .. ARGV[4])
return 1
"""

# Location events must not overtake a newer status: skip if the version moved on.
LOCATION_EVENT = """
if tonumber(redis.call('GET', KEYS[1]) or ARGV[1]) ~= tonumber(ARGV[1]) then return 0 end
local id = redis.call('XADD', KEYS[2], 'MAXLEN', '~', ARGV[3], '*', 'e', ARGV[2])
redis.call('EXPIRE', KEYS[2], ARGV[4])
redis.call('PUBLISH', KEYS[2], id .. '|' .. ARGV[2])
return 1
"""


def stream_key(order_id: str) -> str:
    return f"track:{order_id}"


def version_key(order_id: str) -> str:
    return f"track:{order_id}:version"


def make_event(
    kind: str,
    order_id: str,
    status: str,
    rider_id: str | None,
    location: Point | None,
    eta: int | None,
    version: int,
) -> dict[str, Any]:
    return {
        "type": kind,
        "order_id": order_id,
        "status": status,
        "rider_id": rider_id,
        "location": location._asdict() if location else None,
        "eta_seconds": eta,
        "version": version,
        "timestamp": datetime.now(UTC).isoformat(),
    }


async def current_eta(
    job: Job, ready_by: float | None, rider_id: str | None
) -> tuple[int | None, dict[str, Any] | None]:
    """ETA and last rider position for one order, from live data."""
    prep_left = max(0.0, ready_by - time.time()) if ready_by else 0.0
    if rider_id is None or job.status not in LIVE:
        return eta_seconds(job, prep_left, None, []), None
    loc = await rider_service.last_known(rider_id)
    raw: dict[str, str] = await redis().hgetall(rider_service.orders_key(rider_id))
    jobs = [rider_service.decode_job(k, v)[1] for k, v in raw.items() if k != job.order_id]
    here = Point(loc["lat"], loc["lng"]) if loc else None
    return eta_seconds(job, prep_left, here, [*jobs, job]), loc


async def current_eta_or_unknown(
    job: Job, ready_by: float | None, rider_id: str | None
) -> tuple[int | None, dict[str, Any] | None]:
    """For reads: the order itself is in PostgreSQL, so losing Redis only hides position and ETA."""
    try:
        return await current_eta(job, ready_by, rider_id)
    except (RedisError, OSError) as exc:
        log.warning("live position unavailable", extra={"error": repr(exc)[:200]})
        return None, None


async def publish_status(payload: dict[str, Any]) -> None:
    """Consume one outbox event. Idempotent: replays carry an old version and are dropped."""
    s = get_settings()
    order_id, status, rider_id = payload["order_id"], payload["status"], payload["rider_id"]
    job = Job(order_id, status, Point(*payload["pickup"]), Point(*payload["drop"]))
    eta, loc = await current_eta(job, payload["ready_by"], rider_id)
    here = Point(loc["lat"], loc["lng"]) if loc else None
    event = make_event(payload["type"], order_id, status, rider_id, here, eta, payload["version"])
    live = rider_id is not None and status in LIVE
    await redis().eval(
        STATUS_EVENT,
        4,
        version_key(order_id),
        stream_key(order_id),
        rider_service.orders_key(rider_id or "none"),
        rider_service.orders_key(payload.get("former_rider_id") or "none"),
        payload["version"],
        order_id,
        rider_service.encode_job(payload["version"], job) if live else "",
        json.dumps(event),
        s.track_stream_maxlen,
        s.track_stream_ttl_seconds,
    )
    if live and rider_id:
        await _refresh_partners(rider_id, order_id, here)


async def _refresh_partners(rider_id: str, changed: str, here: Point | None) -> None:
    """A change to one order on a route moves the ETA of the other."""
    raw: dict[str, str] = await redis().hgetall(rider_service.orders_key(rider_id))
    if here and len(raw) > 1:
        jobs = [rider_service.decode_job(k, v) for k, v in raw.items()]
        await publish_location(rider_id, here, jobs, kind="eta", skip=changed)


async def publish_location(
    rider_id: str, here: Point, jobs: list[tuple[int, Job]], kind: str = "location", skip: str | None = None
) -> None:
    if not jobs:
        return
    s = get_settings()
    everything = [job for _, job in jobs]
    async with redis().pipeline(transaction=False) as pipe:
        for version, job in jobs:
            if job.order_id == skip:
                continue
            eta = eta_seconds(job, 0, here, everything)
            event = make_event(kind, job.order_id, job.status, rider_id, here, eta, version)
            pipe.eval(
                LOCATION_EVENT,
                2,
                version_key(job.order_id),
                stream_key(job.order_id),
                version,
                json.dumps(event),
                s.track_stream_maxlen,
                s.track_stream_ttl_seconds,
            )
        await pipe.execute()


async def last_event_id(order_id: str) -> str:
    entries = await redis().xrevrange(stream_key(order_id), count=1)
    return entries[0][0] if entries else "0-0"


async def replay(order_id: str, after: str) -> list[tuple[str, str]]:
    """Events missed since `after`, oldest first."""
    try:
        entries = await redis().xrange(stream_key(order_id), min=f"({after}")
    except ResponseError:  # malformed Last-Event-ID: the snapshot that follows is enough
        return []
    return [(event_id, fields["e"]) for event_id, fields in entries]


def id_key(event_id: str) -> tuple[int, int]:
    ms, _, seq = event_id.partition("-")
    return int(ms), int(seq or 0)


class Hub:
    """One Pub/Sub connection shared by every SSE client in this process."""

    def __init__(self) -> None:
        self.clients: dict[str, set[asyncio.Queue[str]]] = defaultdict(set)
        self.confirmed: dict[str, asyncio.Event] = {}
        self.pubsub: Any = None
        self.task: asyncio.Task | None = None

    def start(self) -> None:
        self.task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        if self.task:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)

    async def join(self, order_id: str) -> asyncio.Queue[str]:
        queue: asyncio.Queue[str] = asyncio.Queue(get_settings().sse_queue_size)
        channel = stream_key(order_id)
        if channel not in self.confirmed:
            self.confirmed[channel] = asyncio.Event()
            self.clients[channel].add(queue)
            if self.pubsub is not None:
                try:
                    await self.pubsub.subscribe(channel)
                except (RedisError, OSError):
                    log.warning("subscribe failed, the reader will resubscribe")
        self.clients[channel].add(queue)
        try:  # wait until Redis confirms, so nothing falls between snapshot and stream
            await asyncio.wait_for(self.confirmed[channel].wait(), 2)
        except TimeoutError:
            self._offer(queue, RESYNC)
        return queue

    async def leave(self, order_id: str, queue: asyncio.Queue[str]) -> None:
        channel = stream_key(order_id)
        self.clients[channel].discard(queue)
        if not self.clients[channel]:
            del self.clients[channel]
            self.confirmed.pop(channel, None)
            if self.pubsub is not None:
                try:
                    await self.pubsub.unsubscribe(channel)
                except (RedisError, OSError):
                    pass

    @staticmethod
    def _offer(queue: asyncio.Queue[str], message: str) -> None:
        """Never block on a slow client: drop its backlog and have it resynchronise."""
        try:
            queue.put_nowait(message)
        except asyncio.QueueFull:
            while not queue.empty():
                queue.get_nowait()
            queue.put_nowait(RESYNC)

    async def _run(self) -> None:
        first = True
        while True:
            try:
                async with redis().pubsub() as self.pubsub:
                    for event in self.confirmed.values():
                        event.clear()
                    await self.pubsub.subscribe(CONTROL, *self.confirmed)
                    if not first:  # messages were missed while disconnected
                        for queues in self.clients.values():
                            for queue in queues:
                                self._offer(queue, RESYNC)
                    first = False
                    while True:
                        message = await self.pubsub.get_message(timeout=2)
                        if message is None:
                            continue
                        channel = message["channel"]
                        if message["type"] == "subscribe" and channel in self.confirmed:
                            self.confirmed[channel].set()
                        elif message["type"] == "message":
                            for queue in tuple(self.clients.get(channel, ())):
                                self._offer(queue, message["data"])
            except (RedisError, OSError) as exc:
                log.warning("tracking pub/sub lost, reconnecting", extra={"error": str(exc)})
                self.pubsub = None
                await asyncio.sleep(0.5)


hub = Hub()
