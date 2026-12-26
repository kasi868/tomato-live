import asyncio
import json
import re
import time
from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Response
from fastapi.responses import StreamingResponse

from app.core.config import get_settings
from app.core.exceptions import AppError
from app.core.metrics import SSE_CLIENTS
from app.core.security import Principal, stream_user
from app.models import Order
from app.services import order_service, tracking_service
from app.services.dispatch_service import job_of
from app.services.events import ready_by
from app.services.geo import Point
from app.services.tracking_service import RESYNC, hub, id_key

router = APIRouter(prefix="/api/orders", tags=["tracking"])
TERMINAL = ("DELIVERED", "CANCELLED")
EVENT_ID = re.compile(r"^\d{1,15}-\d{1,10}$")


def frame(event_id: str, data: str) -> str:
    return f"id: {event_id}\ndata: {data}\n\n"


def lost_access(user: Principal, event: dict) -> bool:
    """A rider may follow an order only while it is theirs. Everyone else's access never changes."""
    return user.role == "rider" and (event["type"] == "unassigned" or event["rider_id"] not in (None, user.id))


async def snapshot(user: Principal, order_id: str) -> tuple[str, dict]:
    last = await tracking_service.last_event_id(order_id)  # read first: the row below is at least as new
    order = await order_service.load_visible(user, order_id)
    eta, loc = await tracking_service.current_eta(job_of(order), ready_by(order), order.rider_id)
    here = Point(loc["lat"], loc["lng"]) if loc else None
    event = tracking_service.make_event("snapshot", order.id, order.status, order.rider_id, here, eta, order.version)
    return last, event


@router.get(
    "/{id}/track",
    response_class=StreamingResponse,
    responses={
        200: {
            "description": "Server-Sent Events. Each `data:` line is JSON: type (snapshot, status, payment, "
            "assigned, unassigned, location, eta), "
            "order_id, status, rider_id, location, eta_seconds, version, timestamp.",
            "content": {"text/event-stream": {}},
        },
        204: {"description": "Reconnect after the order finished: stop reconnecting"},
    },
)
async def track(
    id: str,
    user: Annotated[Principal, Depends(stream_user)],
    last_event_id: Annotated[str | None, Header()] = None,
):
    """Live status, rider position and ETA. Reconnect with Last-Event-ID to replay what you missed.
    The stream ends after DELIVERED or CANCELLED, when your token expires, or when a rider loses the order."""
    order = await order_service.load_visible(user, id)  # authorise before the stream starts
    resume = last_event_id if last_event_id and EVENT_ID.match(last_event_id) else None
    if resume and order.status in TERMINAL and not await tracking_service.replay(order.id, resume):
        return Response(status_code=204)
    return StreamingResponse(
        stream(user, order, resume),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache, no-transform", "X-Accel-Buffering": "no"},
    )


async def stream(user: Principal, order: Order, resume: str | None) -> AsyncIterator[str]:
    queue = await hub.join(order.id)
    SSE_CLIENTS.inc()
    try:
        yield "retry: 2000\n\n"
        if resume:
            for event_id, data in await tracking_service.replay(order.id, resume):
                yield frame(event_id, data)
        sent, state = await snapshot(user, order.id)
        yield frame(sent, json.dumps(state))
        while state["status"] not in TERMINAL:
            left = user.expires_at - time.time()
            if left <= 0:
                return
            try:
                message = await asyncio.wait_for(queue.get(), min(left, get_settings().sse_heartbeat_seconds))
            except TimeoutError:
                yield ": keep-alive\n\n"
                continue
            if message == RESYNC:
                sent, state = await snapshot(user, order.id)
                yield frame(sent, json.dumps(state))
                continue
            event_id, _, data = message.partition("|")
            event = json.loads(data)
            # The snapshot reads PostgreSQL, which can be ahead of the stream: skip events it already
            # covers, so a client never sees the status go backwards.
            covered = event["version"] < state["version"] or (
                event["version"] == state["version"] and event["type"] not in ("location", "eta")
            )
            if covered or id_key(event_id) <= id_key(sent):
                continue
            if lost_access(user, event):  # judged on current events only: a late one may be about the past
                return
            sent, state = event_id, event
            yield frame(event_id, data)
    except AppError:
        return  # a fresh snapshot was refused: the order is no longer theirs
    finally:
        SSE_CLIENTS.dec()
        await hub.leave(order.id, queue)
