from datetime import UTC, datetime
from typing import Annotated

from fastapi import APIRouter, Depends

from app.core.exceptions import forbidden, not_found
from app.core.ratelimit import by_user
from app.core.security import Principal, require
from app.infrastructure.database import session
from app.models import Rider
from app.schemas import AcceptOut, Availability, LocationAck, LocationPing, Offers, RejectOut
from app.services import dispatch_service, rider_service, tracking_service
from app.services.geo import Point
from app.services.order_service import parse_id

router = APIRouter(prefix="/api/riders", tags=["riders"])


async def own_rider(id: str, user: Annotated[Principal, Depends(require("rider"))]) -> str:
    if id.lower() != user.id:
        raise forbidden("You can only act as yourself")
    return user.id


Self = Annotated[str, Depends(own_rider)]


@router.post("/{id}/location", response_model=LocationAck, dependencies=[by_user("location")])
async def ping(rider: Self, body: LocationPing):
    """Send every 5 seconds. Redis only: no database write. After 60 s of silence you go offline."""
    here = Point(body.lat, body.lng)
    sent = body.timestamp.timestamp() if body.timestamp else None
    result = await rider_service.ping(rider, here, sent, body.heading, body.speed)
    if result.accepted:
        await tracking_service.publish_location(rider, here, result.jobs)
    return {
        "rider_id": rider,
        "accepted": result.accepted,
        "online": True,
        "recorded_at": datetime.fromtimestamp(result.at, UTC),
    }


@router.post("/{id}/availability", response_model=Availability)
async def availability(rider: Self, body: Availability):
    """Go on or off duty. Deliveries already accepted are kept."""
    async with session() as db, db.begin():
        row = await db.get(Rider, rider, with_for_update={"key_share": True})
        if row is None:
            raise not_found("rider")
        row.is_available = body.available
    if not body.available:
        await rider_service.go_offline(rider)
    return body


@router.get("/{id}/offers", response_model=Offers)
async def offers(rider: Self):
    """Offers you can accept right now (each is open for 30 seconds)."""
    rows = await dispatch_service.pending_offers(rider)
    return {"offers": [{"offer_id": o.id, "order_id": o.order_id} for o in rows]}


@router.post(
    "/{id}/offers/{offerId}/accept",
    response_model=AcceptOut,
    responses={409: {"description": "Offer expired, withdrawn, or order no longer available"}},
)
async def accept(rider: Self, offerId: str):
    """Repeating a successful accept returns the same assignment."""
    a = await dispatch_service.accept(rider, parse_id(offerId, "offer"))
    return {
        "offer_id": a.offer_id,
        "order_id": a.order_id,
        "rider_id": a.rider_id,
        "assignment_id": a.id,
        "batch_id": a.batch_id,
    }


@router.post("/{id}/offers/{offerId}/reject", response_model=RejectOut)
async def reject(rider: Self, offerId: str):
    await dispatch_service.reject(rider, parse_id(offerId, "offer"))
    return {"offer_id": offerId}
