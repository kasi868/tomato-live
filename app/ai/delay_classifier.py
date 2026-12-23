"""Rule-based delay classification. Every reason is tied to a recorded timestamp, offer
or ping; when nothing on record explains the delay the answer is UNKNOWN."""

from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from typing import Any, Literal

from redis.exceptions import RedisError
from sqlalchemy import case, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models import DeliveryOffer, Order
from app.services import rider_service, tracking_service
from app.services.dispatch_service import job_of
from app.services.eta_service import leg_seconds
from app.services.events import db_now, ready_by
from app.services.geo import Point

Reason = Literal[
    "RESTAURANT_PREPARATION_DELAY",
    "NO_RIDER_AVAILABLE",
    "OFFER_TIMEOUT",
    "RIDER_OFFLINE",
    "PICKUP_DELAY",
    "DELIVERY_DELAY",
    "PAYMENT_PENDING",
    "UNKNOWN",
]
GRACE = timedelta(minutes=2)
SEARCH_GRACE = timedelta(seconds=20)
PICKUP_ALLOWANCE = timedelta(minutes=10)


@dataclass(slots=True)
class Evidence:
    now: datetime
    status: str
    created_at: datetime
    promised_at: datetime
    prep: timedelta
    drive: timedelta  # expected restaurant -> customer
    paid_at: datetime | None = None
    accepted_at: datetime | None = None
    ready_at: datetime | None = None
    assigned_at: datetime | None = None
    picked_up_at: datetime | None = None
    delivered_at: datetime | None = None
    eta_seconds: int | None = None
    unanswered_offers: int = 0
    offers: int = 0
    rider_silent_seconds: int | None = None


@dataclass(slots=True)
class DelayReport:
    is_late: bool
    reason: Reason | None  # None: on time and nothing is holding the order up
    evidence: list[str] = field(default_factory=list)

    def dict(self) -> dict[str, Any]:
        return asdict(self)


def _mins(t: timedelta) -> str:
    seconds = max(0, round(t.total_seconds()))
    return f"{seconds} seconds" if seconds < 90 else f"{round(seconds / 60)} minutes"


def classify(e: Evidence) -> DelayReport:
    if e.status == "CANCELLED":
        return DelayReport(False, None, ["order was cancelled"])
    if e.status == "PLACED" and e.paid_at is None:
        waited = _mins(e.now - e.created_at)
        return DelayReport(False, "PAYMENT_PENDING", [f"no successful payment after {waited}"])
    if e.status == "DELIVERED":
        late = e.delivered_at is not None and e.delivered_at > e.promised_at + GRACE
        return _slowest_stage(e) if late else DelayReport(False, None, ["delivered within the promised time"])

    projected = e.now + timedelta(seconds=e.eta_seconds or 0)
    late = projected > e.promised_at + GRACE
    reason, why = _current_blocker(e)
    if reason is None and late:
        past = _slowest_stage(e)
        return past
    return DelayReport(late, reason, [why] if why else [])


def _current_blocker(e: Evidence) -> tuple[Reason | None, str]:
    offline = get_settings().rider_offline_seconds
    if e.status == "PLACED" and e.paid_at and e.now - e.paid_at > e.prep / 3:
        return "RESTAURANT_PREPARATION_DELAY", (f"restaurant has not accepted {_mins(e.now - e.paid_at)} after payment")
    if e.status == "ACCEPTED" and e.accepted_at and e.now - e.accepted_at > e.prep:
        return "RESTAURANT_PREPARATION_DELAY", (f"cooking for {_mins(e.now - e.accepted_at)}, expected {_mins(e.prep)}")
    if e.status == "READY" and e.assigned_at is None and e.ready_at:
        waited = e.now - e.ready_at
        if e.unanswered_offers:
            return "OFFER_TIMEOUT", f"{e.unanswered_offers} rider offer(s) were not accepted"
        if e.offers == 0 and waited > SEARCH_GRACE:
            return "NO_RIDER_AVAILABLE", f"no free rider in range for {_mins(waited)}"
    carried = e.status in ("READY", "PICKED_UP") and e.assigned_at
    if carried and e.rider_silent_seconds is not None and e.rider_silent_seconds >= offline:
        silent = _mins(timedelta(seconds=e.rider_silent_seconds))
        return "RIDER_OFFLINE", f"no location from the rider for {silent}"
    if e.status == "READY" and e.assigned_at and e.now - e.assigned_at > PICKUP_ALLOWANCE:
        return "PICKUP_DELAY", f"rider assigned {_mins(e.now - e.assigned_at)} ago, food not collected"
    if e.status == "PICKED_UP" and e.picked_up_at and e.now - e.picked_up_at > e.drive + GRACE:
        return "DELIVERY_DELAY", (f"on the road for {_mins(e.now - e.picked_up_at)}, expected {_mins(e.drive)}")
    return None, ""


def _slowest_stage(e: Evidence) -> DelayReport:
    """Late with no current blocker: name the finished stage that overran most, if any did."""
    overruns: list[tuple[timedelta, Reason, str]] = []

    def add(reason: Reason, label: str, start: datetime | None, end: datetime | None, allowed: timedelta):
        if start and end and end - start > allowed:
            text = f"{label} took {_mins(end - start)}, expected {_mins(allowed)}"
            overruns.append((end - start - allowed, reason, text))

    add("RESTAURANT_PREPARATION_DELAY", "restaurant (accepting and cooking)", e.paid_at, e.ready_at, e.prep)
    search: Reason = "OFFER_TIMEOUT" if e.unanswered_offers else "NO_RIDER_AVAILABLE"
    add(search, "finding a rider", e.ready_at, e.assigned_at, GRACE)
    add("PICKUP_DELAY", "collecting the food", e.assigned_at, e.picked_up_at, PICKUP_ALLOWANCE)
    add("DELIVERY_DELAY", "the drive", e.picked_up_at, e.delivered_at, e.drive + GRACE)
    if not overruns:
        return DelayReport(True, "UNKNOWN", ["no recorded stage explains the delay"])
    _, reason, text = max(overruns, key=lambda o: o[0])
    return DelayReport(True, reason, [text])


async def gather(db: AsyncSession, order: Order) -> Evidence:
    offers, unanswered = (
        await db.execute(
            select(
                func.count(),
                func.count(case((DeliveryOffer.status.in_(("EXPIRED", "REJECTED")), 1))),
            ).where(DeliveryOffer.order_id == order.id)
        )
    ).one()
    eta, _ = await tracking_service.current_eta_or_unknown(job_of(order), ready_by(order), order.rider_id)
    silent = None
    if order.rider_id and order.status in ("READY", "PICKED_UP"):
        try:
            loc = await rider_service.last_known(order.rider_id)
        except (RedisError, OSError):
            loc = None
        silent = loc["age_seconds"] if loc else None
    pickup, drop = Point(order.pickup_lat, order.pickup_lng), Point(order.drop_lat, order.drop_lng)
    return Evidence(
        now=await db_now(db),
        status=order.status,
        created_at=order.created_at,
        promised_at=order.promised_at,
        prep=timedelta(seconds=order.prep_seconds),
        drive=timedelta(seconds=leg_seconds(pickup, drop) + get_settings().eta_stop_seconds),
        paid_at=order.paid_at,
        accepted_at=order.accepted_at,
        ready_at=order.ready_at,
        assigned_at=order.assigned_at,
        picked_up_at=order.picked_up_at,
        delivered_at=order.delivered_at,
        eta_seconds=eta,
        unanswered_offers=unanswered,
        offers=offers,
        rider_silent_seconds=silent,
    )
