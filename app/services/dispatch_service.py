"""Finding a rider for a READY order, and the life of an offer.

Every decision is made inside a transaction holding the order row lock, so all
actors on one order (workers, accepts, cancels, expiry) are strictly serialised."""

import logging
from collections import defaultdict
from dataclasses import dataclass
from datetime import timedelta
from uuid import uuid4

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import metrics
from app.core.config import get_settings
from app.core.exceptions import conflict, forbidden, not_found
from app.infrastructure.database import session
from app.models import (
    AuditLog,
    CapacityReservation,
    DeliveryOffer,
    Order,
    ProcessedMessage,
    Rider,
    RiderAssignment,
)
from app.services import batching_service, capacity_service, rider_service, surge_service
from app.services.eta_service import Job
from app.services.events import db_now, order_changed, request_dispatch
from app.services.geo import Point
from app.services.surge_service import Surge

log = logging.getLogger(__name__)
# While a dispatch message is in flight; if it is lost, the sweeper retries after this.
LEASE = timedelta(seconds=5)
# FOR NO KEY UPDATE: exclusive between us, but compatible with the FOR KEY SHARE that a
# foreign key check takes. A batched offer references a second order, so plain FOR UPDATE
# could deadlock two transactions holding one order each.
LOCK = {"key_share": True}


@dataclass(frozen=True, slots=True)
class Candidate:
    rider_id: str
    distance_m: float
    score_m: float
    batched_with: str | None = None
    stale: bool = False


def job_of(o: Order) -> Job:
    return Job(o.id, o.status, Point(o.pickup_lat, o.pickup_lng), Point(o.drop_lat, o.drop_lng))


def rank(new: Job, riders: list[tuple[rider_service.Nearby, list[Job]]], surge: Surge) -> list[Candidate]:
    """Idle riders score their distance. A loaded rider scores the same if the orders
    batch well; otherwise the distance they must cover before reaching this pickup.
    Riders who missed several pings come last: an offer to a dead phone costs 30 seconds."""
    s = get_settings()
    out = []
    for near, jobs in riders:
        score, batched_with = near.distance_m, None
        if jobs:
            fits = len(jobs) == 1 and len(jobs) < s.batch_max_orders
            if fits and batching_service.check(near.location, jobs[0], new).ok:
                batched_with = jobs[0].order_id
                score -= s.surge_batch_bonus_m if surge.active else 0
            else:
                score = batching_service.distance_after_current(near.location, jobs, new.pickup)
        out.append(
            Candidate(near.rider_id, near.distance_m, score, batched_with, near.silent_seconds > s.rider_stale_seconds)
        )
    return sorted(out, key=lambda c: (c.stale, c.score_m, c.rider_id))


async def _riders_with_room(
    db: AsyncSession, pickup: Point, radius: float
) -> tuple[list[tuple[rider_service.Nearby, list[Job]]], int]:
    """Online riders in range with a free slot and their current jobs, plus total free slots."""
    first = get_settings().dispatch_candidates
    for count in (first, first * 10):  # look further out only if everyone close by is full
        near = await rider_service.nearby(pickup, radius, count)
        ids = [n.rider_id for n in near]
        if not ids:
            return [], 0
        rows = await db.execute(
            select(Rider.id, Rider.capacity - Rider.active_load).where(
                Rider.id.in_(ids), Rider.is_available, Rider.active_load < Rider.capacity
            )
        )
        room = {rid: free for rid, free in rows}
        if room or len(near) < count // 2:
            break
    if not room:
        return [], 0
    jobs: dict[str, list[Job]] = defaultdict(list)
    live = await db.execute(
        select(CapacityReservation.rider_id, Order)
        .join(Order, Order.id == CapacityReservation.order_id)
        .where(CapacityReservation.rider_id.in_(room), CapacityReservation.state != "RELEASED")
        .order_by(CapacityReservation.created_at)
    )
    for rid, order in live:
        jobs[rid].append(job_of(order))
    return [(n, jobs[n.rider_id]) for n in near if n.rider_id in room], sum(room.values())


async def dispatch(order_id: str, message_id: str | None = None) -> str:
    """Entry point for one queue message. Safe to run any number of times in parallel."""
    async with session() as db:
        order = await db.get(Order, order_id)
        if order is None or order.next_dispatch_at is None:
            outcome = "noop"
        else:
            now = await db_now(db)
            waited = (now - order.ready_at).total_seconds() if order.ready_at else 0.0
            pickup = Point(order.pickup_lat, order.pickup_lng)
            _, supply = await _riders_with_room(db, pickup, get_settings().dispatch_radius_m)
            surge = await surge_service.assess(db, order.zone, supply, waited)
            if surge.active and supply == 0:
                _, supply = await _riders_with_room(db, pickup, surge.radius_m)
            oldest = await surge_service.longest_waiting(db, order.zone) if surge.active and supply else None
            await db.rollback()
            if oldest and oldest != order_id:
                await _offer_to_best(oldest, surge)
            outcome = await _offer_to_best(order_id, surge, message_id, look=supply > 0)
    metrics.DISPATCH.labels(outcome).inc()
    log.info("dispatch", extra={"order_id": order_id, "outcome": outcome})
    return outcome


async def _offer_to_best(order_id: str, surge: Surge, message_id: str | None = None, look: bool = True) -> str:
    """`look=False` when the caller just found every rider in range full: only book the retry."""
    s = get_settings()
    async with session() as db, db.begin():
        order = await db.get(Order, order_id, with_for_update=LOCK)
        if message_id is not None:
            seen = insert(ProcessedMessage).values(message_id=message_id).on_conflict_do_nothing()
            fresh = await db.execute(seen.returning(ProcessedMessage.message_id))
            if fresh.first() is None:
                return "duplicate"
        if order is None or order.next_dispatch_at is None:
            return "noop"  # offered, assigned or cancelled since the message was sent

        new = job_of(order)
        riders, _ = await _riders_with_room(db, new.pickup, surge.radius_m) if look else ([], 0)
        tried = set(
            await db.scalars(
                select(DeliveryOffer.rider_id).where(
                    DeliveryOffer.order_id == order_id,
                    DeliveryOffer.dispatch_round == order.dispatch_round,
                )
            )
        )
        for c in rank(new, [r for r in riders if r[0].rider_id not in tried], surge):
            if not await capacity_service.try_reserve(db, c.rider_id):
                continue  # filled up since we looked; take the next nearest
            now = await db_now(db)
            offer = DeliveryOffer(
                id=str(uuid4()),
                order_id=order_id,
                rider_id=c.rider_id,
                dispatch_round=order.dispatch_round,
                distance_m=c.distance_m,
                batched_with=c.batched_with,
                surge=surge.active,
                created_at=now,
                expires_at=now + timedelta(seconds=s.offer_ttl_seconds),
            )
            db.add(offer)
            await db.flush()
            db.add(CapacityReservation(rider_id=c.rider_id, order_id=order_id, offer_id=offer.id))
            if order.dispatch_attempts == 0 and order.ready_at:
                metrics.DISPATCH_WAIT.observe((now - order.ready_at).total_seconds())
            order.dispatch_attempts += 1
            order.next_dispatch_at = None
            metrics.OFFERS.labels("created").inc()
            if c.batched_with:
                metrics.BATCHED.inc()
            return "offered"

        # Nobody right now. If everyone in range has already declined, start a new round.
        if riders and all(near.rider_id in tried for near, _ in riders):
            order.dispatch_round += 1
        order.dispatch_attempts += 1
        delay = min(s.dispatch_retry_max_seconds, 0.5 * 1.5 ** min(order.dispatch_attempts, 10))
        order.next_dispatch_at = await db_now(db) + timedelta(seconds=delay)
        return "no_rider"


def _close_offer(offer: DeliveryOffer, status: str, now) -> None:
    offer.status, offer.resolved_at = status, now
    metrics.OFFERS.labels(status.lower()).inc()


async def _back_to_queue(db: AsyncSession, order: Order, offer: DeliveryOffer, status: str, now) -> None:
    """End a pending offer unsuccessfully and ask for the next rider."""
    _close_offer(offer, status, now)
    await capacity_service.release(db, order.id)
    order.next_dispatch_at = now + LEASE
    request_dispatch(db, order.id, priority=5)


async def _lock_offer(db: AsyncSession, rider_id: str, offer_id: str) -> tuple[Order, DeliveryOffer]:
    offer = await db.get(DeliveryOffer, offer_id)
    if offer is None:
        raise not_found("offer")
    if offer.rider_id != rider_id:
        raise forbidden("This offer belongs to another rider")
    order = await db.get(Order, offer.order_id, with_for_update=LOCK)
    assert order is not None
    await db.refresh(offer)  # re-read now that nobody else can change it
    return order, offer


async def accept(rider_id: str, offer_id: str) -> RiderAssignment:
    async with session() as db, db.begin():
        order, offer = await _lock_offer(db, rider_id, offer_id)
        now = await db_now(db)  # after the lock wait, so waiting cannot stretch the 30 seconds
        if offer.status == "ACCEPTED":
            same_offer = select(RiderAssignment).where(RiderAssignment.offer_id == offer_id)
            assignment = (await db.execute(same_offer)).scalar_one()
            if assignment.state == "CANCELLED":
                raise conflict("ORDER_NOT_AVAILABLE", "This delivery was cancelled or reassigned")
            return assignment  # a retry of a successful accept
        if offer.status == "PENDING" and now < offer.expires_at:
            if order.status != "READY" or order.rider_id is not None:
                raise conflict("ORDER_NOT_AVAILABLE", "This order can no longer be accepted")
            rider = await db.get_one(Rider, rider_id)
            if not rider.is_available:
                raise conflict("RIDER_UNAVAILABLE", "Go on duty before accepting offers")
            return await _assign(db, order, offer, now)
        if offer.status == "PENDING":
            await _back_to_queue(db, order, offer, "EXPIRED", now)
        status = offer.status
    # Raised after the block so that expiring the offer above is committed.
    if status == "EXPIRED":
        raise conflict("OFFER_EXPIRED", "This offer expired and moved to another rider")
    raise conflict("OFFER_NOT_PENDING", f"This offer is {status.lower()}", status=status)


async def _assign(db: AsyncSession, order: Order, offer: DeliveryOffer, now) -> RiderAssignment:
    _close_offer(offer, "ACCEPTED", now)
    slot = await db.execute(
        select(CapacityReservation).where(
            CapacityReservation.offer_id == offer.id, CapacityReservation.state == "RESERVED"
        )
    )
    slot.scalar_one().state = "ACTIVE"  # the slot taken for the offer becomes the assignment's slot
    batch_id = None
    if offer.batched_with:
        partner = (
            await db.execute(
                select(RiderAssignment).where(
                    RiderAssignment.order_id == offer.batched_with,
                    RiderAssignment.rider_id == offer.rider_id,
                    RiderAssignment.state == "ACTIVE",
                )
            )
        ).scalar_one_or_none()
        if partner:  # it may have been cancelled or declined meanwhile: then this is a normal delivery
            batch_id = partner.batch_id = partner.batch_id or str(uuid4())
    assignment = RiderAssignment(
        id=str(uuid4()), order_id=order.id, rider_id=offer.rider_id, offer_id=offer.id, batch_id=batch_id
    )
    db.add(assignment)
    order.rider_id, order.assigned_at = offer.rider_id, now
    order_changed(db, order, "assigned")
    return assignment


async def reject(rider_id: str, offer_id: str) -> None:
    async with session() as db, db.begin():
        order, offer = await _lock_offer(db, rider_id, offer_id)
        if offer.status == "REJECTED":
            return
        if offer.status != "PENDING":
            raise conflict("OFFER_NOT_PENDING", f"This offer is {offer.status.lower()}", status=offer.status)
        now = await db_now(db)
        await _back_to_queue(db, order, offer, "REJECTED" if now < offer.expires_at else "EXPIRED", now)


async def pending_offers(rider_id: str) -> list[DeliveryOffer]:
    async with session() as db:
        rows = await db.scalars(  # polled constantly, so one round trip
            select(DeliveryOffer)
            .where(
                DeliveryOffer.rider_id == rider_id,
                DeliveryOffer.status == "PENDING",
                DeliveryOffer.expires_at > func.clock_timestamp(),
            )
            .order_by(DeliveryOffer.created_at)
        )
        return list(rows)


async def expire_due(limit: int = 100) -> int:
    """Expiry is driven by expires_at in the database, so it survives any restart."""
    async with session() as db:
        now = await db_now(db)
        due = (
            await db.execute(
                select(DeliveryOffer.id, DeliveryOffer.order_id)
                .where(DeliveryOffer.status == "PENDING", DeliveryOffer.expires_at <= now)
                .order_by(DeliveryOffer.expires_at)
                .limit(limit)
            )
        ).all()
    expired = 0
    for offer_id, order_id in due:
        async with session() as db, db.begin():
            order = await db.get(Order, order_id, with_for_update=LOCK)
            offer = await db.get(DeliveryOffer, offer_id)
            if order and offer and offer.status == "PENDING":
                await _back_to_queue(db, order, offer, "EXPIRED", await db_now(db))
                expired += 1
    return expired


async def requeue_waiting(limit: int = 100) -> int:
    """Safety net and retry timer: any READY order without offer or rider whose time has
    come is queued again, whatever happened to its previous message."""
    async with session() as db, db.begin():
        now = await db_now(db)
        orders = await db.scalars(
            select(Order)
            .where(Order.next_dispatch_at <= now)
            .order_by(Order.ready_at)
            .limit(limit)
            .with_for_update(skip_locked=True, key_share=True)
        )
        count = 0
        for order in orders:
            order.next_dispatch_at = now + LEASE
            waited = (now - order.ready_at).total_seconds() if order.ready_at else 0
            request_dispatch(db, order.id, priority=min(9, int(waited // 10)))
            count += 1
        return count


async def unassign(order_id: str, actor_id: str | None, reason: str, only_from: str | None = None) -> Order:
    """Take an order from its rider before pickup and dispatch it again: an admin's decision, or
    (actor_id None) the rider went silent. `only_from` guards the automatic case: if the order has
    changed hands since the caller looked, nothing happens."""
    async with session() as db, db.begin():
        order = await db.get(Order, order_id, with_for_update=LOCK)
        if order is None:
            raise not_found("order")
        if order.status != "READY" or order.rider_id is None or only_from not in (None, order.rider_id):
            raise conflict("NOT_ASSIGNED", "Only an assigned order that is not picked up can be reassigned")
        await end_assignment(db, order, "CANCELLED")
        former, order.rider_id, order.assigned_at = order.rider_id, None, None
        order.next_dispatch_at = await db_now(db) + LEASE
        db.add(
            AuditLog(
                actor_id=actor_id,
                action="order.unassign",
                subject=order_id,
                details={"rider_id": former, "reason": reason},
            )
        )
        order_changed(db, order, "unassigned", former_rider=former)
        request_dispatch(db, order.id, priority=9)
        return order


async def end_assignment(db: AsyncSession, order: Order, state: str) -> None:
    """Close whatever ties a rider to this order (offer or assignment) and free the slot."""
    now = await db_now(db)
    offers = await db.scalars(
        select(DeliveryOffer).where(DeliveryOffer.order_id == order.id, DeliveryOffer.status == "PENDING")
    )
    for offer in offers:
        _close_offer(offer, "CANCELLED", now)
    active = await db.scalars(
        select(RiderAssignment).where(RiderAssignment.order_id == order.id, RiderAssignment.state == "ACTIVE")
    )
    for assignment in active:
        assignment.state, assignment.ended_at = state, now
    await capacity_service.release(db, order.id)
