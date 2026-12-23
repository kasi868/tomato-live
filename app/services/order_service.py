import hashlib
import json
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.exceptions import AppError, conflict, forbidden, not_found
from app.core.security import Principal
from app.infrastructure.database import session
from app.models import (
    DeliveryOffer,
    IdempotencyRecord,
    MenuItem,
    Order,
    OrderStatusHistory,
    Payment,
    Restaurant,
    User,
)
from app.schemas import OrderCreate
from app.services import dispatch_service, tracking_service
from app.services.dispatch_service import LEASE, LOCK
from app.services.eta_service import nominal_seconds
from app.services.events import db_now, order_changed, ready_by, request_dispatch
from app.services.geo import Point, zone_of

# Off-menu items exist only in evaluation mode, where the caller cannot know our menus.
EVAL_DEFAULT_PRICE = Decimal(100)

# from -> to -> roles allowed to do it. Anything absent is illegal for everyone.
TRANSITIONS: dict[str, dict[str, set[str]]] = {
    "PLACED": {"ACCEPTED": {"restaurant"}, "CANCELLED": {"customer", "restaurant", "admin"}},
    "ACCEPTED": {"READY": {"restaurant"}, "CANCELLED": {"restaurant", "admin"}},
    "READY": {"PICKED_UP": {"rider"}, "CANCELLED": {"restaurant", "admin"}},
    "PICKED_UP": {"DELIVERED": {"rider"}},
    "DELIVERED": {},
    "CANCELLED": {},
}


def parse_id(value: str, what: str) -> str:
    """Path ids are opaque to clients: anything that is not one of ours is simply not found."""
    try:
        return str(UUID(value))
    except ValueError:
        raise not_found(what) from None


def money(minor: int) -> int | float:
    return minor // 100 if minor % 100 == 0 else minor / 100


def present(o: Order, payment_status: str | None = None) -> dict[str, Any]:
    paid = "SUCCEEDED" if o.paid_at else "PENDING"
    return {
        "id": o.id,
        "status": o.status,
        "total": money(o.total_minor),
        "currency": o.currency,
        "payment_status": payment_status or ("REFUND_DUE" if o.paid_at and o.status == "CANCELLED" else paid),
        "customer_id": o.customer_id,
        "restaurant_id": o.restaurant_id,
        "rider_id": o.rider_id,
        "items": o.items,
        "pickup": {"lat": o.pickup_lat, "lng": o.pickup_lng},
        "drop": {"lat": o.drop_lat, "lng": o.drop_lng},
        "created_at": o.created_at.isoformat(),
        "promised_at": o.promised_at.isoformat(),
    }


# --- creation ---------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class Created:
    status_code: int
    body: dict[str, Any]
    replayed: bool


async def create(customer_id: str, key: str, body: OrderCreate) -> Created:
    canonical = json.dumps(body.model_dump(mode="json"), sort_keys=True)
    fingerprint = hashlib.sha256(canonical.encode()).hexdigest()
    async with session() as db, db.begin():
        # The primary key (customer, key) decides the winner. A concurrent duplicate blocks
        # here until the first request commits, then replays its stored response.
        claim = await db.execute(
            insert(IdempotencyRecord)
            .values(customer_id=customer_id, key=key, fingerprint=fingerprint)
            .on_conflict_do_nothing()
            .returning(IdempotencyRecord.key)
        )
        record = await db.get_one(IdempotencyRecord, (customer_id, key))
        if claim.first() is None:
            if record.fingerprint != fingerprint:
                raise conflict("IDEMPOTENCY_KEY_REUSED", "This Idempotency-Key was used with a different request body")
            assert record.response is not None and record.status_code is not None
            return Created(record.status_code, record.response, replayed=True)
        order = await _build(db, customer_id, body)
        db.add(order)
        await db.flush()
        _history(db, order, None, customer_id, "customer")
        order_changed(db, order, "status")
        record.status_code, record.response = 201, present(order)
        return Created(201, record.response, replayed=False)


async def _build(db: AsyncSession, customer_id: str, body: OrderCreate) -> Order:
    restaurant = await db.get(Restaurant, parse_id(body.restaurant_id, "restaurant"))
    if restaurant is None:
        raise not_found("restaurant")
    if body.drop:
        drop = Point(body.drop.lat, body.drop.lng)
    else:
        customer = await db.get_one(User, customer_id)
        if customer.default_lat is None or customer.default_lng is None:
            raise AppError(422, "DROP_REQUIRED", "Send a drop location or save a default address")
        drop = Point(customer.default_lat, customer.default_lng)
    items, total = await _price(db, restaurant.id, body)
    pickup = Point(restaurant.lat, restaurant.lng)
    now = await db_now(db)
    return Order(
        id=str(uuid4()),
        customer_id=customer_id,
        restaurant_id=restaurant.id,
        status="PLACED",
        total_minor=total,
        items=items,
        pickup_lat=pickup.lat,
        pickup_lng=pickup.lng,
        drop_lat=drop.lat,
        drop_lng=drop.lng,
        zone=zone_of(pickup, get_settings().surge_zone_degrees),
        prep_seconds=restaurant.prep_seconds,
        created_at=now,
        promised_at=now + timedelta(seconds=nominal_seconds(pickup, drop, restaurant.prep_seconds)),
        version=0,
    )


async def _price(db: AsyncSession, restaurant_id: str, body: OrderCreate) -> tuple[list[dict], int]:
    menu = (await db.scalars(select(MenuItem).where(MenuItem.restaurant_id == restaurant_id, MenuItem.available))).all()
    by_id = {m.id: m for m in menu}
    by_name = {m.name.lower(): m for m in menu}
    lines, total = [], 0
    for item in body.items:
        dish = by_id.get(item.menu_item_id or "") or by_name.get((item.name or "").lower())
        if dish:
            name, unit = dish.name, dish.price_minor
        elif get_settings().eval_enabled:
            name = item.name or item.menu_item_id or "Item"
            unit = int((item.price or EVAL_DEFAULT_PRICE) * 100)
        else:
            raise AppError(
                422,
                "UNKNOWN_ITEM",
                "Item is not on this restaurant's menu",
                {"menu_item_id": item.menu_item_id, "name": item.name},
            )
        lines.append(
            {
                "menu_item_id": dish.id if dish else None,
                "name": name,
                "quantity": item.quantity,
                "price": money(unit),
            }
        )
        total += unit * item.quantity
    return lines, total


# --- transitions ------------------------------------------------------------
def _history(
    db: AsyncSession,
    order: Order,
    before: str | None,
    actor: str | None,
    role: str,
    reason: str | None = None,
) -> None:
    db.add(
        OrderStatusHistory(
            order_id=order.id,
            from_status=before,
            to_status=order.status,
            actor_id=actor,
            actor_role=role,
            reason=reason,
        )
    )


def _owns(user: Principal, order: Order) -> bool:
    owner = {"customer": order.customer_id, "restaurant": order.restaurant_id, "rider": order.rider_id}
    return user.role == "admin" or owner.get(user.role) == user.id


async def change_status(user: Principal, order_id: str, target: str, reason: str | None) -> dict[str, Any]:
    async with session() as db, db.begin():
        order = await db.get(Order, parse_id(order_id, "order"), with_for_update=LOCK)
        if order is None:
            raise not_found("order")
        if not _owns(user, order):
            raise forbidden("This is not your order")
        if get_settings().auto_accept_on_payment and order.status == target == "ACCEPTED" and user.role == "restaurant":
            return present(order)  # payment already accepted it; the restaurant's own accept is a no-op
        allowed = TRANSITIONS[order.status].get(target)
        if allowed is None:
            raise conflict(
                "ILLEGAL_TRANSITION",
                f"An order cannot go from {order.status} to {target}",
                current=order.status,
                requested=target,
                allowed=sorted(TRANSITIONS[order.status]),
            )
        if user.role not in allowed:
            if target == "CANCELLED":
                raise conflict(
                    "CANCELLATION_NOT_ALLOWED",
                    f"A {user.role} cannot cancel an order that is {order.status}",
                    current=order.status,
                )
            raise forbidden(f"A {user.role} cannot set status {target}")
        await apply(db, order, target, user.id, user.role, reason)
        return present(order)


async def apply(
    db: AsyncSession, order: Order, target: str, actor: str | None, role: str, reason: str | None = None
) -> None:
    """Perform a checked transition. The caller holds the order row lock."""
    now = await db_now(db)
    before = order.status
    if target == "ACCEPTED":
        if order.paid_at is None:
            raise conflict("PAYMENT_REQUIRED", "The order can be accepted only after payment succeeds")
        order.accepted_at = now
    elif target == "READY":
        order.ready_at, order.next_dispatch_at = now, now + LEASE
        order.status = target
        request_dispatch(db, order.id)
    elif target == "PICKED_UP":
        order.picked_up_at = now
    elif target == "DELIVERED":
        order.delivered_at = now
        await dispatch_service.end_assignment(db, order, "COMPLETED")
    elif target == "CANCELLED":
        order.cancelled_at, order.cancel_reason, order.next_dispatch_at = now, reason, None
        await dispatch_service.end_assignment(db, order, "CANCELLED")
        payment = (await db.scalars(select(Payment).where(Payment.order_id == order.id))).one_or_none()
        if payment:
            payment.status = "REFUND_DUE"
    order.status = target
    _history(db, order, before, actor, role, reason)
    order_changed(db, order, "status")


# --- reads ------------------------------------------------------------------
async def load_visible(user: Principal, order_id: str) -> Order:
    """Fetch an order the user may see. A rider also sees orders currently offered to them."""
    async with session() as db:
        order = await db.get(Order, parse_id(order_id, "order"))
        if order is None:
            raise not_found("order")
        if not _owns(user, order):
            offered = select(DeliveryOffer.id).where(
                DeliveryOffer.order_id == order.id,
                DeliveryOffer.rider_id == user.id,
                DeliveryOffer.status == "PENDING",
            )
            if user.role != "rider" or (await db.execute(offered)).first() is None:
                raise forbidden("This is not your order")
        return order


async def detail(order: Order) -> dict[str, Any]:
    eta, loc = await tracking_service.current_eta_or_unknown(
        dispatch_service.job_of(order), ready_by(order), order.rider_id
    )
    async with session() as db:
        rows = await db.scalars(
            select(OrderStatusHistory).where(OrderStatusHistory.order_id == order.id).order_by(OrderStatusHistory.id)
        )
        history = [{"status": h.to_status, "at": h.created_at, "by": h.actor_role} for h in rows]
    return present(order) | {"eta_seconds": eta, "rider_location": loc, "history": history}


async def list_for(user: Principal, status: str | None, limit: int) -> list[dict[str, Any]]:
    column = {"customer": Order.customer_id, "restaurant": Order.restaurant_id, "rider": Order.rider_id}
    query = select(Order).order_by(Order.created_at.desc()).limit(limit)
    if user.role != "admin":
        query = query.where(column[user.role] == user.id)
    if status:
        query = query.where(Order.status == status)
    async with session() as db:
        return [present(o) for o in await db.scalars(query)]


def to_minor(amount: Decimal) -> int | None:
    """Exact conversion; None if the amount has fractions of a paisa."""
    minor = amount * 100
    return int(minor) if minor == minor.to_integral_value() else None
