"""Schema. PostgreSQL is the authority for orders, offers, assignments and capacity.

Invariants enforced by the database itself (last line of defence behind row locks):
  * one live offer per order            uq_offer_pending_order
  * one live assignment per order       uq_assignment_active_order
  * one live capacity slot per order    uq_reservation_live_order
  * 0 <= rider load <= capacity         ck_riders_load
  * nothing past PLACED while unpaid    ck_orders_paid
  * nothing picked up without a rider   ck_orders_rider
"""

from datetime import datetime
from typing import Any
from uuid import uuid4

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    metadata = MetaData(
        naming_convention={
            "ix": "ix_%(table_name)s_%(column_0_name)s",
            "uq": "uq_%(table_name)s_%(column_0_name)s",
            "ck": "ck_%(table_name)s_%(constraint_name)s",
            "fk": "fk_%(table_name)s_%(column_0_name)s",
            "pk": "pk_%(table_name)s",
        }
    )
    type_annotation_map = {datetime: DateTime(timezone=True), dict[str, Any]: JSONB, list[Any]: JSONB}


Uid = UUID(as_uuid=False)


def pk() -> Mapped[str]:
    return mapped_column(Uid, primary_key=True, default=lambda: str(uuid4()))


def created() -> Mapped[datetime]:
    return mapped_column(server_default=func.clock_timestamp())


def one_of(column: str, *values: str) -> str:
    return f"{column} IN ({', '.join(repr(v) for v in values)})"


class User(Base):
    __tablename__ = "users"
    id: Mapped[str] = pk()
    role: Mapped[str] = mapped_column(String(16))
    email: Mapped[str | None] = mapped_column(String(254), unique=True)
    name: Mapped[str] = mapped_column(String(120))
    password_hash: Mapped[str | None] = mapped_column(String(255))
    default_lat: Mapped[float | None]
    default_lng: Mapped[float | None]
    created_at: Mapped[datetime] = created()
    __table_args__ = (CheckConstraint(one_of("role", "customer", "restaurant", "rider", "admin"), "role"),)


class Restaurant(Base):
    __tablename__ = "restaurants"
    id: Mapped[str] = mapped_column(Uid, ForeignKey("users.id"), primary_key=True)
    name: Mapped[str] = mapped_column(String(120))
    lat: Mapped[float]
    lng: Mapped[float]
    prep_seconds: Mapped[int] = mapped_column(Integer, default=900)
    __table_args__ = (
        CheckConstraint("lat BETWEEN -90 AND 90 AND lng BETWEEN -180 AND 180", "coords"),
        CheckConstraint("prep_seconds > 0", "prep"),
    )


class MenuItem(Base):
    __tablename__ = "menu_items"
    id: Mapped[str] = pk()
    restaurant_id: Mapped[str] = mapped_column(Uid, ForeignKey("restaurants.id"), index=True)
    name: Mapped[str] = mapped_column(String(120))
    price_minor: Mapped[int] = mapped_column(BigInteger)
    available: Mapped[bool] = mapped_column(Boolean, default=True)
    __table_args__ = (CheckConstraint("price_minor > 0", "price"),)


class Rider(Base):
    __tablename__ = "riders"
    id: Mapped[str] = mapped_column(Uid, ForeignKey("users.id"), primary_key=True)
    capacity: Mapped[int] = mapped_column(Integer, default=2)
    # Live reservations + live assignments. Changed only together with capacity_reservations.
    active_load: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    is_available: Mapped[bool] = mapped_column(Boolean, default=True, server_default=text("true"))
    __table_args__ = (
        CheckConstraint("active_load >= 0 AND active_load <= capacity", "load"),
        CheckConstraint("capacity BETWEEN 1 AND 20", "capacity"),
    )


class Order(Base):
    __tablename__ = "orders"
    id: Mapped[str] = pk()
    customer_id: Mapped[str] = mapped_column(Uid, ForeignKey("users.id"))
    restaurant_id: Mapped[str] = mapped_column(Uid, ForeignKey("restaurants.id"))
    rider_id: Mapped[str | None] = mapped_column(Uid, ForeignKey("riders.id"))
    status: Mapped[str] = mapped_column(String(16), default="PLACED")
    total_minor: Mapped[int] = mapped_column(BigInteger)
    currency: Mapped[str] = mapped_column(String(3), default="INR")
    items: Mapped[list[Any]]
    pickup_lat: Mapped[float]
    pickup_lng: Mapped[float]
    drop_lat: Mapped[float]
    drop_lng: Mapped[float]
    zone: Mapped[str] = mapped_column(String(32))
    prep_seconds: Mapped[int]
    promised_at: Mapped[datetime]
    version: Mapped[int] = mapped_column(Integer, default=1)
    created_at: Mapped[datetime] = created()
    paid_at: Mapped[datetime | None]
    accepted_at: Mapped[datetime | None]
    ready_at: Mapped[datetime | None]
    assigned_at: Mapped[datetime | None]
    picked_up_at: Mapped[datetime | None]
    delivered_at: Mapped[datetime | None]
    cancelled_at: Mapped[datetime | None]
    cancel_reason: Mapped[str | None] = mapped_column(String(200))
    # NOT NULL exactly while the order is READY and has neither a live offer nor a rider.
    next_dispatch_at: Mapped[datetime | None]
    dispatch_attempts: Mapped[int] = mapped_column(Integer, default=0)
    dispatch_round: Mapped[int] = mapped_column(Integer, default=0)
    __table_args__ = (
        CheckConstraint(
            one_of("status", "PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"), "status"
        ),
        CheckConstraint("total_minor > 0", "total"),
        CheckConstraint("status IN ('PLACED', 'CANCELLED') OR paid_at IS NOT NULL", "paid"),
        CheckConstraint("status NOT IN ('PICKED_UP', 'DELIVERED') OR rider_id IS NOT NULL", "rider"),
        CheckConstraint("next_dispatch_at IS NULL OR (status = 'READY' AND rider_id IS NULL)", "waiting_is_ready"),
        Index("ix_orders_customer", "customer_id", "created_at"),
        Index("ix_orders_restaurant", "restaurant_id", "created_at"),
        Index(
            "ix_orders_rider_live",
            "rider_id",
            postgresql_where=text("status IN ('READY', 'PICKED_UP') AND rider_id IS NOT NULL"),
        ),
        Index("ix_orders_waiting", "next_dispatch_at", postgresql_where=text("next_dispatch_at IS NOT NULL")),
        Index(
            "ix_orders_waiting_zone",
            "zone",
            "ready_at",
            postgresql_where=text("next_dispatch_at IS NOT NULL"),
        ),
        Index(
            "ix_orders_open",
            "created_at",
            postgresql_where=text("status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP')"),
        ),
    )


class OrderStatusHistory(Base):
    __tablename__ = "order_status_history"
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    order_id: Mapped[str] = mapped_column(Uid, ForeignKey("orders.id"), index=True)
    from_status: Mapped[str | None] = mapped_column(String(16))
    to_status: Mapped[str] = mapped_column(String(16))
    actor_id: Mapped[str | None] = mapped_column(Uid)
    actor_role: Mapped[str] = mapped_column(String(16))
    reason: Mapped[str | None] = mapped_column(String(200))
    created_at: Mapped[datetime] = created()


class DeliveryOffer(Base):
    __tablename__ = "delivery_offers"
    id: Mapped[str] = pk()
    order_id: Mapped[str] = mapped_column(Uid, ForeignKey("orders.id"))
    rider_id: Mapped[str] = mapped_column(Uid, ForeignKey("riders.id"))
    status: Mapped[str] = mapped_column(String(16), default="PENDING")
    dispatch_round: Mapped[int]
    distance_m: Mapped[float] = mapped_column(Float)
    batched_with: Mapped[str | None] = mapped_column(Uid, ForeignKey("orders.id"))
    surge: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = created()
    expires_at: Mapped[datetime]
    resolved_at: Mapped[datetime | None]
    __table_args__ = (
        CheckConstraint(one_of("status", "PENDING", "ACCEPTED", "EXPIRED", "REJECTED", "CANCELLED"), "status"),
        Index("uq_offer_pending_order", "order_id", unique=True, postgresql_where=text("status = 'PENDING'")),
        Index("ix_offers_order", "order_id"),
        Index("ix_offers_rider_pending", "rider_id", postgresql_where=text("status = 'PENDING'")),
        Index("ix_offers_expiry", "expires_at", postgresql_where=text("status = 'PENDING'")),
    )


class CapacityReservation(Base):
    __tablename__ = "capacity_reservations"
    id: Mapped[str] = pk()
    rider_id: Mapped[str] = mapped_column(Uid, ForeignKey("riders.id"))
    order_id: Mapped[str] = mapped_column(Uid, ForeignKey("orders.id"))
    offer_id: Mapped[str] = mapped_column(Uid, ForeignKey("delivery_offers.id"), unique=True)
    state: Mapped[str] = mapped_column(String(16), default="RESERVED")
    created_at: Mapped[datetime] = created()
    released_at: Mapped[datetime | None]
    __table_args__ = (
        CheckConstraint(one_of("state", "RESERVED", "ACTIVE", "RELEASED"), "state"),
        Index(
            "uq_reservation_live_order",
            "order_id",
            unique=True,
            postgresql_where=text("state <> 'RELEASED'"),
        ),
        Index("ix_reservations_rider_live", "rider_id", postgresql_where=text("state <> 'RELEASED'")),
    )


class RiderAssignment(Base):
    __tablename__ = "rider_assignments"
    id: Mapped[str] = pk()
    order_id: Mapped[str] = mapped_column(Uid, ForeignKey("orders.id"))
    rider_id: Mapped[str] = mapped_column(Uid, ForeignKey("riders.id"), index=True)
    offer_id: Mapped[str] = mapped_column(Uid, ForeignKey("delivery_offers.id"), unique=True)
    batch_id: Mapped[str | None] = mapped_column(Uid, index=True)
    state: Mapped[str] = mapped_column(String(16), default="ACTIVE")
    created_at: Mapped[datetime] = created()
    ended_at: Mapped[datetime | None]
    __table_args__ = (
        CheckConstraint(one_of("state", "ACTIVE", "COMPLETED", "CANCELLED"), "state"),
        Index(
            "uq_assignment_active_order",
            "order_id",
            unique=True,
            postgresql_where=text("state IN ('ACTIVE', 'COMPLETED')"),
        ),
    )


class Payment(Base):
    __tablename__ = "payments"
    id: Mapped[str] = pk()
    # One payment record per order: a second successful charge cannot be applied.
    order_id: Mapped[str] = mapped_column(Uid, ForeignKey("orders.id"), unique=True)
    event_id: Mapped[str] = mapped_column(String(200), unique=True)
    amount_minor: Mapped[int] = mapped_column(BigInteger)
    status: Mapped[str] = mapped_column(String(16), default="SUCCEEDED")
    created_at: Mapped[datetime] = created()
    __table_args__ = (CheckConstraint(one_of("status", "SUCCEEDED", "REFUND_DUE"), "status"),)


class PaymentWebhookEvent(Base):
    __tablename__ = "payment_webhook_events"
    event_id: Mapped[str] = mapped_column(String(200), primary_key=True)
    type: Mapped[str] = mapped_column(String(80))
    order_ref: Mapped[str | None] = mapped_column(String(200))
    body_sha256: Mapped[str] = mapped_column(String(64))
    outcome: Mapped[str] = mapped_column(String(40))
    payload: Mapped[dict[str, Any]]
    received_at: Mapped[datetime] = created()


class IdempotencyRecord(Base):
    __tablename__ = "idempotency_records"
    customer_id: Mapped[str] = mapped_column(Uid, ForeignKey("users.id"), primary_key=True)
    key: Mapped[str] = mapped_column(String(200), primary_key=True)
    fingerprint: Mapped[str] = mapped_column(String(64))
    status_code: Mapped[int | None]
    response: Mapped[dict[str, Any] | None]
    created_at: Mapped[datetime] = created()


class OutboxEvent(Base):
    __tablename__ = "outbox"
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    topic: Mapped[str] = mapped_column(String(40))
    payload: Mapped[dict[str, Any]]
    created_at: Mapped[datetime] = created()
    published_at: Mapped[datetime | None]
    __table_args__ = (
        Index("ix_outbox_unpublished", "topic", "id", postgresql_where=text("published_at IS NULL")),
        Index("ix_outbox_published", "published_at"),
    )


class ProcessedMessage(Base):
    __tablename__ = "processed_messages"
    message_id: Mapped[str] = mapped_column(String(80), primary_key=True)
    processed_at: Mapped[datetime] = mapped_column(server_default=func.now(), index=True)


class AuditLog(Base):
    __tablename__ = "audit_logs"
    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    actor_id: Mapped[str | None] = mapped_column(Uid)
    action: Mapped[str] = mapped_column(String(80), index=True)
    subject: Mapped[str | None] = mapped_column(String(200))
    details: Mapped[dict[str, Any]] = mapped_column(default=dict)
    created_at: Mapped[datetime] = created()
