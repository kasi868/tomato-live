import hashlib
import hmac
import json
import logging
import time
from datetime import timedelta

from pydantic import ValidationError
from sqlalchemy.dialects.postgresql import insert

from app.core.config import get_settings
from app.core.exceptions import AppError
from app.core.metrics import WEBHOOKS
from app.infrastructure.database import session
from app.models import Order, Payment, PaymentWebhookEvent
from app.schemas import WebhookData, WebhookEvent
from app.services import order_service
from app.services.dispatch_service import LOCK
from app.services.eta_service import nominal_seconds
from app.services.events import db_now, order_changed
from app.services.geo import Point

log = logging.getLogger(__name__)


def sign(raw: bytes, timestamp: int, secret: str) -> str:
    return hmac.new(secret.encode(), str(timestamp).encode() + b"." + raw, hashlib.sha256).hexdigest()


def signature_header(raw: bytes, secret: str, timestamp: int | None = None) -> str:
    t = int(time.time()) if timestamp is None else timestamp
    return f"t={t},v1={sign(raw, t, secret)}"


def verify(raw: bytes, header: str | None) -> None:
    """Check the HMAC over the exact bytes received, then freshness."""
    s = get_settings()
    parts = [p.strip().partition("=") for p in (header or "").split(",")]
    stamps = [v for k, _, v in parts if k == "t"]
    signatures = [v for k, _, v in parts if k == "v1"]
    if len(stamps) != 1 or not signatures or not (stamps[0].isascii() and stamps[0].isdigit()):
        raise AppError(401, "INVALID_SIGNATURE", "X-Signature must be t=<unix seconds>,v1=<hex hmac>")
    # Sign the timestamp text as received, so a re-encoded number cannot pass.
    expected = hmac.new(s.payment_webhook_secret.encode(), stamps[0].encode() + b"." + raw, hashlib.sha256).hexdigest()
    if not any(hmac.compare_digest(expected.encode(), v.encode()) for v in signatures):
        raise AppError(401, "INVALID_SIGNATURE", "Signature does not match")
    if len(stamps[0]) > 12 or abs(time.time() - int(stamps[0])) > s.webhook_tolerance_seconds:
        raise AppError(401, "STALE_SIGNATURE", "Signature timestamp is outside the allowed window")


def _refuse(token: str):
    raise ValueError(f"{token} is not valid JSON")


async def handle(raw: bytes, header: str | None) -> str:
    try:
        verify(raw, header)
        result = await _process(raw)
    except AppError as exc:
        WEBHOOKS.labels(exc.code.lower()).inc()
        log.warning("payment webhook rejected", extra={"code": exc.code})
        raise
    WEBHOOKS.labels(result).inc()
    return result


async def _process(raw: bytes) -> str:
    try:
        if b"\\u0000" in raw:  # JSONB cannot hold NUL
            raise ValueError("NUL in payload")
        # Amounts stay exact text, never a binary float; NaN and Infinity are refused.
        payload = json.loads(raw, parse_float=str, parse_constant=_refuse)
        event = WebhookEvent.model_validate(payload)
        data = WebhookData.model_validate(event.data) if event.type == "payment.succeeded" else None
    except (ValueError, ValidationError, RecursionError) as exc:
        raise AppError(422, "INVALID_EVENT", "Webhook body is not a valid payment event") from exc

    digest = hashlib.sha256(raw).hexdigest()
    failure: AppError | None = None
    async with session() as db, db.begin():
        # The event id is the primary key: of any number of concurrent deliveries exactly one
        # gets past this insert; the rest wait for it to commit and see the duplicate.
        first = await db.execute(
            insert(PaymentWebhookEvent)
            .values(
                event_id=event.id,
                type=event.type,
                order_ref=str(event.data.get("order_id"))[:200],
                body_sha256=digest,
                outcome="processed",
                payload=payload,
            )
            .on_conflict_do_nothing()
            .returning(PaymentWebhookEvent.event_id)
        )
        stored = await db.get_one(PaymentWebhookEvent, event.id)
        if first.first() is None:
            if stored.payload != payload:  # compare content: a provider may re-serialise on retry
                raise AppError(409, "EVENT_ID_REUSED", "This event id was already used with another body")
            if stored.outcome.startswith("rejected:"):
                raise AppError(422, stored.outcome.removeprefix("rejected:"), "This event was rejected before")
            return "duplicate"
        if data is None:
            stored.outcome = "ignored"
            return "ignored"

        order_id = order_service.parse_id(data.order_id, "order")  # unknown order: 404, nothing stored,
        order = await db.get(Order, order_id, with_for_update=LOCK)  # so the provider may retry later
        if order is None:
            raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
        amount = order_service.to_minor(data.amount)
        if amount != order.total_minor:
            stored.outcome = "rejected:AMOUNT_MISMATCH"
            failure = AppError(
                422,
                "AMOUNT_MISMATCH",
                "Amount does not equal the order total",
                {"expected": order_service.money(order.total_minor), "received": str(data.amount)},
            )
        elif order.paid_at is not None:
            stored.outcome = "already_paid"  # audited: a second charge the provider must refund
        else:
            now = await db_now(db)
            order.paid_at = now
            pickup, drop = Point(order.pickup_lat, order.pickup_lng), Point(order.drop_lat, order.drop_lng)
            order.promised_at = now + timedelta(seconds=nominal_seconds(pickup, drop, order.prep_seconds))
            late = order.status == "CANCELLED"
            stored.outcome = "refund_due" if late else "processed"
            db.add(
                Payment(
                    order_id=order.id,
                    event_id=event.id,
                    amount_minor=order.total_minor,
                    status="REFUND_DUE" if late else "SUCCEEDED",
                )
            )
            order_changed(db, order, "payment")
            if get_settings().auto_accept_on_payment and not late:
                await order_service.apply(db, order, "ACCEPTED", None, "system", "auto-accept")
        outcome = stored.outcome
    if failure:  # raised after commit so that the rejection stays in the audit trail
        raise failure
    return outcome
