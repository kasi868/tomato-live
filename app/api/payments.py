import json
from typing import Annotated
from uuid import uuid4

import httpx
from fastapi import APIRouter, Depends, Header, Request

from app.core.config import get_settings
from app.core.exceptions import AppError, not_found
from app.core.ratelimit import by_ip
from app.core.security import Principal, require
from app.schemas import WebhookAck, WebhookEvent
from app.services import order_service, payment_service

router = APIRouter(prefix="/api/payments", tags=["payments"])


@router.post(
    "/webhook",
    response_model=WebhookAck,
    dependencies=[by_ip("webhook")],
    responses={
        401: {"description": "Missing, forged or stale signature"},
        409: {"description": "Event id reused with another body"},
        422: {"description": "Malformed event or wrong amount"},
    },
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {"application/json": {"schema": WebhookEvent.model_json_schema()}},
        }
    },
)
async def webhook(request: Request, x_signature: Annotated[str | None, Header()] = None):
    """Signature: `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`.

    A valid redelivery of an event already handled returns 200 with status `duplicate`
    and changes nothing."""
    return {"status": await payment_service.handle(await request.body(), x_signature)}


@router.post("/mock/{order_id}/pay", response_model=WebhookAck)
async def mock_pay(order_id: str, user: Annotated[Principal, Depends(require("customer"))]):
    """Mock provider for demos: sends a really signed webhook over HTTP. Needs MOCK_PAYMENTS_ENABLED."""
    s = get_settings()
    if not s.mock_payments_enabled:
        raise not_found("endpoint")
    order = await order_service.load_visible(user, order_id)
    data = {"order_id": order.id, "amount": order_service.money(order.total_minor)}
    event = {"id": f"evt_mock_{uuid4().hex}", "type": "payment.succeeded", "data": data}
    raw = json.dumps(event).encode()
    header = payment_service.signature_header(raw, s.payment_webhook_secret)
    try:
        async with httpx.AsyncClient(timeout=10) as client:
            reply = await client.post(
                s.mock_payments_webhook_url,
                content=raw,
                headers={"X-Signature": header, "Content-Type": "application/json"},
            )
            reply.raise_for_status()
    except httpx.HTTPError as exc:
        raise AppError(502, "MOCK_PROVIDER_FAILED", "The mock provider could not deliver its webhook") from exc
    return reply.json()
