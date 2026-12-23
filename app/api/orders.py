from typing import Annotated

from fastapi import APIRouter, Depends, Header, Query
from fastapi.responses import JSONResponse

from app.core.exceptions import AppError
from app.core.ratelimit import by_user
from app.core.security import Principal, current_user, require
from app.schemas import OrderCreate, OrderDetail, OrderList, OrderOut, Status, StatusUpdate
from app.services import order_service

router = APIRouter(prefix="/api/orders", tags=["orders"])


@router.post(
    "",
    status_code=201,
    response_model=OrderOut,
    dependencies=[by_user("orders")],
    responses={409: {"description": "Same Idempotency-Key with a different body"}},
)
async def create_order(
    body: OrderCreate,
    user: Annotated[Principal, Depends(require("customer"))],
    idempotency_key: Annotated[
        str | None, Header(description="Required, 1-200 characters. A retry replays the first response.")
    ] = None,
):
    """Place an order. It stays PLACED until paid; the restaurant can accept it only then."""
    key = (idempotency_key or "").strip()
    if not 1 <= len(key) <= 200:
        raise AppError(400, "IDEMPOTENCY_KEY_REQUIRED", "Send an Idempotency-Key header (1-200 characters)")
    result = await order_service.create(user.id, key, body)
    headers = {"Idempotent-Replayed": "true"} if result.replayed else {}
    return JSONResponse(result.body, result.status_code, headers=headers)


@router.get("", response_model=OrderList)
async def list_orders(
    user: Annotated[Principal, Depends(current_user)],
    status: Status | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
):
    """Your orders, newest first (admins see all)."""
    return {"orders": await order_service.list_for(user, status, limit)}


@router.get("/{id}", response_model=OrderDetail)
async def get_order(id: str, user: Annotated[Principal, Depends(current_user)]):
    return await order_service.detail(await order_service.load_visible(user, id))


@router.post(
    "/{id}/status",
    response_model=OrderOut,
    responses={409: {"description": "Illegal transition, unpaid order or cancellation not allowed"}},
)
async def set_status(id: str, body: StatusUpdate, user: Annotated[Principal, Depends(current_user)]):
    """PLACED → ACCEPTED → READY (restaurant) → PICKED_UP → DELIVERED (assigned rider).

    CANCELLED: customer while PLACED; restaurant or admin until pickup; nobody afterwards."""
    return await order_service.change_status(user, id, body.status, body.reason)
