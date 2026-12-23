from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator, model_validator

# Redis GEO uses Web Mercator, which stops short of the poles.
LAT = Field(ge=-85.05, le=85.05, examples=[17.385], validation_alias=AliasChoices("lat", "latitude"))
LNG = Field(ge=-180, le=180, examples=[78.4867], validation_alias=AliasChoices("lng", "lon", "longitude"))
Topic = Literal["status", "eta", "rider", "pickup", "delay", "payment", "other"]
Status = Literal["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]


def _has_nul(value: Any) -> bool:
    if isinstance(value, str):
        return "\0" in value
    if isinstance(value, dict):
        return any(_has_nul(v) for v in value.values())
    return isinstance(value, list) and any(_has_nul(v) for v in value)


class Body(BaseModel):
    """Base of every request body. PostgreSQL text cannot hold NUL, so refuse it here."""

    @model_validator(mode="before")
    @classmethod
    def no_nul(cls, data: Any) -> Any:
        if _has_nul(data):
            raise ValueError("text must not contain NUL characters")
        return data


class Coordinates(Body):
    model_config = ConfigDict(allow_inf_nan=False)
    lat: float = LAT
    lng: float = LNG


# --- auth -------------------------------------------------------------------
class Register(Body):
    role: Literal["customer", "restaurant", "rider"]
    name: str = Field(min_length=1, max_length=120, examples=["Asha"])
    email: str = Field(max_length=254, pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$", examples=["asha@example.com"])
    password: str = Field(min_length=8, max_length=128, examples=["correct-horse"])
    location: Coordinates | None = Field(
        None, description="Restaurant position (required) or a customer's saved address"
    )
    capacity: int = Field(2, ge=1, le=20, description="Riders only: orders carried at once")
    prep_minutes: int = Field(15, ge=1, le=180, description="Restaurants only: typical cooking time")

    @field_validator("email")
    @classmethod
    def lower(cls, v: str) -> str:
        return v.lower()


class Login(Body):
    email: str = Field(max_length=254)
    password: str = Field(max_length=128)


class Token(BaseModel):
    id: str
    role: str
    token: str
    token_type: str = "bearer"  # noqa: S105
    expires_in: int


# --- restaurants ------------------------------------------------------------
class MenuItemIn(Body):
    name: str = Field(min_length=1, max_length=120, examples=["Paneer Biryani"])
    price: Decimal = Field(gt=0, le=100_000, decimal_places=2, examples=[250])


class MenuItemOut(BaseModel):
    id: str
    name: str
    price: float


class RestaurantOut(BaseModel):
    id: str
    name: str
    location: Coordinates


# --- orders -----------------------------------------------------------------
class OrderItemIn(Body):
    """Identify the dish by `menu_item_id` or by its menu `name`. Menu prices always win;
    `price` is used only for off-menu items, which are accepted only when EVAL_ENABLED=true
    (100 each if no price is sent)."""

    model_config = ConfigDict(coerce_numbers_to_str=True)
    menu_item_id: str | None = Field(None, validation_alias=AliasChoices("menu_item_id", "item_id", "id"))
    name: str | None = Field(None, max_length=120, examples=["Paneer Biryani"])
    quantity: int = Field(1, ge=1, le=50, validation_alias=AliasChoices("quantity", "qty"))
    price: Decimal | None = Field(
        None,
        gt=0,
        le=100_000,
        decimal_places=2,
        examples=[250],
        validation_alias=AliasChoices("price", "unit_price"),
    )


class OrderCreate(Body):
    restaurant_id: str
    items: list[OrderItemIn] = Field(min_length=1, max_length=50)
    drop: Coordinates | None = Field(
        None,
        description="Delivery point; defaults to the customer's saved address. "
        "Also accepted as dropoff, delivery_location or location.",
        validation_alias=AliasChoices("drop", "dropoff", "drop_location", "delivery_location", "delivery", "location"),
    )


class StatusUpdate(Body):
    status: Status
    reason: str | None = Field(None, max_length=200)

    @field_validator("status", mode="before")
    @classmethod
    def upper(cls, v: Any) -> Any:
        return v.upper() if isinstance(v, str) else v


class HistoryEntry(BaseModel):
    status: Status
    at: datetime
    by: str


class OrderOut(BaseModel):
    id: str
    status: Status
    total: int | float = Field(examples=[500])
    currency: str
    payment_status: Literal["PENDING", "SUCCEEDED", "REFUND_DUE"]
    customer_id: str
    restaurant_id: str
    rider_id: str | None
    items: list[dict[str, Any]]
    pickup: Coordinates
    drop: Coordinates
    created_at: datetime
    promised_at: datetime


class OrderDetail(OrderOut):
    eta_seconds: int | None = Field(description="Null when cancelled or the rider's position is unknown")
    rider_location: dict[str, Any] | None
    history: list[HistoryEntry]


class OrderList(BaseModel):
    orders: list[OrderOut]


# --- riders -----------------------------------------------------------------
class LocationPing(Coordinates):
    timestamp: datetime | None = Field(
        None,
        description="Optional device time (ISO-8601 or unix). Only used to drop out-of-order pings; "
        "online/offline always uses server time.",
        validation_alias=AliasChoices("timestamp", "ts", "recorded_at"),
    )

    @field_validator("timestamp")
    @classmethod
    def sensible_time(cls, v: datetime | None) -> datetime | None:
        if v is None:
            return None
        if v.year < 2000:
            raise ValueError("timestamp is too old")
        return v if v.tzinfo else v.replace(tzinfo=UTC)  # no zone given: UTC, never the server's zone

    heading: float | None = Field(None, ge=0, le=360)
    speed: float | None = Field(None, ge=0, le=100, description="Metres per second")


class LocationAck(BaseModel):
    rider_id: str
    accepted: bool = Field(description="False when an out-of-order ping was ignored")
    online: bool
    recorded_at: datetime


class Availability(Body):
    available: bool


class OfferOut(BaseModel):
    offer_id: str
    order_id: str


class Offers(BaseModel):
    offers: list[OfferOut]


class AcceptOut(BaseModel):
    offer_id: str
    order_id: str
    rider_id: str
    assignment_id: str
    status: Literal["ACCEPTED"] = "ACCEPTED"
    batch_id: str | None = Field(description="Shared by orders delivered on one route")


class RejectOut(BaseModel):
    offer_id: str
    status: Literal["REJECTED"] = "REJECTED"


# --- payments ---------------------------------------------------------------
class WebhookData(Body):
    order_id: str
    amount: Decimal = Field(ge=-(10**12), le=10**12, allow_inf_nan=False)


class WebhookEvent(Body):
    id: str = Field(min_length=1, max_length=200)
    type: str = Field(min_length=1, max_length=80)
    data: dict[str, Any]


class WebhookAck(BaseModel):
    received: bool = True
    status: Literal["processed", "duplicate", "already_paid", "refund_due", "ignored"]


# --- support ----------------------------------------------------------------
class Ask(Body):
    question: str = Field(
        min_length=1,
        max_length=1000,
        examples=["Where is my order?"],
        validation_alias=AliasChoices("question", "message", "query", "text"),
    )
    order_id: str | None = Field(None, description="Defaults to your most recent order")


class Answer(BaseModel):
    answer: str = Field(description="Always written by the server from order data")
    topics: list[Topic]
    order_id: str | None
    status: Status | None
    eta_seconds: int | None
    is_late: bool | None
    delay_reason: str | None
    source: Literal["llm", "deterministic_fallback"] = Field(
        description="Who interpreted the question: a model through tool calls, or keyword rules"
    )
    tools_used: list[str]


# --- evaluation -------------------------------------------------------------
class EvalRequest(Body):
    riders: int = Field(0, ge=0, le=2000)
    restaurants: int = Field(0, ge=0, le=500)
    customers: int = Field(0, ge=0, le=5000)
    near: Coordinates = Coordinates(lat=17.385, lng=78.4867)
    rider_capacity: int = Field(2, ge=1, le=20)


class EvalRider(BaseModel):
    id: str
    token: str
    capacity: int


class EvalActor(BaseModel):
    id: str
    token: str


class EvalResponse(BaseModel):
    riders: list[EvalRider]
    restaurants: list[EvalActor]
    customers: list[EvalActor]
