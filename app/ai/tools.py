"""Read-only tools the support model may call. The user is fixed by the server, and every
call re-checks access, so no prompt can reach another customer's order."""

from typing import Any

from app.ai import delay_classifier
from app.core.exceptions import AppError
from app.core.security import Principal
from app.infrastructure.database import session
from app.models import User
from app.services import order_service

DESCRIPTIONS = {
    "get_order_details": "Current status, payment status, total, items and rider of an order.",
    "get_order_status_history": "Every status the order has had, with times.",
    "get_rider_location": "Last known position of the assigned rider and whether they are online.",
    "get_order_eta": "Estimated seconds until delivery, from live positions.",
    "classify_delay_reason": "Whether the order is late and the recorded reason, with evidence.",
}

SPECS = [
    {
        "type": "function",
        "function": {
            "name": name,
            "description": text,
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
                "required": ["order_id"],
                "additionalProperties": False,
            },
        },
    }
    for name, text in DESCRIPTIONS.items()
]


class Toolbox:
    def __init__(self, user: Principal):
        self.user = user
        self.used: list[str] = []

    async def call(self, name: str, order_id: str) -> dict[str, Any]:
        """For the model: failures come back as data, unknown tools are refused."""
        if name not in DESCRIPTIONS:
            return {"error": "unknown tool"}
        try:
            return await getattr(self, name)(order_id)
        except AppError as exc:
            return {"error": exc.message}

    async def _order(self, tool: str, order_id: str):
        order = await order_service.load_visible(self.user, order_id)
        self.used.append(tool)
        return order

    async def get_order_details(self, order_id: str) -> dict[str, Any]:
        order = await self._order("get_order_details", order_id)
        rider = None
        if order.rider_id:
            async with session() as db:
                rider = (await db.get_one(User, order.rider_id)).name
        data = order_service.present(order)
        keep = ("id", "status", "payment_status", "total", "currency", "items", "created_at", "promised_at")
        return {k: data[k] for k in keep} | {"rider_name": rider}

    async def get_order_status_history(self, order_id: str) -> dict[str, Any]:
        order = await self._order("get_order_status_history", order_id)
        history = (await order_service.detail(order))["history"]
        return {"history": [{"status": h["status"], "at": h["at"].isoformat()} for h in history]}

    async def get_rider_location(self, order_id: str) -> dict[str, Any]:
        order = await self._order("get_rider_location", order_id)
        loc = (await order_service.detail(order))["rider_location"]
        if loc is None:
            return {"available": False}
        return {"available": True, **loc, "last_seen": loc["last_seen"].isoformat()}

    async def get_order_eta(self, order_id: str) -> dict[str, Any]:
        order = await self._order("get_order_eta", order_id)
        eta = (await order_service.detail(order))["eta_seconds"]
        return {"eta_seconds": eta, "eta_minutes": None if eta is None else max(1, round(eta / 60))}

    async def classify_delay_reason(self, order_id: str) -> dict[str, Any]:
        order = await self._order("classify_delay_reason", order_id)
        async with session() as db:
            return delay_classifier.classify(await delay_classifier.gather(db, order)).dict()
