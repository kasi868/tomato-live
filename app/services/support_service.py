import asyncio
import logging
import re
from typing import Any

import httpx
from sqlalchemy import select

from app.ai import agent
from app.ai.tools import Toolbox
from app.core.config import get_settings
from app.core.exceptions import AppError
from app.core.metrics import SUPPORT
from app.core.security import Principal
from app.infrastructure.database import session
from app.models import Order

log = logging.getLogger(__name__)
_UUID = re.compile(r"\b[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\b", re.I)

STATUS_TEXT = {
    "PLACED": "has been PLACED and is waiting for the restaurant to accept it",
    "ACCEPTED": "is ACCEPTED: the restaurant is preparing it",
    "READY": "is READY at the restaurant",
    "PICKED_UP": "is PICKED_UP: the rider has your food and is on the way",
    "DELIVERED": "is DELIVERED",
    "CANCELLED": "is CANCELLED",
}
REASON_TEXT = {
    "RESTAURANT_PREPARATION_DELAY": "The restaurant is taking longer than planned",
    "NO_RIDER_AVAILABLE": "No rider nearby was free to take it",
    "OFFER_TIMEOUT": "Riders we offered it to did not accept in time",
    "RIDER_OFFLINE": "We have lost contact with the rider's phone",
    "PICKUP_DELAY": "The rider is taking longer than planned to collect the food",
    "DELIVERY_DELAY": "The drive to you is taking longer than planned",
    "PAYMENT_PENDING": "We have not received a successful payment yet",
    "UNKNOWN": "Our records do not show why",
}

PAYMENT_TEXT = {
    "PENDING": "Payment of {} {} has not been received.",
    "SUCCEEDED": "Your payment of {} {} was received.",
    "REFUND_DUE": "Your payment of {} {} is marked for refund.",
}


async def ask(user: Principal, question: str, order_id: str | None) -> dict[str, Any]:
    mentioned = _UUID.search(question)
    order_id = order_id or (mentioned.group() if mentioned else None) or await _latest(user)
    if order_id is None:
        return {
            "answer": "I could not find any order on your account.",
            "order_id": None,
            "status": None,
            "eta_seconds": None,
            "is_late": None,
            "delay_reason": None,
            "topics": [],
            "source": "deterministic_fallback",
            "tools_used": [],
        }
    # The structured fields and the fallback text come from the same tools the model gets.
    lookup = Toolbox(user)
    details = await lookup.get_order_details(order_id)  # raises 403/404 before any model is involved
    eta = await lookup.get_order_eta(order_id)
    delay = await lookup.classify_delay_reason(order_id)
    history = (await lookup.get_order_status_history(order_id))["history"]

    source, used = "deterministic_fallback", lookup.used
    topics = topics_by_keyword(question)
    if get_settings().llm_api_key:
        tools = Toolbox(user)
        try:
            async with asyncio.timeout(get_settings().llm_timeout_seconds):
                topics = await agent.choose_topics(question, details["id"], tools)
            source, used = "llm", tools.used
        except (
            agent.Unusable,
            httpx.HTTPError,
            TimeoutError,
            KeyError,
            IndexError,
            TypeError,
            ValueError,
            AttributeError,
        ) as exc:
            log.warning("model not usable, keyword rules instead", extra={"error": repr(exc)[:200]})
    SUPPORT.labels(source).inc()
    return {
        "answer": write(topics, details, eta, delay, history),
        "topics": topics,
        "order_id": details["id"],
        "status": details["status"],
        "eta_seconds": eta["eta_seconds"],
        "is_late": delay["is_late"],
        "delay_reason": delay["reason"],
        "source": source,
        "tools_used": list(dict.fromkeys(used)),
    }


async def _latest(user: Principal) -> str | None:
    if user.role != "customer":
        raise AppError(422, "ORDER_ID_REQUIRED", "Send order_id")
    latest = select(Order.id).where(Order.customer_id == user.id).order_by(Order.created_at.desc()).limit(1)
    async with session() as db:
        return (await db.execute(latest)).scalar_one_or_none()


KEYWORDS = {
    "eta": r"\bwhen\b|how long|\beta\b|arriv|\btime\b|minutes",
    "rider": r"\bwho\b|\brider\b|\bdriver\b|delivering",
    "pickup": r"pick(ed)?[ -]?up|collect",
    "delay": r"\bwhy\b|\blate\b|delay|\bslow|taking|so long",
    "payment": r"\bpa(y|id|yment)\b|refund|charge|money",
    "status": r"where|status|order|food|deliver",
}


def topics_by_keyword(question: str) -> list[str]:
    q = question.lower()
    found = [topic for topic, pattern in KEYWORDS.items() if re.search(pattern, q)]
    if not found:
        return ["other"]
    # "Where is it?" is also a question about when; saying so costs one sentence.
    return ["status", *(t for t in found if t != "status"), *([] if "eta" in found else ["eta"])]


def write(topics: list[str], details: dict, eta: dict, delay: dict, history: list[dict]) -> str:
    """The only place where customer-facing text is made. Every value comes from a lookup, and the
    current status always comes first, whatever was asked."""
    status, rider, reason = details["status"], details["rider_name"], delay["reason"]
    is_open = status not in ("DELIVERED", "CANCELLED")
    if status == "READY":
        now = f"is READY and {rider} is collecting it" if rider else "is READY and we are finding a rider"
    else:
        now = STATUS_TEXT[status]
    said = [f"Your order {now}."]
    if "rider" in topics:
        said.append(f"Your rider is {rider}." if rider else "No rider is assigned yet.")
    if "pickup" in topics:
        at = next((h["at"][11:16] for h in history if h["status"] == "PICKED_UP"), None)
        said.append(f"The food was picked up at {at} UTC." if at else "The food has not been picked up yet.")
    if "eta" in topics and is_open:
        minutes = eta["eta_minutes"]
        said.append(
            f"Estimated time to delivery: about {minutes} min."
            if minutes
            else "I cannot give a reliable arrival time right now."
        )
    if "delay" in topics and status != "CANCELLED":
        late, done = delay["is_late"], status == "DELIVERED"
        if done:
            said.append("It arrived later than promised." if late else "It arrived within the promised time.")
        else:
            said.append("It is running later than promised." if late else "It is not past its promised time.")
    if reason and ("delay" in topics or delay["is_late"] or reason == "PAYMENT_PENDING"):
        said.append(f"{REASON_TEXT[reason]} ({'; '.join(delay['evidence'])}).")
    if "payment" in topics and reason != "PAYMENT_PENDING":
        said.append(PAYMENT_TEXT[details["payment_status"]].format(details["currency"], details["total"]))
    if "other" in topics:
        said.append("I can help with this order's status, rider, timing and payment only.")
    return " ".join(said)
