from typing import Annotated

from fastapi import APIRouter, Depends

from app.core.ratelimit import by_user
from app.core.security import Principal, current_user
from app.schemas import Answer, Ask
from app.services import support_service

router = APIRouter(prefix="/api/support", tags=["support"])


@router.post("/ask", response_model=Answer, dependencies=[by_user("support")])
async def ask(body: Ask, user: Annotated[Principal, Depends(current_user)]):
    """Answers from live order data only. A model may choose what to answer (`source: llm`);
    the text itself is always written by the server from the database."""
    return await support_service.ask(user, body.question, body.order_id)
