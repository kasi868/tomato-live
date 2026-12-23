"""Test hook. The router is mounted only when EVAL_ENABLED=true."""

import math
import random
from uuid import uuid4

from fastapi import APIRouter
from sqlalchemy import insert

from app.core.config import get_settings
from app.core.ratelimit import by_ip
from app.core.security import create_token
from app.infrastructure.database import session
from app.models import MenuItem, Restaurant, Rider, User
from app.schemas import EvalRequest, EvalResponse
from app.services import rider_service
from app.services.geo import Point, offset

router = APIRouter(prefix="/api/eval", tags=["evaluation"])
MENU = [("Paneer Biryani", 25000), ("Masala Dosa", 12000), ("Gulab Jamun", 8000)]


def scatter(center: Point, radius_m: float) -> Point:
    angle, r = random.uniform(0, 2 * math.pi), radius_m * math.sqrt(random.random())
    return offset(center, r * math.cos(angle), r * math.sin(angle))


@router.post("/actors", response_model=EvalResponse, dependencies=[by_ip("eval")])
async def actors(body: EvalRequest):
    """Real, persisted actors around `near`: riders within 1.5 km and online, restaurants within
    100 m with a small menu, customers with a saved address within 3 km."""
    near = Point(body.near.lat, body.near.lng)
    riders = {str(uuid4()): scatter(near, 1500) for _ in range(body.riders)}
    restaurants = {str(uuid4()): scatter(near, 100) for _ in range(body.restaurants)}
    customers = {str(uuid4()): scatter(near, 3000) for _ in range(body.customers)}
    users = [
        {"id": uid, "role": role, "name": f"Eval {role} {n}", "default_lat": p.lat, "default_lng": p.lng}
        for role, group in (("rider", riders), ("restaurant", restaurants), ("customer", customers))
        for n, (uid, p) in enumerate(group.items(), 1)
    ]
    prep = get_settings().default_prep_seconds
    async with session() as db, db.begin():
        if users:
            await db.execute(insert(User), users)
        if riders:
            await db.execute(insert(Rider), [{"id": r, "capacity": body.rider_capacity} for r in riders])
        if restaurants:
            await db.execute(
                insert(Restaurant),
                [
                    {
                        "id": r,
                        "name": f"Eval restaurant {n}",
                        "lat": p.lat,
                        "lng": p.lng,
                        "prep_seconds": prep,
                    }
                    for n, (r, p) in enumerate(restaurants.items(), 1)
                ],
            )
            menu = [
                {"restaurant_id": r, "name": name, "price_minor": price} for r in restaurants for name, price in MENU
            ]
            await db.execute(insert(MenuItem), menu)
    await rider_service.bring_online(riders)
    return {
        "riders": [{"id": r, "token": create_token(r, "rider"), "capacity": body.rider_capacity} for r in riders],
        "restaurants": [{"id": r, "token": create_token(r, "restaurant")} for r in restaurants],
        "customers": [{"id": c, "token": create_token(c, "customer")} for c in customers],
    }
