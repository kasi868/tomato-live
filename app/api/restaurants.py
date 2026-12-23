from fastapi import APIRouter, Depends, Query
from sqlalchemy import select

from app.core.exceptions import not_found
from app.core.security import Principal, current_user, require
from app.infrastructure.database import session
from app.models import MenuItem, Restaurant
from app.schemas import Coordinates, MenuItemIn, MenuItemOut, RestaurantOut
from app.services.order_service import money, parse_id, to_minor

router = APIRouter(prefix="/api/restaurants", tags=["restaurants"])


@router.get("", response_model=list[RestaurantOut], dependencies=[Depends(current_user)])
async def restaurants(limit: int = Query(50, ge=1, le=200)):
    async with session() as db:
        rows = await db.scalars(select(Restaurant).order_by(Restaurant.name, Restaurant.id).limit(limit))
        return [RestaurantOut(id=r.id, name=r.name, location=Coordinates(lat=r.lat, lng=r.lng)) for r in rows]


@router.get("/{id}/menu", response_model=list[MenuItemOut], dependencies=[Depends(current_user)])
async def menu(id: str):
    rid = parse_id(id, "restaurant")
    async with session() as db:
        if await db.get(Restaurant, rid) is None:
            raise not_found("restaurant")
        rows = await db.scalars(select(MenuItem).where(MenuItem.restaurant_id == rid, MenuItem.available))
        return [MenuItemOut(id=m.id, name=m.name, price=money(m.price_minor)) for m in rows]


@router.post("/me/menu", status_code=201, response_model=MenuItemOut)
async def add_item(body: MenuItemIn, user: Principal = Depends(require("restaurant"))):
    minor = to_minor(body.price)
    assert minor is not None  # two decimals at most, by validation
    async with session() as db, db.begin():
        item = MenuItem(restaurant_id=user.id, name=body.name, price_minor=minor)
        db.add(item)
        await db.flush()
        return MenuItemOut(id=item.id, name=item.name, price=money(minor))
