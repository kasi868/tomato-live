"""Surge = waiting READY orders in a zone / free rider slots within the normal radius.

Below the thresholds dispatch is plain nearest-rider. Under surge it
  1. serves the longest-waiting order of the zone first,
  2. widens the radius with the ratio and the wait, up to SURGE_MAX_RADIUS_M,
  3. prefers a rider who can batch (a fixed bonus in metres).
Capacity rules and the price the customer agreed to are never touched."""

from dataclasses import dataclass

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.metrics import SURGE_RATIO
from app.models import Order


@dataclass(frozen=True, slots=True)
class Surge:
    active: bool
    demand: int
    supply: int
    ratio: float
    radius_m: float


def compute(demand: int, supply: int, waited_seconds: float) -> Surge:
    s = get_settings()
    ratio = demand / max(1, supply)
    active = demand >= s.surge_min_orders and ratio >= s.surge_ratio
    radius = s.dispatch_radius_m
    if active:
        # +25% per ratio point over the threshold and +25% per minute already waited.
        growth = 1 + 0.25 * (ratio - s.surge_ratio) + 0.25 * waited_seconds / 60
        radius = min(s.surge_max_radius_m, radius * max(1.25, growth))
    return Surge(active, demand, supply, round(ratio, 2), radius)


async def assess(db: AsyncSession, zone: str, supply: int, waited_seconds: float) -> Surge:
    waiting = select(func.count()).where(Order.zone == zone, Order.next_dispatch_at.is_not(None))
    surge = compute((await db.execute(waiting)).scalar_one(), supply, waited_seconds)
    SURGE_RATIO.labels(zone).set(surge.ratio)
    return surge


async def longest_waiting(db: AsyncSession, zone: str) -> str | None:
    oldest = (
        select(Order.id)
        .where(Order.zone == zone, Order.next_dispatch_at.is_not(None))
        .order_by(Order.ready_at)
        .limit(1)
    )
    return (await db.execute(oldest)).scalar_one_or_none()
