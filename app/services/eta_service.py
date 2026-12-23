"""ETA from measured positions only: Haversine distance x road factor / city speed,
plus handover time at each stop. The stage of the order decides which legs remain."""

from dataclasses import dataclass

from app.core.config import get_settings
from app.services.geo import Point, distance_m


@dataclass(frozen=True, slots=True)
class Job:
    order_id: str
    status: str
    pickup: Point
    drop: Point


def leg_seconds(a: Point, b: Point) -> float:
    s = get_settings()
    return max(s.eta_min_leg_seconds, distance_m(a, b) * s.eta_road_factor / s.eta_speed_mps)


def nominal_seconds(pickup: Point, drop: Point, prep: float) -> int:
    """Before a rider is known: cooking + finding a rider + handover + the drive."""
    s = get_settings()
    return round(max(0.0, prep) + s.eta_dispatch_seconds + s.eta_stop_seconds + leg_seconds(pickup, drop))


def route_etas(rider: Point, jobs: list[Job]) -> dict[str, int]:
    """Walk the rider's remaining stops, always the nearest feasible one next (a drop
    is feasible once its order is picked up). With two batched orders each customer's
    ETA therefore includes the other stop when it comes first."""
    s = get_settings()
    collected = {j.order_id for j in jobs if j.status == "PICKED_UP"}
    left = list(jobs)
    here, clock, result = rider, 0.0, {}
    last_pickup: Point | None = None
    while left:
        options = [(distance_m(here, j.drop if j.order_id in collected else j.pickup), j) for j in left]
        _, job = min(options, key=lambda o: o[0])
        if job.order_id in collected:
            clock += leg_seconds(here, job.drop)
            result[job.order_id] = round(clock)
            clock += s.eta_stop_seconds
            here, last_pickup = job.drop, None
            left.remove(job)
        else:
            if last_pickup is None or distance_m(last_pickup, job.pickup) > 30:
                clock += leg_seconds(here, job.pickup) + s.eta_stop_seconds
            collected.add(job.order_id)
            here = last_pickup = job.pickup
    return result


def eta_seconds(job: Job, prep_left: float, rider: Point | None, rider_jobs: list[Job]) -> int | None:
    """None when no honest number exists (cancelled, or the rider's position is unknown)."""
    if job.status == "DELIVERED":
        return 0
    if job.status == "CANCELLED":
        return None
    if not rider_jobs:
        return nominal_seconds(job.pickup, job.drop, prep_left)
    if rider is None:
        return None
    return route_etas(rider, rider_jobs).get(job.order_id)
