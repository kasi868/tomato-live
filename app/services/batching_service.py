"""Decides whether a new order fits the route a rider already has."""

from dataclasses import dataclass

from app.core.config import get_settings
from app.services.eta_service import Job
from app.services.geo import Point, bearing_deg, distance_m, path_m


@dataclass(frozen=True, slots=True)
class BatchCheck:
    ok: bool
    reason: str
    detour_m: float = 0.0


def check(rider: Point, current: Job, new: Job) -> BatchCheck:
    s = get_settings()
    if current.status != "READY":
        return BatchCheck(False, "food already collected")
    if distance_m(current.pickup, new.pickup) > s.batch_pickup_radius_m:
        return BatchCheck(False, "restaurants too far apart")
    turn = abs(bearing_deg(current.pickup, current.drop) - bearing_deg(new.pickup, new.drop))
    turn = min(turn, 360 - turn)
    if distance_m(current.drop, new.drop) > s.batch_drop_radius_m and turn > s.batch_max_angle_deg:
        return BatchCheck(False, "drops in different directions")

    # Best shared route, then how much later each customer is served than alone.
    routes = [
        (rider, p1, p2, *drops)
        for p1, p2 in ((current.pickup, new.pickup), (new.pickup, current.pickup))
        for drops in ((current.drop, new.drop), (new.drop, current.drop))
    ]
    best = min(routes, key=lambda r: path_m(*r))
    detour = 0.0
    for job in (current, new):
        stop = 3 if best[3] == job.drop else 4
        detour = max(detour, path_m(*best[: stop + 1]) - path_m(rider, job.pickup, job.drop))
    if detour > s.batch_max_detour_m:
        return BatchCheck(False, "detour too long", detour)
    return BatchCheck(True, "compatible", detour)


def distance_after_current(rider: Point, jobs: list[Job], pickup: Point) -> float:
    """Metres until a loaded rider reaches `pickup` if they finish current work first."""
    here, total = rider, 0.0
    for job in jobs:
        stops = (job.drop,) if job.status == "PICKED_UP" else (job.pickup, job.drop)
        total += path_m(here, *stops)
        here = job.drop
    return total + distance_m(here, pickup)
