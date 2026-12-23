import math
from itertools import pairwise
from typing import NamedTuple


class Point(NamedTuple):
    lat: float
    lng: float


def distance_m(a: Point, b: Point) -> float:
    """Haversine distance in metres."""
    p1, p2 = math.radians(a.lat), math.radians(b.lat)
    dp, dl = p2 - p1, math.radians(b.lng - a.lng)
    h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6_371_000 * math.asin(min(1.0, math.sqrt(h)))


def bearing_deg(a: Point, b: Point) -> float:
    p1, p2, dl = math.radians(a.lat), math.radians(b.lat), math.radians(b.lng - a.lng)
    y = math.sin(dl) * math.cos(p2)
    x = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return math.degrees(math.atan2(y, x)) % 360


def path_m(*points: Point) -> float:
    return sum(distance_m(a, b) for a, b in pairwise(points))


def offset(origin: Point, north_m: float, east_m: float) -> Point:
    lat = origin.lat + north_m / 111_320
    lng = origin.lng + east_m / (111_320 * math.cos(math.radians(origin.lat)))
    return Point(round(lat, 6), round(lng, 6))


def zone_of(p: Point, cell: float) -> str:
    return f"{math.floor(p.lat / cell)}:{math.floor(p.lng / cell)}"
