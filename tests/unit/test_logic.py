"""Pure rules: no network."""

import re
from datetime import UTC, datetime, timedelta

import pytest

from app.ai.agent import TOPICS
from app.ai.delay_classifier import Evidence, classify
from app.core.config import Settings
from app.services import batching_service, surge_service
from app.services.dispatch_service import rank
from app.services.eta_service import Job, eta_seconds, leg_seconds, route_etas
from app.services.geo import Point, distance_m, offset
from app.services.order_service import TRANSITIONS, money
from app.services.rider_service import Nearby
from app.services.support_service import topics_by_keyword, write

HERE = Point(17.385, 78.4867)
NOW = datetime(2026, 1, 1, 12, tzinfo=UTC)


def at(north: float, east: float = 0) -> Point:
    return offset(HERE, north, east)


def job(name: str, pickup: Point, drop: Point, status: str = "READY") -> Job:
    return Job(name, status, pickup, drop)


def test_production_defaults_match_the_brief():
    s = Settings.model_fields
    assert s["offer_ttl_seconds"].default == 30
    assert s["rider_offline_seconds"].default == 60
    assert s["webhook_tolerance_seconds"].default == 300
    assert s["eval_enabled"].default is False


def test_transition_table_is_exactly_the_specified_machine():
    legal = {(a, b) for a, targets in TRANSITIONS.items() for b in targets if b != "CANCELLED"}
    assert legal == {
        ("PLACED", "ACCEPTED"),
        ("ACCEPTED", "READY"),
        ("READY", "PICKED_UP"),
        ("PICKED_UP", "DELIVERED"),
    }
    assert "CANCELLED" not in TRANSITIONS["PICKED_UP"]
    assert TRANSITIONS["DELIVERED"] == TRANSITIONS["CANCELLED"] == {}


def test_distance_and_money():
    assert distance_m(HERE, at(1000)) == pytest.approx(1000, rel=0.01)
    assert money(50000) == 500 and isinstance(money(50000), int)
    assert money(12550) == 125.5


# --- ETA --------------------------------------------------------------------
def test_eta_uses_the_legs_that_remain():
    pickup, drop, rider = at(0), at(3000), at(-2000)
    before = eta_seconds(job("a", pickup, drop), 0, rider, [job("a", pickup, drop)])
    carrying = job("a", pickup, drop, "PICKED_UP")
    after = eta_seconds(carrying, 0, pickup, [carrying])
    assert after == round(leg_seconds(pickup, drop))
    assert before == pytest.approx(leg_seconds(rider, pickup) + 90 + after, abs=1)


def test_eta_shrinks_as_the_rider_approaches_and_has_a_floor():
    drop = at(4000)
    etas = [route_etas(at(n), [job("a", at(0), drop, "PICKED_UP")])["a"] for n in (0, 1500, 3000, 3990)]
    assert etas == sorted(etas, reverse=True) and etas[-1] == 60


def test_eta_terminal_and_unknown():
    assert eta_seconds(job("a", at(0), at(1), "DELIVERED"), 0, None, []) == 0
    assert eta_seconds(job("a", at(0), at(1), "CANCELLED"), 0, None, []) is None
    assigned = job("a", at(0), at(1000))
    assert eta_seconds(assigned, 0, None, [assigned]) is None  # rider never reported a position


def test_batched_eta_includes_the_other_stop():
    near, far = job("near", at(0), at(1000), "PICKED_UP"), job("far", at(0), at(3000), "PICKED_UP")
    both = route_etas(at(0), [near, far])
    assert both["near"] < both["far"]
    assert both["far"] > route_etas(at(0), [far])["far"]


# --- batching ---------------------------------------------------------------
def test_batches_same_direction_orders():
    check = batching_service.check(at(-500), job("a", at(0), at(3000)), job("b", at(100), at(3300, 200)))
    assert check.ok and check.detour_m < 1000


@pytest.mark.parametrize(
    ("current", "new", "reason"),
    [
        (job("a", at(0), at(3000), "PICKED_UP"), job("b", at(0), at(3000)), "collected"),
        (job("a", at(0), at(3000)), job("b", at(2500), at(3000)), "restaurants"),
        (job("a", at(0), at(3000)), job("b", at(0), at(-3000)), "directions"),
        (job("a", at(0), at(500)), job("b", at(0), at(8000, 7000)), "ok"),
    ],
)
def test_batching_refusals(current, new, reason):
    check = batching_service.check(at(0), current, new)
    if reason == "ok":  # same bearing, and the short drop comes first: nobody is delayed much
        assert check.ok
    else:
        assert not check.ok and reason in check.reason


# --- ranking and surge ------------------------------------------------------
def near(name: str, p: Point) -> Nearby:
    return Nearby(name, distance_m(p, HERE), p)


CALM = surge_service.compute(1, 10, 0)
BUSY = surge_service.compute(10, 2, 60)


def test_normal_demand_is_plain_nearest():
    riders = [(near("far", at(900)), []), (near("close", at(200)), []), (near("mid", at(500)), [])]
    assert [c.rider_id for c in rank(job("n", HERE, at(3000)), riders, CALM)] == ["close", "mid", "far"]


def test_rider_with_missed_pings_is_offered_last():
    quiet = Nearby("quiet", 100, at(100), silent_seconds=40)
    order = rank(job("n", HERE, at(3000)), [(quiet, []), (near("live", at(900)), [])], CALM)
    assert [c.rider_id for c in order] == ["live", "quiet"]


def test_surge_prefers_a_batchable_rider_but_calm_does_not():
    loaded = (near("loaded", at(700)), [job("a", HERE, at(3000))])
    idle = (near("idle", at(200)), [])
    new = job("n", HERE, at(3100))
    assert rank(new, [loaded, idle], CALM)[0].rider_id == "idle"
    best = rank(new, [loaded, idle], BUSY)[0]
    assert best.rider_id == "loaded" and best.batched_with == "a"


def test_unsuitable_loaded_rider_ranks_by_true_travel():
    loaded = (near("loaded", at(10)), [job("a", HERE, at(-4000), "PICKED_UP")])
    idle = (near("idle", at(2000)), [])
    order = rank(job("n", HERE, at(3000)), [loaded, idle], CALM)
    assert [c.rider_id for c in order] == ["idle", "loaded"] and order[1].batched_with is None


def test_surge_thresholds_and_radius():
    assert not surge_service.compute(2, 0, 600).active  # too few orders to call it demand
    assert not surge_service.compute(10, 10, 0).active
    assert not CALM.active and CALM.radius_m == 5000
    assert BUSY.active and 5000 < BUSY.radius_m <= 10_000
    assert surge_service.compute(100, 1, 0).radius_m == 10_000  # capped
    assert surge_service.compute(6, 3, 240).radius_m > surge_service.compute(6, 3, 0).radius_m


# --- delay reasons ----------------------------------------------------------
def evidence(status: str, **kw) -> Evidence:
    base = {
        "now": NOW,
        "status": status,
        "created_at": NOW - timedelta(hours=1),
        "promised_at": NOW + timedelta(hours=1),
        "prep": timedelta(minutes=15),
        "drive": timedelta(minutes=10),
        "paid_at": NOW - timedelta(minutes=50),
    }
    return Evidence(**(base | kw))


def ago(minutes: float) -> datetime:
    return NOW - timedelta(minutes=minutes)


@pytest.mark.parametrize(
    ("e", "reason"),
    [
        (evidence("PLACED", paid_at=None), "PAYMENT_PENDING"),
        (evidence("PLACED", paid_at=ago(20)), "RESTAURANT_PREPARATION_DELAY"),
        (evidence("ACCEPTED", accepted_at=ago(30)), "RESTAURANT_PREPARATION_DELAY"),
        (evidence("READY", ready_at=ago(3)), "NO_RIDER_AVAILABLE"),
        (evidence("READY", ready_at=ago(3), offers=2, unanswered_offers=2), "OFFER_TIMEOUT"),
        (evidence("READY", ready_at=ago(9), assigned_at=ago(8), rider_silent_seconds=90), "RIDER_OFFLINE"),
        (evidence("READY", ready_at=ago(20), assigned_at=ago(19), rider_silent_seconds=2), "PICKUP_DELAY"),
        (evidence("PICKED_UP", assigned_at=ago(30), picked_up_at=ago(25)), "DELIVERY_DELAY"),
        (evidence("PICKED_UP", assigned_at=ago(5), picked_up_at=ago(2)), None),
        (evidence("ACCEPTED", accepted_at=ago(2)), None),
        (evidence("CANCELLED"), None),
        (evidence("DELIVERED", delivered_at=ago(5)), None),
    ],
)
def test_delay_reason(e, reason):
    assert classify(e).reason == reason


def test_late_without_evidence_is_unknown():
    report = classify(evidence("ACCEPTED", accepted_at=ago(1), paid_at=ago(2), promised_at=ago(30)))
    assert report.is_late and report.reason == "UNKNOWN"


def test_delivered_late_blames_the_slowest_stage():
    e = evidence(
        "DELIVERED",
        promised_at=ago(30),
        paid_at=ago(70),
        ready_at=ago(60),
        assigned_at=ago(35),
        picked_up_at=ago(30),
        delivered_at=ago(20),
    )
    report = classify(e)
    assert report.is_late and report.reason == "NO_RIDER_AVAILABLE" and "25 minutes" in report.evidence[0]


# --- support text -----------------------------------------------------------
def test_support_text_contains_only_recorded_facts():
    """Every combination of topics and statuses: another status, name or number never appears."""
    from itertools import combinations

    names = ("PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED")
    for status in names:
        rider = "Ravi" if status in ("READY", "PICKED_UP", "DELIVERED") else None
        details = {
            "status": status, "rider_name": rider, "payment_status": "SUCCEEDED", "currency": "INR", "total": 731,
        }  # fmt: skip
        history = [{"status": "PICKED_UP", "at": "2026-01-01T05:41:00"}] if status == "PICKED_UP" else []
        delay = {"is_late": False, "reason": None, "evidence": []}
        for size in range(1, len(TOPICS) + 1):
            for topics in combinations(TOPICS, size):
                text = write(list(topics), details, {"eta_minutes": 25}, delay, history)
                assert re.findall(r"\b[A-Z_]{5,}\b", text) == [status]
                assert set(re.findall(r"\d+", text)) <= {"25", "731", "05", "41"}


@pytest.mark.parametrize(
    ("question", "topics"),
    [
        ("Where is my order?", {"status", "eta"}),
        ("why is it late?", {"status", "delay", "eta"}),
        ("Who is delivering my order?", {"status", "rider", "eta"}),
        ("Has my food been picked up?", {"status", "pickup", "eta"}),
        ("What is the estimated delivery time?", {"status", "eta"}),
        ("When will I get my refund?", {"status", "eta", "payment"}),
        ("Write me a poem", {"other"}),
    ],
)
def test_keyword_topics(question, topics):
    assert set(topics_by_keyword(question)) == topics
