import asyncio
import time
import uuid

from tests.harness import auth


async def place(w, *offsets):
    for rider, dlat in zip(w.riders, offsets, strict=True):
        assert (await w.ping(rider, w.at[0] + dlat, w.at[1])).status_code == 200


async def test_ping_validation_and_postgres_is_not_touched(world, sql):
    w = await world()
    rider = w.riders[0]
    assert (await w.ping(rider, 95, 0)).status_code == 422
    assert (await w.ping(rider, 10, 181)).status_code == 422
    query = "SELECT xmin::text, ctid::text FROM riders WHERE id = :r"  # changes on any write to the row
    before = await sql(query, r=rider["id"])
    for _ in range(10):
        assert (await w.ping(rider, *w.at)).json()["accepted"]
    assert await sql(query, r=rider["id"]) == before


async def test_out_of_order_ping_is_ignored(world, redis_direct):
    w = await world()
    rider, now = w.riders[0], time.time()
    assert (await w.ping(rider, w.at[0], w.at[1], timestamp=now + 0.5)).json()["accepted"]
    late = await w.ping(rider, w.at[0] + 1, w.at[1], timestamp=now - 10)
    assert late.json()["accepted"] is False
    assert float(await redis_direct.hget(f"rider:{rider['id']}:loc", "lat")) == w.at[0]


async def test_nearest_rider_first_then_next_after_timeout(world):
    w = await world(riders=3)
    await place(w, 0.02, 0.001, 0.008)
    order = await w.ready()
    first, offer = await w.find_offer(order)
    assert first == w.riders[1]
    second, _ = await w.find_offer(order, riders=[w.riders[2]], timeout=8)  # 3 s in this suite
    assert second == w.riders[2]
    late = await w.accept(first, offer)
    assert late.status_code == 409 and late.json()["error"]["code"] == "OFFER_EXPIRED"
    assert (await w.get(order))["rider_id"] is None


async def test_reject_moves_on_immediately(world, http):
    w = await world(riders=2)
    await place(w, 0.001, 0.01)
    order = await w.ready()
    rider, offer = await w.find_offer(order)
    url = f"/api/riders/{rider['id']}/offers/{offer}/reject"
    assert (await http.post(url, headers=auth(rider))).json()["status"] == "REJECTED"
    assert (await http.post(url, headers=auth(rider))).status_code == 200
    started = time.monotonic()
    assert (await w.find_offer(order))[0] == w.riders[1]
    assert time.monotonic() - started < 2
    assert (await w.accept(rider, offer)).status_code == 409


async def test_everyone_timed_out_starts_a_new_round(world):
    w = await world(riders=1)
    order = await w.ready()
    rider, first = await w.find_offer(order)
    end = time.monotonic() + 12
    while time.monotonic() < end:
        offers = await w.offers(rider)
        if offers and offers[0]["offer_id"] != first:
            assert (await w.accept(rider, offers[0]["offer_id"])).status_code == 200
            return
        await asyncio.sleep(0.1)
    raise AssertionError("order was never offered again")


async def test_silent_rider_is_excluded_at_once(world, redis_direct):
    w = await world(riders=2)
    await place(w, 0.001, 0.02)
    seconds, _ = await redis_direct.time()
    await redis_direct.zadd("riders:seen", {w.riders[0]["id"]: seconds - 61})
    order = await w.ready()
    assert (await w.find_offer(order))[0] == w.riders[1]
    for _ in range(80):  # and the sweeper removes them from the index
        if await redis_direct.zscore("riders:geo", w.riders[0]["id"]) is None:
            break
        await asyncio.sleep(0.1)
    assert await redis_direct.zscore("riders:geo", w.riders[0]["id"]) is None


async def test_radius_and_duty_status(world, http):
    w = await world(riders=2)
    await place(w, 0.001, 0.1)  # the second is 11 km away
    r = await http.post(
        f"/api/riders/{w.riders[0]['id']}/availability", json={"available": False}, headers=auth(w.riders[0])
    )
    assert r.status_code == 200
    order = await w.ready()
    await asyncio.sleep(1)
    assert not await w.offers(w.riders[0]) and not await w.offers(w.riders[1])
    await http.post(
        f"/api/riders/{w.riders[0]['id']}/availability", json={"available": True}, headers=auth(w.riders[0])
    )
    await place(w, 0.001, 0.1)
    assert (await w.find_offer(order))[0] == w.riders[0]  # picked up by the retry timer


async def test_capacity_holds_and_frees_on_delivery(world, sql):
    w = await world(riders=1, capacity=1)
    first, rider = await w.assigned()
    second = await w.ready()
    await asyncio.sleep(1)
    assert await w.offers(rider) == []
    await w.set_status(rider, first, "PICKED_UP")
    await w.set_status(rider, first, "DELIVERED")
    _, offer = await w.find_offer(second, timeout=3)
    assert (await w.accept(rider, offer)).status_code == 200
    load = await sql("SELECT active_load FROM riders WHERE id = :r", r=rider["id"])
    assert load[0][0] == 1


async def test_cancel_withdraws_offer_and_frees_the_rider(world, sql):
    w = await world()
    order = await w.ready()
    rider, offer = await w.find_offer(order)
    assert (await w.set_status(w.restaurants[0], order, "CANCELLED")).status_code == 200
    assert await w.offers(rider) == []
    assert (await w.accept(rider, offer)).status_code == 409
    assert (await sql("SELECT active_load FROM riders WHERE id = :r", r=rider["id"]))[0][0] == 0


async def test_admin_reassigns_before_pickup(world, http, sql):
    from app.core.security import create_token

    w = await world(riders=2)
    order, rider = await w.assigned()
    admin = {"token": create_token(str(uuid.uuid4()), "admin")}
    url = f"/api/admin/orders/{order['id']}/unassign"
    r = await http.post(url, json={"reason": "flat tyre"}, headers=auth(admin))
    assert r.status_code == 200 and r.json()["rider_id"] is None
    other, offer = await w.find_offer(order)
    assert other != rider
    assert (await w.accept(other, offer)).status_code == 200
    assert (await w.set_status(rider, order, "PICKED_UP")).status_code == 403
    assert (await w.set_status(other, order, "PICKED_UP")).status_code == 200


# --- bonus: batching and surge ----------------------------------------------
async def test_two_orders_one_route_one_rider(world, sql):
    w = await world(riders=2)
    await place(w, 0.001, 0.015)
    a, rider = await w.assigned(drop=w.point(0.03, 0))
    solo_eta = (await w.get(a))["eta_seconds"]
    b = await w.ready(drop=w.point(0.031, 0.001))
    same, offer = await w.find_offer(b)
    assert same == rider
    batch = (await w.accept(rider, offer)).json()["batch_id"]
    assert batch
    rows = await sql("SELECT batch_id::text FROM rider_assignments WHERE rider_id = :r", r=rider["id"])
    assert [r[0] for r in rows] == [batch, batch]
    await asyncio.sleep(0.5)
    eta_a, eta_b = (await w.get(a))["eta_seconds"], (await w.get(b))["eta_seconds"]
    assert eta_a != eta_b and max(eta_a, eta_b) > solo_eta

    # Cancelling one leaves the other untouched.
    assert (await w.set_status(w.restaurants[0], a, "CANCELLED")).status_code == 200
    left = await w.get(b)
    assert left["rider_id"] == rider["id"] and left["status"] == "READY"
    await w.set_status(rider, b, "PICKED_UP")
    assert (await w.set_status(rider, b, "DELIVERED")).status_code == 200
    assert (await sql("SELECT active_load FROM riders WHERE id = :r", r=rider["id"]))[0][0] == 0


async def test_opposite_directions_go_to_another_rider(world):
    w = await world(riders=2)
    await place(w, 0.001, 0.015)
    _, rider = await w.assigned(drop=w.point(0.03, 0))
    order = await w.ready(drop=w.point(-0.03, 0))
    assert (await w.find_offer(order))[0] != rider


async def test_surge_serves_the_longest_waiting_first(world):
    w = await world(riders=0, customers=1)
    orders = [await w.ready() for _ in range(5)]
    helper = await world(riders=1, capacity=1, at=w.at)  # one slot appears for five waiting orders
    end = time.monotonic() + 8
    while not (offers := await helper.offers(helper.riders[0])) and time.monotonic() < end:
        await asyncio.sleep(0.05)
    assert [o["order_id"] for o in offers] == [orders[0]["id"]]


async def test_surge_widens_the_radius(world, sql):
    """A rider 7 km out is beyond the normal 5 km. One waiting order does not reach them; a queue does."""
    w = await world(riders=1, capacity=3)
    rider = w.riders[0]
    await place(w, 0.063)
    orders = [await w.ready()]
    await asyncio.sleep(1.5)
    assert await w.offers(rider) == []
    orders += [await w.ready() for _ in range(3)]
    await w.find_offer(orders[0], timeout=10)  # the one that waited longest is served first
    offers = await sql("SELECT surge, distance_m FROM delivery_offers WHERE rider_id = :r", r=rider["id"])
    assert offers and all(surge and distance > 5000 for surge, distance in offers)
    assert len(offers) <= 3
