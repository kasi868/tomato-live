"""G1: dispatch races. Services are called in-process, in parallel, while the real workers run too."""

import asyncio
import signal
import time
import uuid

import pytest

from app.core.exceptions import AppError
from app.services import dispatch_service
from tests.conftest import stop, worker
from tests.harness import auth


async def test_one_order_many_dispatchers(world, sql):
    w = await world(riders=10)
    order = await w.ready()
    await asyncio.gather(*(dispatch_service.dispatch(order["id"], uuid.uuid4().hex) for _ in range(30)))
    rows = await sql("SELECT count(*) FROM delivery_offers WHERE order_id = :o", o=order["id"])
    assert rows[0][0] == 1


async def test_duplicate_message_is_processed_once(world, sql):
    w = await world(riders=0)
    order = await w.ready()
    message = uuid.uuid4().hex
    outcomes = await asyncio.gather(*(dispatch_service.dispatch(order["id"], message) for _ in range(10)))
    assert outcomes.count("duplicate") == 9


async def test_duplicate_deliveries_through_rabbitmq(world, sql):
    """The broker delivers the same message 20 times, and 20 different messages for one order."""
    from app.infrastructure import rabbitmq

    w = await world(riders=5)
    order = await w.ready()
    connection = await rabbitmq.connect()
    async with connection:
        channel = await connection.channel()
        for n in range(40):
            message_id = "same" + order["id"] if n % 2 else uuid.uuid4().hex
            await rabbitmq.publish(channel, rabbitmq.dispatch_queue(), {"order_id": order["id"]}, message_id)
    rider, offer = await w.find_offer(order)
    await asyncio.sleep(1)
    rows = await sql("SELECT count(*) FROM delivery_offers WHERE order_id = :o", o=order["id"])
    assert rows[0][0] == 1
    assert (await w.accept(rider, offer)).status_code == 200


async def test_parallel_accepts_of_one_offer(world, sql):
    w = await world()
    order = await w.ready()
    rider, offer = await w.find_offer(order)
    replies = await asyncio.gather(*(w.accept(rider, offer) for _ in range(20)))
    assert {r.status_code for r in replies} == {200}
    assert len({r.json()["assignment_id"] for r in replies}) == 1
    rows = await sql("SELECT count(*) FROM rider_assignments WHERE order_id = :o", o=order["id"])
    assert rows[0][0] == 1


async def test_many_orders_never_exceed_capacity(world, sql):
    """40 orders become READY at once for 5 riders x 2: exactly 10 are placed, the rest wait."""
    w = await world(riders=5, customers=4, capacity=2)
    orders = await asyncio.gather(*(w.accepted(customer=n % 4) for n in range(40)))
    await asyncio.gather(*(w.set_status(w.restaurants[0], o, "READY") for o in orders))
    taken: dict[str, dict] = {}
    end = time.monotonic() + 15
    while len(taken) < 10 and time.monotonic() < end:
        for rider in w.riders:
            for o in await w.offers(rider):
                if (await w.accept(rider, o["offer_id"])).status_code == 200:
                    taken[o["order_id"]] = rider
        loads = await sql("SELECT max(active_load) FROM riders WHERE id = ANY(:ids)", ids=[r["id"] for r in w.riders])
        assert loads[0][0] <= 2
        await asyncio.sleep(0.05)
    assert len(taken) == 10
    await asyncio.sleep(1)
    assert not any([await w.offers(r) for r in w.riders])
    # Deliver everything; the waiting orders flow into the freed slots.
    for order in (o for o in orders if o["id"] in taken):
        for status in ("PICKED_UP", "DELIVERED"):
            assert (await w.set_status(taken[order["id"]], order, status)).status_code == 200
    end = time.monotonic() + 8
    while time.monotonic() < end:
        live = await sql(
            "SELECT count(*) FROM delivery_offers WHERE status = 'PENDING' AND rider_id = ANY(:ids)",
            ids=[r["id"] for r in w.riders],
        )
        if live[0][0] == 10:
            break
        await asyncio.sleep(0.1)
    assert live[0][0] == 10


async def test_cancel_against_accept(world, sql):
    w = await world(riders=8, customers=2)
    for _ in range(8):
        order = await w.ready()
        rider, offer = await w.find_offer(order)
        cancel, accept = await asyncio.gather(
            w.set_status(w.restaurants[0], order, "CANCELLED"), w.accept(rider, offer)
        )
        assert cancel.status_code == 200 and accept.status_code in (200, 409)
        live = await sql(
            "SELECT count(*) FROM capacity_reservations WHERE order_id = :o AND state <> 'RELEASED'",
            o=order["id"],
        )
        assert live[0][0] == 0


async def test_cancel_against_pickup(world):
    w = await world(riders=2)
    for _ in range(5):
        order, rider = await w.assigned()
        cancel, pickup = await asyncio.gather(
            w.set_status(w.restaurants[0], order, "CANCELLED"), w.set_status(rider, order, "PICKED_UP")
        )
        assert sorted((cancel.status_code, pickup.status_code)) == [200, 409]
        if pickup.status_code == 200:
            await w.set_status(rider, order, "DELIVERED")


async def test_accept_at_the_deadline(world, sql):
    """Accept and expiry fire together: either the rider has it, or the order moved on. Never both."""
    w = await world(riders=2)
    for n in range(4):
        order = await w.ready()
        rider, offer = await w.find_offer(order)
        rows = await sql(
            "SELECT extract(epoch FROM expires_at - clock_timestamp()) FROM delivery_offers WHERE id = :i",
            i=offer,
        )
        await asyncio.sleep(max(0.0, float(rows[0][0]) - 0.02 + n * 0.01))
        reply, _ = await asyncio.gather(w.accept(rider, offer), dispatch_service.expire_due())
        state = await sql("SELECT status FROM delivery_offers WHERE id = :i", i=offer)
        assert (reply.status_code, state[0][0]) in ((200, "ACCEPTED"), (409, "EXPIRED"))
        await w.set_status(w.restaurants[0], order, "CANCELLED")


async def test_database_refuses_a_second_assignment(world, sql):
    """Even code that skips every lock is stopped by the schema."""
    from sqlalchemy.exc import IntegrityError

    w = await world(riders=2)
    order, rider = await w.assigned()
    other = next(r for r in w.riders if r != rider)
    spare = await sql(
        "INSERT INTO delivery_offers (id, order_id, rider_id, status, dispatch_round, distance_m, surge,"
        " expires_at) VALUES (gen_random_uuid(), :o, :r, 'EXPIRED', 0, 1, false, now()) RETURNING id",
        o=order["id"],
        r=other["id"],
    )
    ids = {"o": order["id"], "r": other["id"], "f": spare[0][0]}
    with pytest.raises(IntegrityError, match="uq_reservation_live_order"):
        await sql(
            "INSERT INTO capacity_reservations (id, rider_id, order_id, offer_id, state)"
            " VALUES (gen_random_uuid(), :r, :o, :f, 'RESERVED')",
            **ids,
        )
    with pytest.raises(IntegrityError, match="uq_assignment_active_order"):
        await sql(
            "INSERT INTO rider_assignments (id, rider_id, order_id, offer_id, state)"
            " VALUES (gen_random_uuid(), :r, :o, :f, 'ACTIVE')",
            **ids,
        )
    with pytest.raises(IntegrityError, match="ck_riders_load"):
        await sql("UPDATE riders SET active_load = capacity + 1 WHERE id = :r", r=other["id"])
    with pytest.raises(IntegrityError, match="ck_orders_paid"):
        unpaid = await w.order()
        await sql("UPDATE orders SET status = 'ACCEPTED' WHERE id = :o", o=unpaid["id"])


async def test_unavailable_rider_cannot_accept(world, sql):
    w = await world()
    order = await w.ready()
    rider, offer = await w.find_offer(order)
    await sql("UPDATE riders SET is_available = false WHERE id = :r", r=rider["id"])
    with pytest.raises(AppError) as error:
        await dispatch_service.accept(rider["id"], offer)
    assert error.value.code == "RIDER_UNAVAILABLE"


# --- failures ---------------------------------------------------------------
async def test_killed_worker_loses_nothing(world):
    extra = worker("dispatch")
    await asyncio.sleep(2.5)  # it is now sharing the queue
    w = await world(riders=10)
    orders = await asyncio.gather(*(w.accepted() for _ in range(12)))
    marks = [asyncio.create_task(w.set_status(w.restaurants[0], o, "READY")) for o in orders]
    await asyncio.sleep(0.1)
    extra.send_signal(signal.SIGKILL)
    await asyncio.gather(*marks)
    await asyncio.gather(*(w.find_offer(o, timeout=15) for o in orders))


async def test_rabbitmq_outage(world, outage):
    w = await world(riders=3)
    order = await w.accepted()
    outage["rabbit"].cut()
    await asyncio.sleep(0.3)
    assert (await w.set_status(w.restaurants[0], order, "READY")).status_code == 200  # API unaffected
    await asyncio.sleep(1.5)
    assert not any([await w.offers(r) for r in w.riders])
    outage["rabbit"].restore()
    await w.find_offer(order, timeout=20)


async def test_redis_outage(world, outage, http):
    w = await world(riders=3)
    carried, carrier = await w.assigned()
    order = await w.accepted()
    outage["redis"].cut()
    await asyncio.sleep(0.3)
    second = await w.order()  # ordering and paying need PostgreSQL only
    assert (await w.pay(second)).status_code == 200
    assert (await http.get("/ready")).status_code == 503
    # Reads come from PostgreSQL: status stays available, position and ETA are honestly unknown.
    detail = await w.get(carried)
    assert detail["status"] == "READY" and detail["eta_seconds"] is None and detail["rider_location"] is None
    r = await http.post(
        "/api/support/ask", json={"question": "where is it?", "order_id": carried["id"]}, headers=auth(w.customers[0])
    )
    assert r.status_code == 200 and r.json()["status"] == "READY"
    ping = await w.ping(carrier, *w.at)
    assert ping.status_code == 503 and ping.json()["error"]["code"] == "SERVICE_UNAVAILABLE"
    assert (await w.set_status(w.restaurants[0], order, "READY")).status_code == 200
    outage["redis"].restore()
    await asyncio.gather(*(w.ping(r, *w.at) for r in w.riders))
    rider, offer = await w.find_offer(order, timeout=20)
    assert (await w.accept(rider, offer)).status_code == 200


async def test_redis_data_loss_is_repaired(world, redis_direct):
    w = await world()
    order, rider = await w.assigned()
    await asyncio.sleep(0.5)
    await redis_direct.delete(f"rider:{rider['id']}:orders", f"track:{order['id']}:version")
    from app.workers.offline_rider_worker import restore_live_orders

    await restore_live_orders()
    assert await redis_direct.hexists(f"rider:{rider['id']}:orders", order["id"])


async def test_poison_message_goes_to_the_dead_letter_queue(stack):
    from app.infrastructure import rabbitmq

    connection = await rabbitmq.connect()
    async with connection:
        channel = await connection.channel()
        await rabbitmq.declare(channel)
        await rabbitmq.publish(channel, rabbitmq.dispatch_queue(), {"order_id": "not-a-uuid"}, "poison",
                               headers={"x-tries": 3})  # fmt: skip
        dead = await channel.get_queue(rabbitmq.dead_queue())
        for _ in range(120):
            message = await dead.get(fail=False)
            if message:
                await message.ack()
                assert message.headers["x-tries"] == 5
                return
            await asyncio.sleep(0.1)
    raise AssertionError("message was not dead-lettered")


async def test_workers_stop_cleanly(redis_direct):
    extra = worker("expiry", "offline")
    for _ in range(100):  # its heartbeat shows that it is up
        if [k async for k in redis_direct.scan_iter(f"worker:expiry:*-{extra.pid}")]:
            break
        await asyncio.sleep(0.1)
    stop(extra)
    assert extra.returncode == 0
