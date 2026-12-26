import asyncio
import json
import time

from tests.harness import auth


class Stream:
    """Collects SSE events in the background."""

    def __init__(self, http, url, headers):
        self.events, self.comments, self.closed = [], 0, asyncio.Event()
        self.task = asyncio.create_task(self._read(http, url, headers))

    async def _read(self, http, url, headers):
        try:
            async with http.stream("GET", url, headers=headers, timeout=None) as r:
                assert r.status_code == 200
                assert r.headers["content-type"].startswith("text/event-stream")
                event_id = None
                async for line in r.aiter_lines():
                    if line.startswith("id: "):
                        event_id = line[4:]
                    elif line.startswith("data: "):
                        self.events.append(json.loads(line[6:]) | {"_id": event_id, "_at": time.time()})
                    elif line.startswith(":"):
                        self.comments += 1
        finally:
            self.closed.set()

    async def wait(self, test, timeout=6):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            for e in self.events:
                if test(e):
                    return e
            await asyncio.sleep(0.02)
        raise AssertionError(f"event not seen; got {self.events}")


async def test_customer_follows_the_whole_delivery(world, http2):
    w = await world()
    order = await w.accepted()
    # Connected to instance 2 while every action goes through instance 1.
    s = Stream(http2, f"/api/orders/{order['id']}/track", auth(w.customers[0]))
    first = await s.wait(lambda e: e["type"] == "snapshot")
    assert first["status"] == "ACCEPTED" and first["eta_seconds"] > 0 and first["location"] is None
    await w.set_status(w.restaurants[0], order, "READY")
    await s.wait(lambda e: e["status"] == "READY")
    rider, offer = await w.find_offer(order)
    await w.accept(rider, offer)
    assigned = await s.wait(lambda e: e["type"] == "assigned")
    assert assigned["rider_id"] == rider["id"] and assigned["location"]
    await w.set_status(rider, order, "PICKED_UP")
    await s.wait(lambda e: e["status"] == "PICKED_UP")
    for step in (0.0, 0.008, 0.016):
        sent = time.time()
        await w.ping(rider, w.at[0] + step, w.at[1] + step / 2)
        seen = await s.wait(
            lambda e, step=step: (
                e["type"] == "location"
                and e["status"] == "PICKED_UP"
                and abs(e["location"]["lat"] - w.at[0] - step) < 1e-6
            )
        )
        assert seen["_at"] - sent < 1
    etas = [e["eta_seconds"] for e in s.events if e["type"] == "location" and e["status"] == "PICKED_UP"]
    assert etas == sorted(etas, reverse=True) and etas[0] > etas[-1]
    await w.set_status(rider, order, "DELIVERED")
    done = await s.wait(lambda e: e["status"] == "DELIVERED")
    assert done["eta_seconds"] == 0
    await asyncio.wait_for(s.closed.wait(), 3)  # the server ends the stream
    assert set(done) >= {"order_id", "status", "rider_id", "location", "eta_seconds", "timestamp"}


async def test_reconnect_replays_missed_events(world, http):
    w = await world()
    order = await w.accepted()
    url = f"/api/orders/{order['id']}/track"
    s = Stream(http, url, auth(w.customers[0]))
    await s.wait(lambda e: e["type"] == "snapshot")
    await asyncio.sleep(0.5)  # let the stream catch up with the database
    s.task.cancel()
    s = Stream(http, url, auth(w.customers[0]))
    last = (await s.wait(lambda e: e["type"] == "snapshot"))["_id"]
    s.task.cancel()
    await w.set_status(w.restaurants[0], order, "READY")
    rider, offer = await w.find_offer(order)
    await w.accept(rider, offer)
    await asyncio.sleep(0.5)
    again = Stream(http, url, auth(w.customers[0], **{"Last-Event-ID": last}))
    await again.wait(lambda e: e["type"] == "snapshot" and e["rider_id"])
    assert [e["type"] for e in again.events[:3]] == ["status", "assigned", "snapshot"]
    again.task.cancel()

    await w.set_status(rider, order, "PICKED_UP")
    await w.set_status(rider, order, "DELIVERED")
    end = Stream(http, url, auth(w.customers[0], **{"Last-Event-ID": last}))
    final = (await end.wait(lambda e: e["status"] == "DELIVERED"))["_id"]
    r = await http.get(url, headers=auth(w.customers[0], **{"Last-Event-ID": final}))
    if r.status_code != 204:  # the DELIVERED event was still on its way to the stream
        await asyncio.sleep(0.5)
        last_id = [line[4:] for line in r.text.splitlines() if line.startswith("id: ")][-1]
        await http.get(url, headers=auth(w.customers[0], **{"Last-Event-ID": last_id}))
        r = await http.get(url, headers=auth(w.customers[0], **{"Last-Event-ID": "9999999999999-0"}))
    assert r.status_code == 204


async def test_status_never_goes_backwards(world, http):
    """Connect while events are still in flight from the database to the stream."""
    rank = ["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED"]
    w = await world(customers=1)
    for _ in range(5):
        order = await w.accepted()
        s = Stream(http, f"/api/orders/{order['id']}/track", auth(w.customers[0]))
        await s.wait(lambda e: e["type"] == "snapshot")
        await w.set_status(w.restaurants[0], order, "READY")
        await s.wait(lambda e: e["status"] == "READY")
        s.task.cancel()
        seen = [rank.index(e["status"]) for e in s.events]
        assert seen == sorted(seen)


async def test_heartbeat_query_token_and_bad_event_id(world, http):
    w = await world()
    order = await w.order()
    url = f"/api/orders/{order['id']}/track?token={w.customers[0]['token']}"
    s = Stream(http, url, {"Last-Event-ID": "rubbish"})
    await s.wait(lambda e: e["type"] == "snapshot")
    await asyncio.sleep(1.5)
    assert s.comments >= 1
    s.task.cancel()


async def test_rider_stops_receiving_an_order_they_lost(world, http, sql):
    """Access is checked for the whole life of the stream, not only when it opens."""
    from app.services import dispatch_service

    w = await world(riders=2)
    order, former = await w.assigned()
    url = f"/api/orders/{order['id']}/track"
    lost = Stream(http, url, auth(former))
    customer = Stream(http, url, auth(w.customers[0]))
    await lost.wait(lambda e: e["rider_id"] == former["id"])
    await customer.wait(lambda e: e["type"] == "snapshot")
    await dispatch_service.unassign(order["id"], None, "test")
    other = next(r for r in w.riders if r != former)
    _, offer = await w.find_offer(order, riders=[other])
    assert (await w.accept(other, offer)).status_code == 200
    kept = Stream(http, url, auth(other))
    await kept.wait(lambda e: e["rider_id"] == other["id"])
    # Until this event is out, a ping travels inside it instead of as its own location event.
    await customer.wait(lambda e: e["type"] == "assigned" and e["rider_id"] == other["id"])
    await w.ping(other, w.at[0] + 0.004, w.at[1])
    await customer.wait(lambda e: e["type"] == "location" and e["rider_id"] == other["id"])
    await kept.wait(lambda e: e["type"] == "location")
    assert not [e for e in lost.events if e["rider_id"] != former["id"]]  # nothing about the new rider
    await asyncio.wait_for(lost.closed.wait(), 2)
    assert not customer.closed.is_set() and not kept.closed.is_set()
    customer.task.cancel()
    kept.task.cancel()


async def test_late_event_does_not_disconnect_the_new_rider(world, http, redis_direct):
    """The new rider connects while the event that took the order from the former one is still on its way."""
    w = await world()
    order, rider = await w.assigned()
    s = Stream(http, f"/api/orders/{order['id']}/track", auth(rider))
    snapshot = await s.wait(lambda e: e["type"] == "snapshot")
    late = {k: v for k, v in snapshot.items() if not k.startswith("_")}
    late |= {"type": "unassigned", "rider_id": None, "version": snapshot["version"] - 1}
    await redis_direct.publish(f"track:{order['id']}", f"{int(time.time() * 1000)}-9|{json.dumps(late)}")
    await asyncio.sleep(0.5)
    assert not s.closed.is_set()
    await w.ping(rider, w.at[0] + 0.003, w.at[1])
    await s.wait(lambda e: e["type"] == "location")
    assert not [e for e in s.events if e["type"] == "unassigned"]
    s.task.cancel()


async def test_stream_ends_when_the_token_expires(world, http):
    import jwt

    from app.core.config import get_settings

    w = await world()
    order = await w.order()
    claims = {"sub": w.customers[0]["id"], "role": "customer", "iss": "tomato-live", "exp": int(time.time()) + 3}
    short = {"token": jwt.encode(claims, get_settings().jwt_secret, algorithm="HS256")}
    s = Stream(http, f"/api/orders/{order['id']}/track", auth(short))
    await s.wait(lambda e: e["type"] == "snapshot")
    assert not s.closed.is_set()
    await asyncio.wait_for(s.closed.wait(), 5)


async def test_slow_client_is_resynchronised():
    from app.services.tracking_service import RESYNC, Hub

    queue: asyncio.Queue = asyncio.Queue(3)
    for n in range(3):
        Hub._offer(queue, f"{n}-0|x")
    Hub._offer(queue, "3-0|x")  # full: the backlog is dropped, the client gets a fresh snapshot
    assert queue.qsize() == 1 and queue.get_nowait() == RESYNC
