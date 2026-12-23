import asyncio
import time
import uuid

import pytest

from tests.harness import auth, signed


async def test_full_lifecycle(world):
    w = await world()
    order, rider = await w.assigned()
    for status in ("PICKED_UP", "DELIVERED"):
        r = await w.set_status(rider, order, status)
        assert r.status_code == 200 and r.json()["status"] == status
    detail = await w.get(order)
    assert detail["total"] == 250 and detail["rider_id"] == rider["id"]
    assert [h["status"] for h in detail["history"]] == [
        "PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED",
    ]  # fmt: skip


# --- idempotent creation ----------------------------------------------------
async def test_parallel_duplicates_create_one_order(world, sql):
    w = await world()
    key = uuid.uuid4().hex
    orders = await asyncio.gather(*(w.order(key=key) for _ in range(25)))
    assert len({o["id"] for o in orders}) == 1
    rows = await sql("SELECT count(*) FROM orders WHERE customer_id = :c", c=w.customers[0]["id"])
    assert rows[0][0] == 1


async def test_key_reuse_rules(world):
    w = await world(customers=2)
    first = await w.order(key="k1")
    error = await w.order(key="k1", price=999, expect=409)
    assert error["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"
    other = await w.order(customer=1, key="k1")  # keys belong to one customer
    assert other["id"] != first["id"]


async def test_failed_creation_does_not_burn_the_key(world):
    w = await world()
    await w.order(key="k2", restaurant_id=str(uuid.uuid4()), expect=404)
    await w.order(key="k2")


async def test_key_header_is_required(world, http):
    w = await world()
    body = {"restaurant_id": w.restaurants[0]["id"], "items": [{"name": "x", "price": 1}]}
    r = await http.post("/api/orders", json=body, headers=auth(w.customers[0]))
    assert r.status_code == 400 and r.json()["error"]["code"] == "IDEMPOTENCY_KEY_REQUIRED"


async def test_menu_price_beats_the_client_price(world, http):
    w = await world()
    menu = (await http.get(f"/api/restaurants/{w.restaurants[0]['id']}/menu", headers=auth(w.customers[0]))).json()
    dish = menu[0]
    order = await w.order(items=[{"menu_item_id": dish["id"], "quantity": 2, "price": 0.01}])
    assert order["total"] == dish["price"] * 2


@pytest.mark.parametrize(
    "bad",
    [
        {"items": []},
        {"items": [{"name": "x", "quantity": 0, "price": 5}]},
        {"items": [{"name": "x", "price": -5}]},
        {"items": [{"name": "x", "price": 1.234}]},
        {"drop": {"lat": 91, "lng": 0}},
        {"drop": {"lat": "north", "lng": 0}},
    ],
)
async def test_invalid_orders(world, bad):
    w = await world()
    error = await w.order(expect=422, **bad)
    assert set(error["error"]) == {"code", "message", "details"}
    assert error["error"]["details"]["fields"]


# --- state machine ----------------------------------------------------------
async def test_illegal_transitions_change_nothing(world):
    w = await world()
    shop = w.restaurants[0]
    order = await w.order()
    for status in ("READY", "PICKED_UP", "DELIVERED", "PLACED"):
        r = await w.set_status(shop, order, status)
        assert r.status_code == 409 and r.json()["error"]["code"] == "ILLEGAL_TRANSITION"
    assert (await w.get(order))["status"] == "PLACED"
    await w.pay(order)
    await w.set_status(shop, order, "ACCEPTED")
    assert (await w.set_status(shop, order, "ACCEPTED")).status_code == 409
    assert (await w.set_status(shop, order, "DELIVERED")).status_code == 409


async def test_terminal_states_are_final(world):
    w = await world()
    order, rider = await w.assigned()
    await w.set_status(rider, order, "PICKED_UP")
    r = await w.set_status(w.restaurants[0], order, "CANCELLED")
    assert r.status_code == 409  # food is on the road
    await w.set_status(rider, order, "DELIVERED")
    for actor, status in ((rider, "DELIVERED"), (rider, "PICKED_UP"), (w.restaurants[0], "CANCELLED")):
        assert (await w.set_status(actor, order, status)).status_code == 409


async def test_cancellation_rules(world, sql):
    w = await world(riders=0)
    placed = await w.order()
    assert (await w.set_status(w.customers[0], placed, "CANCELLED")).status_code == 200
    accepted = await w.accepted()
    r = await w.set_status(w.customers[0], accepted, "CANCELLED")
    assert r.status_code == 409 and r.json()["error"]["code"] == "CANCELLATION_NOT_ALLOWED"
    r = await w.set_status(w.restaurants[0], accepted, "CANCELLED")
    assert r.status_code == 200 and r.json()["payment_status"] == "REFUND_DUE"
    assert (await sql("SELECT status FROM payments WHERE order_id = :o", o=accepted["id"]))[0][0] == "REFUND_DUE"


async def test_parallel_transitions_apply_once(world):
    w = await world()
    order = await w.order()
    await w.pay(order)
    results = await asyncio.gather(*(w.set_status(w.restaurants[0], order, "ACCEPTED") for _ in range(10)))
    assert sorted(r.status_code for r in results) == [200] + [409] * 9


# --- payments ---------------------------------------------------------------
async def test_unpaid_order_cannot_be_accepted(world):
    w = await world()
    order = await w.order()
    r = await w.set_status(w.restaurants[0], order, "ACCEPTED")
    assert r.status_code == 409 and r.json()["error"]["code"] == "PAYMENT_REQUIRED"
    assert (await w.pay(order)).json()["status"] == "processed"
    assert (await w.set_status(w.restaurants[0], order, "ACCEPTED")).status_code == 200


async def test_auto_accept_option(world, monkeypatch):
    """AUTO_ACCEPT_ON_PAYMENT: payment accepts the order, and the restaurant's accept is then harmless."""
    from app.core.config import get_settings
    from app.core.security import Principal
    from app.services import order_service, payment_service

    w = await world()
    order = await w.order()
    event = {"id": uuid.uuid4().hex, "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": 250}}
    raw, headers = signed(event)
    monkeypatch.setattr(get_settings(), "auto_accept_on_payment", True)
    assert await payment_service.handle(raw, headers["X-Signature"]) == "processed"
    assert (await w.get(order))["status"] == "ACCEPTED"
    shop = Principal(w.restaurants[0]["id"], "restaurant")
    assert (await order_service.change_status(shop, order["id"], "ACCEPTED", None))["status"] == "ACCEPTED"


async def test_forged_and_stale_signatures(world, http):
    w = await world()
    order = await w.order()
    event = {
        "id": uuid.uuid4().hex,
        "type": "payment.succeeded",
        "data": {"order_id": order["id"], "amount": order["total"]},
    }
    raw, good = signed(event)
    stamp, mac = good["X-Signature"].split(",")
    old = int(time.time()) - 301
    attempts = {
        "wrong secret": signed(event, secret="whsec_other"),
        "changed body": (raw.replace(b"250", b"251"), good),
        "no header": (raw, {}),
        "garbage": (raw, {"X-Signature": "nonsense"}),
        "empty mac": (raw, {"X-Signature": f"{stamp},v1="}),
        "moved timestamp": (raw, {"X-Signature": f"t={old + 200},{mac}"}),
        "too old": signed(event, at=old),
        "future": signed(event, at=int(time.time()) + 400),
        "huge timestamp": signed(event, at=10**40),
    }
    for name, (body, headers) in attempts.items():
        r = await http.post("/api/payments/webhook", content=body, headers=headers)
        assert r.status_code == 401, (name, r.text)
    assert (await w.get(order))["payment_status"] == "PENDING"


async def test_parallel_redelivery_pays_once(world, sql):
    w = await world()
    order = await w.order()
    event_id = uuid.uuid4().hex
    replies = await asyncio.gather(*(w.pay(order, event_id) for _ in range(20)))
    assert {r.status_code for r in replies} == {200}
    assert sorted(r.json()["status"] for r in replies) == ["duplicate"] * 19 + ["processed"]
    rows = await sql("SELECT count(*) FROM payments WHERE order_id = :o", o=order["id"])
    assert rows[0][0] == 1


async def test_second_charge_is_audited_not_applied(world, sql):
    w = await world()
    order = await w.order()
    replies = await asyncio.gather(*(w.pay(order) for _ in range(5)))  # five different event ids
    assert sorted(r.json()["status"] for r in replies) == ["already_paid"] * 4 + ["processed"]


async def test_wrong_amount_and_unknown_order(world, http):
    w = await world()
    order = await w.order()
    event_id = uuid.uuid4().hex
    for amount in (order["total"] - 1, 250.001, -250):
        r = await w.pay(order, amount=amount)
        assert r.status_code == 422 and r.json()["error"]["code"] == "AMOUNT_MISMATCH"
    await w.pay(order, event_id, amount=1)
    assert (await w.pay(order, event_id, amount=1)).status_code == 422  # replay of a rejected event
    assert (await w.pay(order, event_id)).status_code == 409  # same id, different body
    assert (await w.get(order))["payment_status"] == "PENDING"
    assert (await w.pay({"id": str(uuid.uuid4()), "total": 1})).status_code == 404
    assert (await w.pay({"id": "not-an-id", "total": 1})).status_code == 404
    for body in (
        b"{}",
        b"not json",
        b'{"id":"a","type":"x","data":{"n":NaN}}',
        b'{"id":"\\u0000","type":"x","data":{}}',
    ):
        import hashlib
        import hmac

        t = int(time.time())
        mac = hmac.new(b"whsec_test_secret", f"{t}.".encode() + body, hashlib.sha256).hexdigest()
        r = await http.post("/api/payments/webhook", content=body, headers={"X-Signature": f"t={t},v1={mac}"})
        assert r.status_code == 422, (body, r.text)


async def test_other_event_types_and_payment_after_cancel(world, http):
    w = await world()
    order = await w.order()
    raw, headers = signed({"id": uuid.uuid4().hex, "type": "payment.failed", "data": {"order_id": order["id"]}})
    r = await http.post("/api/payments/webhook", content=raw, headers=headers)
    assert r.json()["status"] == "ignored"
    await w.set_status(w.customers[0], order, "CANCELLED")
    assert (await w.pay(order)).json()["status"] == "refund_due"
    assert (await w.get(order))["status"] == "CANCELLED"


async def test_mock_provider_sends_a_real_webhook(world, http, http2):
    w = await world()
    order = await w.order()
    r = await http.post(f"/api/payments/mock/{order['id']}/pay", headers=auth(w.customers[0]))
    assert r.status_code == 200 and (await w.get(order))["payment_status"] == "SUCCEEDED"
    r = await http2.post(f"/api/payments/mock/{order['id']}/pay", headers=auth(w.customers[0]))
    assert r.status_code == 404  # off unless enabled
