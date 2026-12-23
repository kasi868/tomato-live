import asyncio
import time
import uuid

import jwt
import pytest

from tests.harness import auth


async def test_register_login_and_role_limits(http):
    email = f"{uuid.uuid4().hex}@example.com"
    body = {"role": "restaurant", "name": "Shop", "email": email, "password": "long-enough"}
    assert (await http.post("/api/auth/register", json=body)).status_code == 422  # no location
    body["location"] = {"lat": 17, "lng": 78}
    shop = await http.post("/api/auth/register", json=body)
    assert shop.status_code == 201
    assert (await http.post("/api/auth/register", json=body)).status_code == 409
    r = await http.post("/api/auth/register", json=body | {"role": "admin", "email": "x" + email})
    assert r.status_code == 422  # nobody can sign up as admin
    login = await http.post("/api/auth/login", json={"email": email.upper(), "password": "long-enough"})
    assert login.status_code == 200 and login.json()["role"] == "restaurant"
    for who, secret in ((email, "wrong-pass"), ("nobody@example.com", "long-enough")):
        r = await http.post("/api/auth/login", json={"email": who, "password": secret})
        assert r.status_code == 401 and r.json()["error"]["code"] == "BAD_CREDENTIALS"
    item = await http.post("/api/restaurants/me/menu", json={"name": "Dal", "price": 99.5}, headers=auth(shop.json()))
    assert item.status_code == 201 and item.json()["price"] == 99.5


async def test_registered_actors_deliver_an_order(world, http):
    async def join(role, **extra):
        body = {
            "role": role,
            "name": role,
            "email": f"{uuid.uuid4().hex}@example.com",
            "password": "long-enough",
        }
        return (await http.post("/api/auth/register", json=body | extra)).json()

    w = await world(riders=0, restaurants=0, customers=0)
    w.customers = [await join("customer")]
    w.riders = [await join("rider", capacity=1)]
    w.restaurants = [await join("restaurant", location=w.point())]
    await w.ping(w.riders[0], *w.at)
    order, rider = await w.assigned()
    assert (await w.set_status(rider, order, "PICKED_UP")).status_code == 200


def forged(**changes) -> str:
    claims = {
        "sub": str(uuid.uuid4()),
        "role": "admin",
        "iss": "tomato-live",
        "exp": time.time() + 60,
    } | changes
    return jwt.encode(claims, "test-secret-test-secret-test-secret-test", algorithm="HS256")


@pytest.mark.parametrize(
    "token",
    [
        None,
        "garbage",
        jwt.encode({"sub": "1", "role": "admin", "exp": 9e9, "iss": "tomato-live"}, "x" * 40, algorithm="HS256"),
        jwt.encode({"sub": "1", "role": "admin", "exp": 9e9, "iss": "tomato-live"}, None, algorithm="none"),
        forged(exp=time.time() - 1),
        forged(iss="someone-else"),
        forged(role="superuser"),
    ],
)
async def test_bad_tokens(http, token):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    r = await http.get("/api/orders", headers=headers)
    assert r.status_code == 401 and "code" in r.json()["error"]
    r = await http.get(f"/api/orders/{uuid.uuid4()}/track", headers=headers)
    assert r.status_code == 401


async def test_nobody_touches_foreign_resources(world, http):
    w = await world(riders=2, restaurants=2, customers=2)
    order, rider = await w.assigned()
    other_rider = next(r for r in w.riders if r != rider)
    for actor in (w.customers[1], w.restaurants[1], other_rider):
        assert (await http.get(f"/api/orders/{order['id']}", headers=auth(actor))).status_code == 403
        assert (await http.get(f"/api/orders/{order['id']}/track", headers=auth(actor))).status_code == 403
        assert (await w.set_status(actor, order, "CANCELLED")).status_code == 403
    assert (await w.set_status(other_rider, order, "PICKED_UP")).status_code == 403
    for path in ("offers", f"offers/{uuid.uuid4()}/accept", "location"):
        call = http.get if path == "offers" else http.post
        extra = {"json": {"lat": 1, "lng": 1}} if path == "location" else {}
        r = await call(f"/api/riders/{rider['id']}/{path}", headers=auth(other_rider), **extra)
        assert r.status_code == 403
    listed = (await http.get("/api/orders", headers=auth(w.customers[1]))).json()["orders"]
    assert listed == []


async def test_roles_cannot_do_each_others_job(world):
    w = await world()
    order = await w.order()
    await w.pay(order)
    assert (await w.set_status(w.customers[0], order, "ACCEPTED")).status_code == 403
    await w.set_status(w.restaurants[0], order, "ACCEPTED")
    await w.set_status(w.restaurants[0], order, "READY")
    assert (await w.set_status(w.restaurants[0], order, "PICKED_UP")).status_code == 403


async def test_accepting_someone_elses_offer(world):
    w = await world(riders=2)
    order = await w.ready()
    rider, offer = await w.find_offer(order)
    thief = next(r for r in w.riders if r != rider)
    assert (await w.accept(thief, offer)).status_code == 403
    assert (await w.accept(rider, "not-a-uuid")).status_code == 404


async def test_error_shape_everywhere(http, world):
    w = await world()
    c = auth(w.customers[0])
    replies = [
        await http.get("/nope"),
        await http.put("/api/orders"),
        await http.get("/api/orders/'; DROP TABLE orders;--", headers=c),
        await http.get(f"/api/orders/{uuid.uuid4()}", headers=c),
        await http.post("/api/orders", content=b"{", headers=c | {"Content-Type": "application/json"}),
        await http.post("/api/orders", content=b"x" * 70_000, headers=c),
        await http.get("/metrics"),
    ]
    assert [r.status_code for r in replies] == [404, 405, 404, 404, 422, 413, 401]
    for r in replies:
        assert set(r.json()) == {"error"} and set(r.json()["error"]) == {"code", "message", "details"}

    async def chunks():  # no Content-Length to check up front
        for _ in range(10):
            yield b"x" * 10_000

    assert (await http.post("/api/orders", content=chunks(), headers=c)).status_code == 413


async def test_docs_and_metrics(http):
    assert (await http.get("/docs")).status_code == 200
    paths = (await http.get("/openapi.json")).json()["paths"]
    assert {
        "/api/orders", "/api/orders/{id}/status", "/api/riders/{id}/location", "/api/orders/{id}",
        "/api/riders/{id}/offers/{offerId}/accept", "/api/orders/{id}/track", "/api/eval/actors",
        "/api/riders/{id}/offers", "/api/payments/webhook", "/api/support/ask",
    } <= set(paths)  # fmt: skip
    r = await http.get("/metrics", headers={"Authorization": "Bearer metrics-test"})
    assert r.status_code == 200 and "tomato_http_requests_total" in r.text
    assert (await http.get("/health")).headers["x-request-id"]


async def test_eval_hook_is_off_by_default(monkeypatch):
    from app.core.config import get_settings
    from app.main import create_app

    monkeypatch.setenv("EVAL_ENABLED", "false")
    get_settings.cache_clear()
    try:
        assert "/api/eval/actors" not in create_app().openapi()["paths"]
    finally:
        monkeypatch.undo()
        get_settings.cache_clear()


async def test_eval_actor_contract(world):
    w = await world(riders=3, restaurants=2, customers=2, capacity=4)
    assert all(set(r) == {"id", "token", "capacity"} and r["capacity"] == 4 for r in w.riders)
    assert all(set(a) == {"id", "token"} for a in w.restaurants + w.customers)


async def test_rate_limit_is_shared_by_instances(world, http, http2):
    w = await world()

    async def ask(client):
        return await client.post(
            "/api/support/ask", json={"question": "where is my order?"}, headers=auth(w.customers[0])
        )

    replies = await asyncio.gather(*(ask(c) for c in (http, http2) for _ in range(20)))
    allowed = [r for r in replies if r.status_code == 200]
    limited = [r for r in replies if r.status_code == 429]
    assert 20 <= len(allowed) <= 23 and len(allowed) + len(limited) == 40  # burst 20 across both
    assert int(limited[0].headers["Retry-After"]) >= 1
    assert limited[0].json()["error"]["code"] == "RATE_LIMITED"


async def test_normal_pings_are_never_limited(world):
    w = await world()
    codes = [(await w.ping(w.riders[0], *w.at)).status_code for _ in range(20)]
    assert set(codes) == {200}
