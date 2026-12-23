"""Regressions from the audit: hostile or odd input must never cause a 5xx."""

import hashlib
import hmac
import json
import time
import uuid

import pytest
from pydantic import ValidationError

from tests.harness import SECRET, auth, signed


async def test_nul_characters_are_refused(world, http):
    w = await world()
    order = await w.order()
    customer = auth(w.customers[0])
    account = {"role": "customer", "name": "a\0", "email": "nul@example.com", "password": "long-enough"}
    calls = [
        ("/api/orders", {"restaurant_id": w.restaurants[0]["id"], "items": [{"name": "a\0", "price": 5}]}),
        ("/api/orders", {"restaurant_id": w.restaurants[0]["id"], "items": [{"menu_item_id": "\0"}]}),
        (f"/api/orders/{order['id']}/status", {"status": "CANCELLED", "reason": "\0"}),
        ("/api/support/ask", {"question": "\0"}),
        ("/api/auth/register", account),
        ("/api/auth/login", {"email": "a\0@example.com", "password": "x"}),
    ]
    for url, body in calls:
        r = await http.post(url, json=body, headers=customer | {"Idempotency-Key": uuid.uuid4().hex})
        assert r.status_code == 422, (url, r.text)


@pytest.mark.parametrize(
    ("stamp", "code"),
    [("0001-01-01T00:00:00", 422), ("1999-12-31T00:00:00Z", 422), (1e18, 422), ("9999-12-31T23:59:59Z", 200)],
)
async def test_odd_ping_timestamps(world, stamp, code):
    w = await world()
    assert (await w.ping(w.riders[0], *w.at, timestamp=stamp)).status_code == code
    assert (await w.ping(w.riders[0], *w.at)).json()["accepted"]  # and the rider is not locked out


def test_timestamp_without_zone_is_utc():
    from app.schemas import LocationPing

    ping = LocationPing.model_validate({"lat": 1, "lng": 1, "timestamp": "2026-01-01T00:00:00"})
    assert ping.timestamp.timestamp() == 1767225600


async def test_extreme_webhook_bodies(world, http):
    w = await world()
    order = await w.order()
    head = f'{{"id":"{uuid.uuid4().hex}","type":"payment.succeeded","data":{{"order_id":"{order["id"]}","amount":'
    bodies = [head + a + "}}" for a in ("1e999999", '"1E+99999999999"', "1e-999999", "null", "true")]
    bodies.append('{"id":"deep","type":"x","data":{"a":' + "[" * 20000 + "]" * 20000 + "}}")
    for body in bodies:
        raw, t = body.encode(), int(time.time())
        mac = hmac.new(SECRET.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()
        r = await http.post("/api/payments/webhook", content=raw, headers={"X-Signature": f"t={t},v1={mac}"})
        assert r.status_code == 422, (body[:80], r.text)
    assert (await w.get(order))["payment_status"] == "PENDING"


async def test_reserialised_redelivery_is_a_duplicate(world, http):
    w = await world()
    order = await w.order()
    event = {
        "id": uuid.uuid4().hex,
        "type": "payment.succeeded",
        "data": {"order_id": order["id"], "amount": order["total"]},
    }
    raw, headers = signed(event)
    assert (await http.post("/api/payments/webhook", content=raw, headers=headers)).status_code == 200
    raw = json.dumps(event, sort_keys=True, separators=(",", ":")).encode()
    t = int(time.time())
    mac = hmac.new(SECRET.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()
    r = await http.post("/api/payments/webhook", content=raw, headers={"X-Signature": f"t={t},v1={mac}"})
    assert r.status_code == 200 and r.json()["status"] == "duplicate"


async def test_password_spraying_is_limited(redis_direct):
    from app.core import ratelimit

    results = [(await ratelimit.take("login_ip", "203.0.113.9"))[0] for _ in range(80)]
    assert results[:60] == [True] * 60 and not all(results)


def test_example_secrets_are_refused(monkeypatch):
    from app.core.config import Settings

    monkeypatch.setenv("JWT_SECRET", "change-me-" + "x" * 40)
    with pytest.raises(ValidationError, match="example value"):
        Settings()
