"""Calls every endpoint of a running server once, by taking one order from checkout to delivery.
Takes a few seconds and leaves a handful of test records. Needs EVAL_ENABLED and the server's own
settings, so run it inside the api container:

    docker compose exec -T api python -m scripts.check_endpoints https://your-host

It fails if a call returns an unexpected status, or if the API has an endpoint this script never called."""

import hashlib
import hmac
import json
import sys
import time
import uuid

import httpx

from app.core.config import get_settings
from app.core.security import create_token

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000"
http = httpx.Client(base_url=BASE, timeout=30)
called: set[tuple[str, str]] = set()
failures = 0


def report(ok: bool, status: object, method: str, path: str) -> None:
    global failures
    failures += not ok
    called.add((method, path))
    print(f"{'PASS' if ok else 'FAIL'}  {status}  {method:4} {path}")


def bearer(token: str | None) -> dict:
    return {"Authorization": f"Bearer {token}"} if token else {}


def call(method: str, path: str, token: str | None = None, want: int = 200, ids: dict | None = None, **kwargs):
    """`path` is written as in the API docs, e.g. /api/orders/{id}; `ids` fills in the braces."""
    headers = bearer(token) | kwargs.pop("headers", {})
    response = http.request(method, path.format(**(ids or {})), headers=headers, **kwargs)
    report(response.status_code == want, response.status_code, method, path)
    if response.status_code != want:
        sys.exit(f"expected {want}, stopping: {response.text[:300]}")
    return response.json() if "json" in response.headers.get("content-type", "") else None


def wait_for_offer(riders: list[dict], seen: set[str]) -> tuple[dict, dict]:
    """The rider who holds a new offer, and the ids needed to answer it."""
    for _ in range(100):
        for rider in riders:
            offers = http.get(f"/api/riders/{rider['id']}/offers", headers=bearer(rider["token"])).json()["offers"]
            for offer in offers:
                if offer["offer_id"] not in seen:
                    seen.add(offer["offer_id"])
                    return rider, {"id": rider["id"], "offerId": offer["offer_id"]}
        time.sleep(0.1)
    sys.exit("FAIL  no rider got an offer within 10 seconds")


def main() -> None:
    settings = get_settings()
    lat, lng = 30 + uuid.uuid4().int % 500 / 100, 70.0  # far from the demo data and from earlier runs
    here = {"lat": lat, "lng": lng}

    call("GET", "/health")
    call("GET", "/ready")
    call("GET", "/metrics", want=401)  # closed without its token

    body = {"riders": 2, "restaurants": 1, "customers": 1, "near": here, "rider_capacity": 2}
    actors = call("POST", "/api/eval/actors", json=body)
    customer, restaurant, riders = actors["customers"][0]["token"], actors["restaurants"][0], actors["riders"]
    admin = create_token(str(uuid.uuid4()), "admin")

    login = {"email": f"check-{uuid.uuid4().hex[:8]}@example.com", "password": uuid.uuid4().hex}
    call("POST", "/api/auth/register", want=201, json={"role": "customer", "name": "Check", **login})
    call("GET", "/api/auth/me", call("POST", "/api/auth/login", json=login)["token"])

    call("GET", "/api/restaurants", customer)
    call("GET", "/api/restaurants/{id}/menu", customer, ids={"id": restaurant["id"]})
    call("POST", "/api/restaurants/me/menu", restaurant["token"], want=201, json={"name": "Dal", "price": 99})

    body = {
        "restaurant_id": restaurant["id"],
        "items": [{"name": "Dal", "quantity": 2}],
        "drop": {"lat": lat + 0.02, "lng": lng},
    }
    order = call("POST", "/api/orders", customer, 201, json=body, headers={"Idempotency-Key": uuid.uuid4().hex})
    ids = {"id": order["id"], "order_id": order["id"]}
    call("GET", "/api/orders", customer)
    call("GET", "/api/orders/{id}", customer, ids=ids)

    call("POST", "/api/payments/mock/{order_id}/pay", customer, want=404, ids=ids)  # switched off
    data = {"order_id": order["id"], "amount": order["total"]}
    event = json.dumps({"id": uuid.uuid4().hex, "type": "payment.succeeded", "data": data}).encode()
    now = int(time.time())
    signature = hmac.new(settings.payment_webhook_secret.encode(), f"{now}.".encode() + event, hashlib.sha256)
    headers = {"X-Signature": f"t={now},v1={signature.hexdigest()}"}
    call("POST", "/api/payments/webhook", content=event, headers=headers)

    for rider in riders:
        me = {"id": rider["id"]}
        call("POST", "/api/riders/{id}/availability", rider["token"], ids=me, json={"available": True})
        call("POST", "/api/riders/{id}/location", rider["token"], ids=me, json=here)

    def move(token: str, status: str) -> None:
        call("POST", "/api/orders/{id}/status", token, ids=ids, json={"status": status})

    accept = "/api/riders/{id}/offers/{offerId}/accept"
    seen: set[str] = set()
    move(restaurant["token"], "ACCEPTED")
    move(restaurant["token"], "READY")
    rider, offer = wait_for_offer(riders, seen)
    call("GET", "/api/riders/{id}/offers", rider["token"], ids=offer)
    call("POST", "/api/riders/{id}/offers/{offerId}/reject", rider["token"], ids=offer)
    rider, offer = wait_for_offer(riders, seen)
    call("POST", accept, rider["token"], ids=offer)

    call("GET", "/api/admin/system", admin)
    call("GET", "/api/admin/delays", admin)
    call("POST", "/api/admin/orders/{id}/unassign", admin, ids=ids, json={"reason": "endpoint check"})
    rider, offer = wait_for_offer(riders, seen)
    call("POST", accept, rider["token"], ids=offer)
    move(rider["token"], "PICKED_UP")

    question = {"question": "Where is my order?", "order_id": order["id"]}
    answer = call("POST", "/api/support/ask", customer, json=question)
    print(f"      answered by {answer['source']}: {answer['answer']}")
    move(rider["token"], "DELIVERED")

    with http.stream("GET", f"/api/orders/{order['id']}/track", headers=bearer(customer)) as stream:
        events = [json.loads(line[6:]) for line in stream.iter_lines() if line.startswith("data: ")]
    delivered = bool(events) and events[-1]["status"] == "DELIVERED"
    report(stream.status_code == 200 and delivered, stream.status_code, "GET", "/api/orders/{id}/track")

    paths = http.get("/openapi.json").json()["paths"]
    missed = {(method.upper(), path) for path, methods in paths.items() for method in methods} - called
    for method, path in sorted(missed):
        print(f"FAIL  never called: {method} {path}")
    print(f"\n{len(called)} endpoints called, {failures + len(missed)} problem(s)")
    sys.exit(bool(failures or missed))


if __name__ == "__main__":
    main()
