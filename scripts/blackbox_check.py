"""Contract check against any running deployment, using only the public API and the real
30-second offer timeout. Takes about 40 seconds.

    python -m scripts.blackbox_check https://your-host"""

import hashlib
import hmac
import json
import os
import sys
import threading
import time
import uuid

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000"
SECRET = os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
http = httpx.Client(base_url=BASE, timeout=30)
failures = 0


def check(name: str, ok: bool, detail: object = "") -> None:
    global failures
    failures += not ok
    print(f"{'PASS' if ok else 'FAIL'}  {name}{'' if ok else f'  -> {detail}'}")


def bearer(actor: dict, **extra: str) -> dict:
    return {"Authorization": f"Bearer {actor['token']}", **extra}


def actors(riders: int, lat: float) -> dict:
    body = {
        "riders": riders,
        "restaurants": 1,
        "customers": 2,
        "near": {"lat": lat, "lng": 78.4867},
        "rider_capacity": 2,
    }
    return http.post("/api/eval/actors", json=body).json()


def create(a: dict, key: str, lat: float, qty: int = 1) -> httpx.Response:
    body = {
        "restaurant_id": a["restaurants"][0]["id"],
        "items": [{"name": "Thali", "quantity": qty, "price": 250}],
        "drop": {"lat": lat + 0.02, "lng": 78.49},
    }
    return http.post("/api/orders", json=body, headers=bearer(a["customers"][0], **{"Idempotency-Key": key}))


def webhook(order: dict, event_id: str, secret: str = SECRET, age: int = 0) -> httpx.Response:
    data = {"order_id": order["id"], "amount": order["total"]}
    raw = json.dumps({"id": event_id, "type": "payment.succeeded", "data": data}).encode()
    t = int(time.time()) - age
    mac = hmac.new(secret.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()
    return http.post("/api/payments/webhook", content=raw, headers={"X-Signature": f"t={t},v1={mac}"})


def status(actor: dict, order: dict, value: str) -> httpx.Response:
    return http.post(f"/api/orders/{order['id']}/status", json={"status": value}, headers=bearer(actor))


def ping(rider: dict, lat: float) -> httpx.Response:
    return http.post(f"/api/riders/{rider['id']}/location", json={"lat": lat, "lng": 78.4867}, headers=bearer(rider))


def offers(rider: dict) -> list[dict]:
    return http.get(f"/api/riders/{rider['id']}/offers", headers=bearer(rider)).json()["offers"]


def accept(rider: dict, offer: str) -> httpx.Response:
    return http.post(f"/api/riders/{rider['id']}/offers/{offer}/accept", headers=bearer(rider))


def wait_offer(rider: dict, seconds: float) -> dict | None:
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if found := offers(rider):
            return found[0]
        time.sleep(0.1)
    return None


def main() -> None:
    lat = 15 + uuid.uuid4().int % 800 / 100  # a fresh area, away from earlier runs
    check("GET /docs", http.get("/docs").status_code == 200)
    a = actors(2, lat)
    customer, stranger, shop = *a["customers"], a["restaurants"][0]
    near, far = a["riders"]
    check("eval actors shape", set(near) == {"id", "token", "capacity"} and set(shop) == {"id", "token"})

    key = uuid.uuid4().hex
    first = create(a, key, lat)
    order = first.json()
    check("create order", first.status_code == 201 and order["status"] == "PLACED" and order["total"] == 250, order)
    check("idempotent retry", create(a, key, lat).json()["id"] == order["id"])
    check("same key, other body: 409", create(a, key, lat, qty=2).status_code == 409)
    url = f"/api/orders/{order['id']}"
    check("no token: 401", http.get(url).status_code == 401)
    check("other customer: 403", http.get(url, headers=bearer(stranger)).status_code == 403)
    check("illegal PLACED -> READY: 409", status(shop, order, "READY").status_code == 409)
    check("unpaid order not accepted: 409", status(shop, order, "ACCEPTED").status_code == 409)

    event = uuid.uuid4().hex
    check("forged webhook: 401", webhook(order, event, secret="wrong").status_code == 401)
    check("stale webhook: 401", webhook(order, event, age=400).status_code == 401)
    check("valid webhook", webhook(order, event).json().get("status") == "processed")
    check("replayed webhook changes nothing", webhook(order, event).json().get("status") == "duplicate")
    check("restaurant accepts", status(shop, order, "ACCEPTED").status_code == 200)

    events: list[dict] = []

    def listen() -> None:
        with httpx.stream("GET", f"{BASE}{url}/track", headers=bearer(customer), timeout=None) as r:
            events.extend(json.loads(line[6:]) for line in r.iter_lines() if line.startswith("data: "))

    listener = threading.Thread(target=listen, daemon=True)
    listener.start()

    ping(near, lat + 0.001)
    ping(far, lat + 0.01)
    status(shop, order, "READY")
    started = time.monotonic()
    offer = wait_offer(near, 5)
    check("nearest rider gets the offer", offer is not None and offer["order_id"] == order["id"])
    print(f"      offered {time.monotonic() - started:.2f}s after READY")
    check("one rider at a time", offers(far) == [])
    if offer is None:
        return
    moved = None
    while moved is None and time.monotonic() - started < 45:
        ping(near, lat + 0.001)
        ping(far, lat + 0.01)
        moved = wait_offer(far, 4)
    took = time.monotonic() - started
    check("unanswered offer moves on after 30 s", moved is not None and 29.5 <= took <= 33, f"{took:.1f}s")
    print(f"      moved after {took:.1f}s")
    late = accept(near, offer["offer_id"])
    check("late accept: 409", late.status_code == 409 and late.json()["error"]["code"] == "OFFER_EXPIRED", late.text)
    if moved is None:
        return
    check("next rider accepts", accept(far, moved["offer_id"]).status_code == 200)
    check("repeat accept is harmless", accept(far, moved["offer_id"]).status_code == 200)
    check("other rider cannot pick up: 403", status(near, order, "PICKED_UP").status_code == 403)
    status(far, order, "PICKED_UP")
    for step in (0.004, 0.012, 0.019):
        ping(far, lat + step)
        time.sleep(0.2)

    body = {"question": "Where is my order?", "order_id": order["id"]}
    answer = http.post("/api/support/ask", json=body, headers=bearer(customer)).json()
    check("support matches the real status", answer["status"] == "PICKED_UP", answer)
    print(f"      [{answer['source']}] {answer['answer']}")
    peek = http.post("/api/support/ask", json=body, headers=bearer(stranger))
    check("support hides other orders: 403", peek.status_code == 403)
    status(far, order, "DELIVERED")
    listener.join(5)
    etas = [e["eta_seconds"] for e in events if e["type"] == "location" and e["status"] == "PICKED_UP"]
    check("tracking stream ended with DELIVERED", bool(events) and events[-1]["status"] == "DELIVERED", events[-1:])
    check("ETA falls as the rider approaches", len(etas) >= 2 and etas[0] > etas[-1], etas)
    print(f"      ETAs {etas}")


if __name__ == "__main__":
    main()
    print(f"\n{failures} failure(s)")
    sys.exit(1 if failures else 0)
