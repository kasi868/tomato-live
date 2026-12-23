"""Black-box simulator: talks only to the public HTTP API.

    python -m scripts.simulator                              # 200 orders, 100 moving riders
    python -m scripts.simulator --orders 300 --window 120    # evaluation scale
    python -m scripts.simulator --report docs/benchmark.json

Needs EVAL_ENABLED=true on the target. WEBHOOK_SECRET must match the server's."""

import argparse
import asyncio
import hashlib
import hmac
import json
import math
import os
import random
import time
import uuid
from collections import Counter, defaultdict

import httpx

PING_SECONDS = 5


def percentiles(values: list[float]) -> dict[str, float]:
    if not values:
        return {}
    v = sorted(values)
    pick = {name: v[min(len(v) - 1, int(len(v) * q))] for name, q in (("p50", 0.5), ("p95", 0.95), ("p99", 0.99))}
    return {k: round(x, 3) for k, x in (pick | {"max": v[-1]}).items()} | {"n": len(v)}


class Simulation:
    def __init__(self, args: argparse.Namespace):
        self.a = args
        limits = httpx.Limits(max_connections=400, max_keepalive_connections=200)
        self.http = httpx.AsyncClient(base_url=args.url, timeout=30, limits=limits)
        self.secret = os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
        self.api: dict[str, list[float]] = defaultdict(list)
        self.codes: Counter[str] = Counter()
        self.count: Counter[str] = Counter()
        self.ready_at: dict[str, float] = {}
        self.offered_at: dict[str, float] = {}
        self.owner: dict[str, set[str]] = defaultdict(set)
        self.holding: Counter[str] = Counter()
        self.sse_lag: list[float] = []
        self.moved_at: dict[tuple[str, float], float] = {}
        self.done = asyncio.Event()

    async def call(self, name: str, method: str, url: str, token: str | None = None, **kw) -> httpx.Response:
        headers = kw.pop("headers", {}) | ({"Authorization": f"Bearer {token}"} if token else {})
        started = time.perf_counter()
        try:
            r = await self.http.request(method, url, headers=headers, **kw)
        except httpx.HTTPError as exc:
            self.count["errors"] += 1
            self.codes[f"{name} {type(exc).__name__}"] += 1
            return httpx.Response(599, json={})
        self.api[name].append(time.perf_counter() - started)
        self.count["requests"] += 1
        if r.status_code >= 500:
            self.count["errors"] += 1
        if r.status_code >= 400:
            self.codes[f"{name} {r.status_code}"] += 1
        return r

    # --- customers and restaurants ---
    async def order(self, n: int) -> None:
        await asyncio.sleep(self.a.window * n / self.a.orders)
        customer = self.customers[n % len(self.customers)]
        shop = random.choice(self.restaurants)
        body = {
            "restaurant_id": shop["id"],
            "items": [{"name": "Thali", "quantity": random.randint(1, 3), "price": 180}],
            "drop": self.near(3000),
        }
        key = {"Idempotency-Key": uuid.uuid4().hex}
        # Every tenth order is sent twice at once, as an impatient client would.
        copies = 2 if n % 10 == 0 else 1
        replies = await asyncio.gather(
            *(
                self.call("create order", "POST", "/api/orders", customer["token"], json=body, headers=key)
                for _ in range(copies)
            )
        )
        ids = {r.json().get("id") for r in replies if r.status_code == 201}
        if len(ids) != 1:
            self.count["create_failures"] += 1
            return
        order = replies[0].json()
        self.count["created"] += 1
        if n % self.a.track_every == 0:
            self.streams.append(asyncio.create_task(self.follow(order["id"], customer["token"])))
        event = {
            "id": f"evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": order["id"], "amount": order["total"]},
        }
        raw, t = json.dumps(event).encode(), int(time.time())
        mac = hmac.new(self.secret.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()
        paid = await asyncio.gather(
            *(
                self.call(
                    "payment webhook",
                    "POST",
                    "/api/payments/webhook",
                    content=raw,
                    headers={"X-Signature": f"t={t},v1={mac}"},
                )
                for _ in range(copies)
            )
        )
        self.count["paid"] += sum(r.json().get("status") == "processed" for r in paid)
        self.count["webhook_duplicates_ignored"] += sum(r.json().get("status") == "duplicate" for r in paid)
        url = f"/api/orders/{order['id']}/status"
        await self.call("status", "POST", url, shop["token"], json={"status": "ACCEPTED"})
        await asyncio.sleep(random.uniform(0.2, 1.0) * self.a.cook)
        self.ready_at[order["id"]] = time.perf_counter()
        r = await self.call("status", "POST", url, shop["token"], json={"status": "READY"})
        self.count["ready"] += r.status_code == 200

    async def follow(self, order_id: str, token: str) -> None:
        url, headers = f"/api/orders/{order_id}/track", {"Authorization": f"Bearer {token}"}
        try:
            async with self.http.stream("GET", url, headers=headers, timeout=None) as r:
                self.count["sse_streams"] += 1
                async for line in r.aiter_lines():
                    if not line.startswith("data: "):
                        continue
                    event = json.loads(line[6:])
                    self.count["sse_events"] += 1
                    if event["type"] == "location":
                        sent = self.moved_at.get((event["rider_id"], event["location"]["lat"]))
                        if sent:
                            self.sse_lag.append(time.perf_counter() - sent)
                    if event["status"] == "DELIVERED":
                        self.count["sse_saw_delivery"] += 1
        except httpx.HTTPError:
            self.count["errors"] += 1

    # --- riders ---
    async def rider(self, me: dict) -> None:
        jobs: set[asyncio.Task] = set()
        spot = self.near(1500)
        next_ping = time.perf_counter() + random.uniform(0, PING_SECONDS)
        while not self.done.is_set():
            if time.perf_counter() >= next_ping:
                next_ping += PING_SECONDS
                spot = {
                    "lat": round(spot["lat"] + random.uniform(-4e-4, 4e-4), 7),
                    "lng": round(spot["lng"] + random.uniform(-4e-4, 4e-4), 7),
                }
                self.moved_at[me["id"], spot["lat"]] = time.perf_counter()
                await self.call("location ping", "POST", f"/api/riders/{me['id']}/location", me["token"], json=spot)
            r = await self.call("poll offers", "GET", f"/api/riders/{me['id']}/offers", me["token"])
            for offer in r.json().get("offers", []):
                if offer["offer_id"] in self.seen:
                    continue
                self.seen.add(offer["offer_id"])
                self.count["offers_seen"] += 1
                self.offered_at.setdefault(offer["order_id"], time.perf_counter())
                if random.random() < self.a.ignore:
                    self.count["offers_ignored"] += 1
                    continue
                jobs.add(asyncio.create_task(self.deliver(me, offer)))
            await asyncio.sleep(random.uniform(0.8, 1.2) * self.a.poll)
        await asyncio.gather(*jobs)

    async def deliver(self, me: dict, offer: dict) -> None:
        url = f"/api/riders/{me['id']}/offers/{offer['offer_id']}/accept"
        copies = await asyncio.gather(*(self.call("accept offer", "POST", url, me["token"]) for _ in range(2)))
        if copies[0].status_code != 200:
            return
        self.owner[offer["order_id"]].add(me["id"])
        self.holding[me["id"]] += 1
        self.count["capacity_violations_seen"] += self.holding[me["id"]] > me["capacity"]
        self.count["batched"] += copies[0].json().get("batch_id") is not None
        if self.a.hold:
            return
        status = f"/api/orders/{offer['order_id']}/status"
        for target in ("PICKED_UP", "DELIVERED"):
            await asyncio.sleep(random.uniform(0.6, 1.4) * self.a.ride / 2)
            if target == "DELIVERED":
                self.holding[me["id"]] -= 1  # before the call: the slot may be refilled at once
            r = await self.call("status", "POST", status, me["token"], json={"status": target})
            self.count[target.lower()] += r.status_code == 200

    # --- run ---
    def near(self, radius: float) -> dict[str, float]:
        angle, r = random.uniform(0, 2 * math.pi), radius * math.sqrt(random.random())
        return {
            "lat": round(self.a.lat + r * math.cos(angle) / 111_320, 7),
            "lng": round(self.a.lng + r * math.sin(angle) / (111_320 * math.cos(math.radians(self.a.lat))), 7),
        }

    async def run(self) -> dict:
        a = self.a
        body = {
            "riders": a.riders,
            "restaurants": a.restaurants,
            "customers": a.customers,
            "near": {"lat": a.lat, "lng": a.lng},
            "rider_capacity": a.capacity,
        }
        r = await self.http.post("/api/eval/actors", json=body)
        r.raise_for_status()
        actors = r.json()
        self.customers, self.restaurants = actors["customers"], actors["restaurants"]
        self.seen: set[str] = set()
        self.streams: list[asyncio.Task] = []
        started = time.perf_counter()
        riders = [asyncio.create_task(self.rider(r)) for r in actors["riders"]]
        await asyncio.gather(*(self.order(n) for n in range(a.orders)))
        created_in = time.perf_counter() - started
        deadline = time.perf_counter() + a.drain
        goal = min(self.count["ready"], a.riders * a.capacity) if a.hold else self.count["ready"]
        while (len(self.owner) if a.hold else self.count["delivered"]) < goal and time.perf_counter() < deadline:
            await asyncio.sleep(0.5)
        self.done.set()
        await asyncio.gather(*riders)
        await asyncio.sleep(1)
        for task in self.streams:
            task.cancel()
        await asyncio.gather(*self.streams, return_exceptions=True)
        await self.http.aclose()
        elapsed = time.perf_counter() - started
        c = self.count
        waits = [self.offered_at[o] - self.ready_at[o] for o in self.offered_at if o in self.ready_at]
        everything = [x for xs in self.api.values() for x in xs]
        return {
            "settings": vars(a),
            "seconds": round(elapsed, 1),
            "orders": {
                "created": c["created"],
                "created_within_seconds": round(created_in, 1),
                "paid": c["paid"],
                "assigned": len(self.owner),
                "batched": c["batched"],
                "delivered": c["delivered"],
                "pending": c["ready"] - len(self.owner),
            },
            "correctness": {
                "duplicate_assignments": sum(len(v) > 1 for v in self.owner.values()),
                "capacity_violations": c["capacity_violations_seen"],
                "duplicate_webhooks_ignored": c["webhook_duplicates_ignored"],
                "offers_left_to_expire": c["offers_ignored"],
            },
            "ready_to_first_offer_seconds": percentiles(waits),
            "sse": {
                "streams": c["sse_streams"],
                "events": c["sse_events"],
                "saw_delivery": c["sse_saw_delivery"],
                "ping_to_customer_seconds": percentiles(self.sse_lag),
            },
            "api_seconds": {k: percentiles(v) for k, v in sorted(self.api.items())} | {"all": percentiles(everything)},
            "requests_per_second": round(c["requests"] / elapsed, 1),
            "error_rate": round(c["errors"] / max(1, c["requests"]), 5),
            "non_2xx": dict(self.codes),
        }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--url", default="http://localhost:8000")
    p.add_argument("--orders", type=int, default=200)
    p.add_argument("--riders", type=int, default=100)
    p.add_argument("--restaurants", type=int, default=10)
    p.add_argument("--customers", type=int, default=200)
    p.add_argument("--capacity", type=int, default=2)
    p.add_argument("--window", type=float, default=60, help="seconds over which orders arrive")
    p.add_argument("--cook", type=float, default=5, help="up to this many seconds from ACCEPTED to READY")
    p.add_argument("--ride", type=float, default=20, help="average seconds from accept to delivery")
    p.add_argument("--hold", action="store_true", help="riders accept but never deliver: the excess must queue")
    p.add_argument("--ignore", type=float, default=0.05, help="share of offers riders let expire")
    p.add_argument("--poll", type=float, default=0.5, help="seconds between a rider's offer polls")
    p.add_argument("--track-every", type=int, default=4, help="every n-th order has a live tracking client")
    p.add_argument("--drain", type=float, default=150, help="seconds to finish after the last order")
    p.add_argument("--lat", type=float, default=17.385)
    p.add_argument("--lng", type=float, default=78.4867)
    p.add_argument("--report", help="also write the JSON report here")
    args = p.parse_args()
    report = json.dumps(asyncio.run(Simulation(args).run()), indent=2)
    print(report)
    if args.report:
        with open(args.report, "w") as f:
            f.write(report + "\n")


if __name__ == "__main__":
    main()
