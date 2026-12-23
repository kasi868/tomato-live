"""Test plumbing: a cuttable TCP proxy, a scriptable OpenAI-style server and an API client."""

import asyncio
import hashlib
import hmac
import itertools
import json
import socket
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx

SECRET = "whsec_test_secret"
_spots = itertools.count()


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Proxy:
    """Forwards TCP. cut() drops every connection and refuses new ones until restore()."""

    def __init__(self, host: str, port: int):
        self.target, self.port, self.up = (host, port), free_port(), True
        self.writers: set[asyncio.StreamWriter] = set()
        self.loop = asyncio.new_event_loop()
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self) -> None:
        asyncio.set_event_loop(self.loop)
        self.loop.run_until_complete(asyncio.start_server(self._client, "127.0.0.1", self.port))
        self.loop.run_forever()

    async def _client(self, reader, writer) -> None:
        if not self.up:
            writer.transport.abort()
            return
        up_reader, up_writer = await asyncio.open_connection(*self.target)
        pair = {writer, up_writer}
        self.writers |= pair

        async def pump(src, dst):
            try:
                while data := await src.read(65536):
                    dst.write(data)
                    await dst.drain()
            except OSError:
                pass
            finally:
                dst.close()

        await asyncio.gather(pump(reader, up_writer), pump(up_reader, writer))
        self.writers -= pair

    def cut(self) -> None:
        self.up = False
        self.loop.call_soon_threadsafe(lambda: [w.transport.abort() for w in list(self.writers)])

    def restore(self) -> None:
        self.up = True


class FakeLLM:
    """Speaks /chat/completions. `script` maps the request body to an assistant message."""

    def __init__(self):
        self.script = None
        self.requests: list[dict] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                outer.requests.append(body)
                message = outer.script(body) if outer.script else None
                data = json.dumps({"choices": [{"message": message}]}).encode()
                self.send_response(200 if message else 503)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *_):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}/v1"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


def tool_call(name: str, order_id: str) -> dict:
    fn = {"name": name, "arguments": json.dumps({"order_id": order_id})}
    return {
        "role": "assistant",
        "content": None,
        "tool_calls": [{"id": "c1", "type": "function", "function": fn}],
    }


def reply(*topics: str) -> dict:
    message = tool_call("reply", "")
    message["tool_calls"][0]["function"]["arguments"] = json.dumps({"topics": topics})
    return message


def spot() -> tuple[float, float]:
    """A place no other test uses, about 55 km from the next one."""
    n = next(_spots)
    return 8.0 + 0.5 * (n % 40), 70.0 + 0.5 * (n // 40)


def signed(event: dict, secret: str = SECRET, at: int | None = None) -> tuple[bytes, dict]:
    raw, t = json.dumps(event).encode(), int(time.time()) if at is None else at
    mac = hmac.new(secret.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()
    return raw, {"X-Signature": f"t={t},v1={mac}", "Content-Type": "application/json"}


def auth(actor: dict, **extra: str) -> dict:
    return {"Authorization": f"Bearer {actor['token']}", **extra}


class World:
    """A set of actors in their own area plus shorthand for the API calls."""

    def __init__(self, http: httpx.AsyncClient, at: tuple[float, float], actors: dict):
        self.http, self.at = http, at
        self.riders, self.restaurants, self.customers = (
            actors["riders"],
            actors["restaurants"],
            actors["customers"],
        )

    def point(self, dlat: float = 0, dlng: float = 0) -> dict:
        return {"lat": self.at[0] + dlat, "lng": self.at[1] + dlng}

    async def order(self, customer=0, key=None, drop=None, price=250, expect=201, **over) -> dict:
        body = {
            "restaurant_id": self.restaurants[0]["id"],
            "items": [{"name": "Test dish", "quantity": 1, "price": price}],
            "drop": drop or self.point(0.02, 0.01),
        } | over
        headers = auth(self.customers[customer], **{"Idempotency-Key": key or uuid.uuid4().hex})
        r = await self.http.post("/api/orders", json=body, headers=headers)
        assert r.status_code == expect, r.text
        return r.json()

    async def pay(self, order: dict, event_id: str | None = None, amount=None) -> httpx.Response:
        event = {
            "id": event_id or f"evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": order["id"], "amount": order["total"] if amount is None else amount},
        }
        raw, headers = signed(event)
        return await self.http.post("/api/payments/webhook", content=raw, headers=headers)

    async def set_status(self, actor: dict, order: dict, status: str) -> httpx.Response:
        return await self.http.post(f"/api/orders/{order['id']}/status", json={"status": status}, headers=auth(actor))

    async def accepted(self, **kw) -> dict:
        order = await self.order(**kw)
        assert (await self.pay(order)).status_code == 200
        assert (await self.set_status(self.restaurants[0], order, "ACCEPTED")).status_code == 200
        return order

    async def ready(self, **kw) -> dict:
        order = await self.accepted(**kw)
        assert (await self.set_status(self.restaurants[0], order, "READY")).status_code == 200
        return order

    async def ping(self, rider: dict, lat: float, lng: float, **extra) -> httpx.Response:
        return await self.http.post(
            f"/api/riders/{rider['id']}/location", json={"lat": lat, "lng": lng, **extra}, headers=auth(rider)
        )

    async def offers(self, rider: dict) -> list[dict]:
        r = await self.http.get(f"/api/riders/{rider['id']}/offers", headers=auth(rider))
        assert r.status_code == 200, r.text
        return r.json()["offers"]

    async def find_offer(self, order: dict, timeout: float = 8, riders=None) -> tuple[dict, str]:
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            for rider in riders or self.riders:
                for offer in await self.offers(rider):
                    if offer["order_id"] == order["id"]:
                        return rider, offer["offer_id"]
            await asyncio.sleep(0.05)
        raise AssertionError(f"no offer for {order['id']} within {timeout}s")

    async def accept(self, rider: dict, offer_id: str) -> httpx.Response:
        return await self.http.post(f"/api/riders/{rider['id']}/offers/{offer_id}/accept", headers=auth(rider))

    async def assigned(self, **kw) -> tuple[dict, dict]:
        order = await self.ready(**kw)
        rider, offer_id = await self.find_offer(order)
        assert (await self.accept(rider, offer_id)).status_code == 200
        return order, rider

    async def get(self, order: dict, actor: dict | None = None) -> dict:
        r = await self.http.get(f"/api/orders/{order['id']}", headers=auth(actor or self.customers[0]))
        assert r.status_code == 200, r.text
        return r.json()
