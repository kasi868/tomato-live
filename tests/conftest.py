"""Runs the real system: 2 API processes and 2 worker processes against PostgreSQL, Redis and
RabbitMQ, with Redis and RabbitMQ reached through proxies that tests can cut."""

import asyncio
import os
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import pytest

from tests.harness import SECRET, FakeLLM, Proxy, World, free_port, spot

ROOT = Path(__file__).parent.parent
REDIS_DIRECT = os.getenv("TEST_REDIS_URL", "redis://localhost:6379/1")
RABBIT_DIRECT = os.getenv("TEST_RABBITMQ_URL", "amqp://tomato:tomato@localhost:5672/")


def through(proxy_url: str, port: int) -> str:
    parts = urlsplit(proxy_url)
    login = f"{parts.username}:{parts.password}@" if parts.username else ""
    return urlunsplit((parts.scheme, f"{login}127.0.0.1:{port}", parts.path, "", ""))


redis_proxy = Proxy(urlsplit(REDIS_DIRECT).hostname, urlsplit(REDIS_DIRECT).port or 6379)
rabbit_proxy = Proxy(urlsplit(RABBIT_DIRECT).hostname, urlsplit(RABBIT_DIRECT).port or 5672)
fake_llm = FakeLLM()

ENV = {
    "DATABASE_URL": os.getenv("TEST_DATABASE_URL", "postgresql+asyncpg://tomato:tomato@localhost:5432/tomato_test"),
    "REDIS_URL": through(REDIS_DIRECT, redis_proxy.port),
    "RABBITMQ_URL": through(RABBIT_DIRECT, rabbit_proxy.port),
    "QUEUE_PREFIX": f"test-{os.getpid()}",
    "JWT_SECRET": "test-secret-test-secret-test-secret-test",
    "PAYMENT_WEBHOOK_SECRET": SECRET,
    "EVAL_ENABLED": "true",
    "OFFER_TTL_SECONDS": "3",
    "SSE_HEARTBEAT_SECONDS": "1",
    "METRICS_TOKEN": "metrics-test",
    "LLM_API_KEY": "",
    "DB_POOL_SIZE": "10",
    "PYTHONPATH": str(ROOT),
}
os.environ.update(ENV)  # before any app import, so in-process service calls use the test stack


def launch(*args: str, **env: str) -> subprocess.Popen:
    runner = [sys.executable, "-m"]
    if os.getenv("COVER"):
        runner += ["coverage", "run", "-p", "-m"]
    log = open(f"/tmp/tomato-test-{args[0]}-{time.time_ns()}.log", "w")  # noqa: SIM115
    return subprocess.Popen([*runner, *args], cwd=ROOT, env=os.environ | ENV | env, stdout=log, stderr=log)


def worker(*roles: str) -> subprocess.Popen:
    return launch("app.workers.run", *roles)


def stop(*processes: subprocess.Popen) -> None:
    for p in processes:
        p.terminate()
    for p in processes:
        try:
            p.wait(15)
        except subprocess.TimeoutExpired:
            p.kill()


@pytest.fixture(scope="session")
def stack():
    import redis as sync_redis

    from app.models import Base

    sync_redis.from_url(REDIS_DIRECT).flushdb()

    async def reset():
        from sqlalchemy import text
        from sqlalchemy.ext.asyncio import create_async_engine

        engine = create_async_engine(ENV["DATABASE_URL"])
        async with engine.begin() as db:
            await db.execute(text("DROP SCHEMA public CASCADE"))
            await db.execute(text("CREATE SCHEMA public"))
        await engine.dispose()

    asyncio.run(reset())
    assert Base.metadata.tables
    subprocess.run([sys.executable, "-m", "alembic", "upgrade", "head"], cwd=ROOT, check=True)
    ports = free_port(), free_port()
    llm = {"LLM_API_KEY": "stub", "LLM_BASE_URL": fake_llm.url, "LLM_TIMEOUT_SECONDS": "2"}
    serve = ("uvicorn", "app.main:app", "--no-access-log", "--timeout-graceful-shutdown", "3", "--port")
    processes = [
        launch(*serve, str(ports[0]), MOCK_PAYMENTS_ENABLED="true",
               MOCK_PAYMENTS_WEBHOOK_URL=f"http://127.0.0.1:{ports[1]}/api/payments/webhook"),
        launch(*serve, str(ports[1]), **llm),
        worker(),
        worker("dispatch", "expiry", "outbox"),
    ]  # fmt: skip
    import httpx

    urls = [f"http://127.0.0.1:{p}" for p in ports]
    deadline = time.time() + 40
    while True:
        try:
            if all(httpx.get(f"{u}/ready").status_code == 200 for u in urls):
                break
        except httpx.HTTPError:
            pass
        assert time.time() < deadline, "stack did not start; see /tmp/tomato-test-*.log"
        time.sleep(0.2)
    yield urls
    stop(*processes)


@pytest.fixture(scope="session")
async def http(stack):
    import httpx

    limits = httpx.Limits(max_connections=200)
    async with httpx.AsyncClient(base_url=stack[0], timeout=30, limits=limits) as client:
        yield client


@pytest.fixture(scope="session")
async def http2(stack):
    """A second API instance (this one has a language model configured)."""
    import httpx

    async with httpx.AsyncClient(base_url=stack[1], timeout=30) as client:
        yield client


@pytest.fixture
def world(http):
    async def build(riders=1, restaurants=1, customers=1, capacity=2, at=None) -> World:
        at = at or spot()
        body = {
            "riders": riders,
            "restaurants": restaurants,
            "customers": customers,
            "near": {"lat": at[0], "lng": at[1]},
            "rider_capacity": capacity,
        }
        r = await http.post("/api/eval/actors", json=body)
        assert r.status_code == 200, r.text
        return World(http, at, r.json())

    return build


@pytest.fixture
async def sql(stack):
    from sqlalchemy import text

    from app.infrastructure.database import session

    async def run(query: str, **params):
        async with session() as db, db.begin():
            result = await db.execute(text(query), params)
            return result.all() if result.returns_rows else None

    return run


@pytest.fixture
async def redis_direct(stack):
    import redis.asyncio as aioredis

    client = aioredis.from_url(REDIS_DIRECT, decode_responses=True)
    yield client
    await client.aclose()


@pytest.fixture
def outage():
    yield {"redis": redis_proxy, "rabbit": rabbit_proxy}
    redis_proxy.restore()
    rabbit_proxy.restore()


@pytest.fixture
def llm():
    fake_llm.requests.clear()
    yield fake_llm
    fake_llm.script = None


@pytest.fixture(autouse=True, scope="session")
async def invariants(stack):
    """After the whole suite, whatever the tests did, the books must balance."""
    yield
    from app.infrastructure.database import close_db
    from app.infrastructure.redis import close_redis
    from scripts.audit import violations

    found = await violations()
    await close_db()
    await close_redis()
    assert not any(found.values()), found
