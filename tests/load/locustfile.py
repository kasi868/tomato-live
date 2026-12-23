"""Rider ping load, the hottest path. Needs EVAL_ENABLED=true.

    locust -f tests/load/locustfile.py --headless -u 100 -r 50 -t 30s --host http://localhost:8000

Each simulated user stands for many riders: it cycles through its own set, so per-rider rate
limits are respected while the server sees the aggregate rate."""

import itertools
import random

from locust import FastHttpUser, constant, task

NEAR = {"lat": 17.385, "lng": 78.4867}


class PingUser(FastHttpUser):
    wait_time = constant(0)

    def on_start(self) -> None:
        riders = self.client.post("/api/eval/actors", json={"riders": 50, "near": NEAR}).json()["riders"]
        self.riders = itertools.cycle(riders)

    @task
    def ping(self) -> None:
        rider = next(self.riders)
        self.client.post(
            f"/api/riders/{rider['id']}/location",
            json={k: v + random.uniform(-0.01, 0.01) for k, v in NEAR.items()},
            headers={"Authorization": f"Bearer {rider['token']}"},
            name="/api/riders/{id}/location",
        )
