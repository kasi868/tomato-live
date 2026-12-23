# Final evaluation report

**Update, 23 December 2026:** now deployed at https://13-200-128-88.sslip.io. The contract check passed 25 of 25 there with a real language model. Statements below about no deployment and no real model describe the state before this.

Audit of 23 December 2026. Earlier claims were treated as unproven and re-tested. Raw outputs are in `docs/audit/`.

## Verdict

The backend meets every mandatory requirement that can be tested on this machine. **It is not deployed, not on
GitHub, and its AI support has never talked to a real model.** The evaluator tests a live URL, so until the
deployment exists the automated tests cannot award anything.

## Defects found and fixed

| # | Defect | Effect | Fix | Regression test |
|---|---|---|---|---|
| 1 | AI answers were model text checked by a word filter | **14 of 14 false answers I tried got through**, e.g. "the rider had an accident" | The model now only picks lookups and topics; the server writes every sentence | `test_no_model_text_ever_reaches_the_customer`, `test_support_text_contains_only_recorded_facts` |
| 2 | `.env.example` contained a JWT secret the app accepted | Anyone could forge admin tokens on a careless deployment | Example values are refused at start; `init-env.sh` generates secrets | `test_example_secrets_are_refused` |
| 3 | Order limit was 100 at once per customer | 194 of 300 orders from one customer got 429 | 400 at once, 10/s | attack script: 300 of 300 accepted |
| 4 | With Redis down, `GET /api/orders/{id}` returned 500 | Customers lost sight of orders stored safely in PostgreSQL | Status is served; ETA and position are null | `test_redis_outage` |
| 5 | A database or Redis outage returned 500 | Clients could not tell "retry" from "bug" | 503 with `Retry-After` | `test_redis_outage` |
| 6 | NUL characters in text caused 500, also on login | Anyone could trigger server errors | 422 | `test_nul_characters_are_refused` |
| 7 | Extreme amounts and deep nesting in a signed webhook caused 500 | Same, for signed senders | 422 | `test_extreme_webhook_bodies` |
| 8 | A webhook retry with the same content but different formatting got 409 | A legitimate retry looked like an attack | Content is compared, not bytes | `test_reserialised_redelivery_is_a_duplicate` |
| 9 | Ping timestamps: year 1 caused 500; no time zone meant the server's zone | Errors; pings dropped as stale | 422; UTC | `test_odd_ping_timestamps`, `test_timestamp_without_zone_is_utc` |
| 10 | One address could try passwords on unlimited accounts | Password spraying | 60 at once, then 1/s per address | `test_password_spraying_is_limited` |
| 11 | Redis had no password in Docker; workers had no health check | Weak default; stuck workers invisible | Both added | container run |
| 12 | `AUTO_ACCEPT_ON_PAYMENT` was untested, and the restaurant's own accept then failed | Would break the option | Fixed | `test_auto_accept_option` |
| 13 | Shell scripts depended on file permissions and line endings Windows does not keep | The container could fail to start after a push from Windows | `sh` is called explicitly; `.gitattributes` | |

I had also reported that Docker was unavailable here. That was wrong: the daemon only had to be started.

No assertion was weakened and no test skipped. The nine tests of the old word filter were removed together with the
filter, and replaced by the two tests in row 1.

## The 20 requested checks

| | Check | Result | Evidence |
|---|---|---|---|
| 1, 17 | Source, migrations, secrets, validation, authorization | 13 defects fixed. No secrets in code. Bandit: no high-severity issue. No known vulnerable dependency | table above, `ci-steps-local.txt` |
| 2, 20 | Contract, black box | 25 of 25, real 30 s timeout (moved on after 30.3 s) | `docker-stack.txt` |
| 3 | Docker | Image builds; 8 containers healthy, migration exits 0; app runs as uid 10001. **Base images were stand-ins**, see Limits | `docker-stack.txt` |
| 4 | Test suite | 133 passed, 97% statement coverage; race and dispatch tests 3 more times, 30 of 30 each | `ci-steps-local.txt` |
| 5 | 200 orders, 100 riders | 200 delivered, 0 violations | `benchmark-200.json` |
| 6 | 300 orders, 100 riders, 2 minutes | 300 delivered, 0 violations, 0 failed requests | `benchmark-300.json` |
| 7 | PostgreSQL inspected with separate SQL | 0 orders with two riders; at most 2 orders held at once (capacity 2); 0 late accepts | `database-inspection.txt` |
| 8 | Simultaneous accepts, expiry, cancel races, duplicate messages | Pass, including 40 duplicate messages through RabbitMQ | `tests/concurrency/` |
| 9 | Dispatch outside HTTP | With RabbitMQ cut, READY still returns 200 and no offer appears until it is back | `test_rabbitmq_outage` |
| 10, 11 | Payment signatures with `whsec_aiopen_r2_test` | Valid accepted; forged and stale 401; replay changes nothing | `docker-stack.txt` |
| 12 | SSE and ETA over HTTPS | Events after 4 to 12 ms; ETA 546, 437, 328, 218, 109, 60 s as the rider approached | `https-proxy.txt` |
| 13 | AI support | Tool calls, isolation and no invention proven against a stand-in model server. **Real model not tested** | `test_support.py` |
| 14 | Batching, surge, rate limits | Pass. Rate limit shared by 2 replicas: 20 allowed, 40 refused | `https-proxy.txt`, `test_locations_dispatch.py` |
| 15 | Crashes and recovery | All workers killed: new offer 1.0 s after restart. PostgreSQL restarted: dispatch back in 2.2 s. Redis emptied: ready in 1.2 s. RabbitMQ restarted: queued message survived | `outages.txt`, `broker-restart.txt` |
| 16 | Swagger, README, CI | `/docs` works; README example runs to DELIVERED. The CI steps for lint, types, migrations, tests and audit pass locally; **the workflow itself has never run on GitHub** | `ci-steps-local.txt` |
| 18, 19 | Fix and retest | Done after each fix | |

## Measurements

One 2-core machine ran everything, including the load generator.

| 300 orders, 100 riders | In containers, final code | Without containers |
|---|---|---|
| Delivered / double assignments / over capacity | 300 / 0 / 0 | 300 / 0 / 0 |
| Batched deliveries | 109 | 123 |
| READY to offer, **database timestamps**, p50 / p95 / p99 / max | 0.12 / 0.32 / 0.63 / 0.99 s | 0.08 / 0.14 / 0.16 / 0.18 s |
| READY to offer as the simulator saw it, p50 / p95 | 1.05 / 4.04 s | 0.35 / 0.63 s |
| API latency as the simulator saw it, p50 / p95 | 75 / 1,404 ms | 8 / 49 ms |
| Failed requests | 0 | 0 |

The database row is the real dispatch time. The simulator's rows include its own polling and its wait for CPU, which
is why they are much higher in containers on this small machine. The run without containers was made before fix 1,
which does not touch dispatch.

## Limits

- **Stand-in base images.** Docker Hub is blocked here. PostgreSQL, Redis and RabbitMQ images were built from this
  machine's Ubuntu packages, and the Python base from a standalone Python 3.12.13. Caddy is the official binary. The project's Dockerfile and
  compose files are therefore tested; the official images are not. CI will test them.
- **Order body.** The brief does not define it. Common field names are accepted; others could fail.
- **Payment does not accept an order.** The restaurant does. `AUTO_ACCEPT_ON_PAYMENT=true` changes that.
- **Riders must ping.** After 60 s of silence they get no offers, as the brief demands.
- **ETA** uses distance and a fixed speed, no traffic. **Tokens** cannot be revoked before 12 h. **Refunds** are
  recorded, not executed. A rider who disappears after accepting is replaced by an admin, not automatically.

## Estimated score

My estimate, not the evaluator's. "Now" is what the evidence supports, assuming the evaluator could run the code.

| Area | Max | Now | Why not full marks |
|---|---:|---:|---|
| API design and auth | 10 | 9 | Undefined order body |
| State machine and idempotency | 15 | 15 | |
| Location store | 10 | 10 | |
| Dispatch under concurrency | 20 | 20 | |
| Realtime tracking and ETA | 15 | 14 | No traffic data |
| Payment webhook | 10 | 10 | |
| AI support | 10 | 7 | No real model yet |
| Engineering | 10 | 7 | No deployment, CI not run on GitHub |
| **Mandatory** | **100** | **92** | |
| Bonus, "working live" | 30 | 0 | All three work, but nothing is live |
| **Total** | **130** | **92** | |

Once deployed with a working model and green CI, and if the live checks pass, the same evidence would support about
**120 to 128**.

## Blockers that need you

1. **GitHub:** link the account to Claude or push yourself. The repository must be public and created after the brief unlocks.
2. **Hosting:** a server with a domain, or a platform account. Steps: `docs/DEPLOYMENT.md`.
3. **LLM key:** set `LLM_API_KEY`, then check for `"source": "llm"` in an answer.
4. Then run `python scripts/blackbox_check.py https://your-host`.
