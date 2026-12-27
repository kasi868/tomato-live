# Tomato Live

**Live:** https://13-200-128-88.sslip.io/docs

Order dispatch and live tracking for food delivery. When food is ready, the nearest free rider gets
an offer within a second. No order goes to two riders, no rider exceeds capacity, and the customer
watches the rider move with an ETA that updates.

Python 3.12 · FastAPI · PostgreSQL 16 · Redis 7 · RabbitMQ · SQLAlchemy 2.0 async · Alembic

**More:** [walkthrough answers](docs/WALKTHROUGH.md) · [deployment](docs/DEPLOYMENT.md) ·
[final evaluation report](FINAL_EVALUATION_REPORT.md)

## Demo logins

Live API: https://13-200-128-88.sslip.io/docs

| Role | Email | Password |
|---|---|---|
| Customer | customer@tomato.demo | TomatoDemo2026 |
| Restaurant | restaurant@tomato.demo | TomatoDemo2026 |
| Rider | rider@tomato.demo | TomatoDemo2026 |
| Admin | admin@tomato.demo | in the submission form, because an admin can cancel any order |

Log in with `POST /api/auth/login`, then paste the token under **Authorize**. Test data only.

Check the live server end to end (about 40 s, needs only `pip install httpx`):

```bash
python scripts/blackbox_check.py https://13-200-128-88.sslip.io
```

## Run it

```bash
sh scripts/init-env.sh --eval    # writes .env with random secrets and the assessment settings
                              # (leave out --eval for anything else)
docker compose up --build     # API on http://localhost:8000, docs at /docs
```

Without Docker, with PostgreSQL, Redis and RabbitMQ running locally:

```bash
python3.12 -m venv .venv && . .venv/bin/activate && pip install -r requirements-dev.txt
sh scripts/init-env.sh --eval    # then set the three URLs in .env for your local services
sh scripts/start.sh              # migrations, API and all workers
```

Check any running instance through its public API (about 40 s, uses the real 30 s offer timeout):

```bash
python scripts/blackbox_check.py http://localhost:8000
```

Call every endpoint once, following one order from checkout to delivery (a few seconds, run on the server):

```bash
docker compose exec -T api python -m scripts.check_endpoints https://your-host
```

## Architecture

One codebase, two kinds of process: stateless API instances and workers. Each scales on its own.

```mermaid
flowchart LR
  C[Customer] & S[Restaurant] & R[Rider] --> API[FastAPI instances]
  P[Payment provider] -- signed webhook --> API
  API -- "order + outbox row, one transaction" --> PG[(PostgreSQL)]
  R -- "ping every 5 s" --> API -- "one Lua call" --> RD[(Redis)]
  PG --> OB[Outbox worker]
  OB -- "dispatch, confirmed" --> MQ[[RabbitMQ]]
  OB -- "status events" --> RD
  MQ --> DW[Dispatch workers]
  DW -- nearest riders --> RD
  DW -- "offer + capacity, row locks" --> PG
  EX[Expiry worker] -- "expired offers, retries" --> PG
  RD -- "Pub/Sub + Streams" --> API -- SSE --> C
```

| Part | Where |
|---|---|
| Routes (validation, auth, no logic) | `app/api/` |
| Business rules, transactions, locks | `app/services/` |
| Outbox, dispatch, expiry, offline sweep | `app/workers/` |
| Support agent, tools, delay classifier | `app/ai/` |
| Schema and invariants | `app/models/`, `migrations/` |

There is no separate repository layer: the queries that matter are inseparable from the locks around
them, so they live together in the services.

### Data model

```mermaid
erDiagram
  users ||--o| restaurants : "is a"
  users ||--o| riders : "is a"
  users ||--o{ orders : places
  users ||--o{ idempotency_records : "keys of"
  restaurants ||--o{ menu_items : sells
  restaurants ||--o{ orders : prepares
  orders ||--o{ order_status_history : logs
  orders ||--o| payments : "paid by"
  orders ||--o{ delivery_offers : "offered as"
  riders ||--o{ delivery_offers : receives
  delivery_offers ||--|| capacity_reservations : holds
  delivery_offers ||--o| rider_assignments : becomes
  riders ||--o{ rider_assignments : carries
  riders { int capacity
           int active_load "0..capacity"
           bool is_available }
  orders { text status
           bigint total_minor "paise"
           timestamptz next_dispatch_at "set only while waiting"
           int version }
  delivery_offers { text status
                    timestamptz expires_at }
```

Also: `payment_webhook_events` (every signed event and its outcome), `outbox`, `processed_messages`,
`audit_logs`.

**Rules the database itself enforces**, whatever the code does:

| Invariant | Constraint |
|---|---|
| One pending offer per order | `uq_offer_pending_order` (partial unique) |
| One live assignment per order | `uq_assignment_active_order` (partial unique) |
| One live capacity slot per order | `uq_reservation_live_order` (partial unique) |
| Rider load within capacity | `ck_riders_load` |
| Nothing past PLACED unless paid | `ck_orders_paid` |
| Nothing picked up without a rider | `ck_orders_rider` |
| One payment per order, one row per event | unique keys |

## API

Interactive docs: `/docs`. Send `Authorization: Bearer <token>`. Every error looks like this:

```json
{"error": {"code": "OFFER_EXPIRED", "message": "This offer expired and moved to another rider", "details": {}}}
```

| Method and path | Who | Notes |
|---|---|---|
| `POST /api/auth/register`, `/login` | anyone | customer, restaurant or rider; admins via `scripts/seed.py` |
| `POST /api/orders` | customer | `Idempotency-Key` required |
| `GET /api/orders/{id}` | owner, assigned or offered rider, admin | includes ETA and history |
| `POST /api/orders/{id}/status` | see below | `{"status": "READY"}` |
| `GET /api/orders/{id}/track` | same as GET | Server-Sent Events |
| `POST /api/payments/webhook` | provider | signed |
| `POST /api/riders/{id}/location` | that rider | `{"lat", "lng"}`, optional `timestamp`, `heading`, `speed` |
| `GET /api/riders/{id}/offers` | that rider | `{"offers": [{"offer_id", "order_id"}]}` |
| `POST /api/riders/{id}/offers/{offerId}/accept`, `/reject` | that rider | 409 once expired |
| `POST /api/riders/{id}/availability` | that rider | on or off duty |
| `POST /api/support/ask` | any signed-in user | about orders they can see |
| `GET /api/restaurants`, `/{id}/menu`, `POST /me/menu` | signed-in, restaurant | menus |
| `GET /api/admin/delays`, `/system`, `POST /api/admin/orders/{id}/unassign` | admin | ops |
| `POST /api/eval/actors` | open | exists only when `EVAL_ENABLED=true` |
| `GET /health`, `/ready`, `/metrics` | open, open, metrics token | |

### Order states

`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`. The restaurant accepts (only after payment) and
marks ready; the assigned rider picks up and delivers. Anything else is `409 ILLEGAL_TRANSITION`.

**Cancellation:** the customer while PLACED; the restaurant or an admin until pickup; nobody after. A
paid order that is cancelled is marked `REFUND_DUE`.

### A complete order

```bash
API=http://localhost:8000
A=$(curl -s $API/api/eval/actors -H 'content-type: application/json' \
  -d '{"riders":1,"restaurants":1,"customers":1,"near":{"lat":17.385,"lng":78.4867},"rider_capacity":2}')
get() { echo "$A" | python3 -c "import json,sys; print(json.load(sys.stdin)$1)"; }
CUST=$(get "['customers'][0]['token']"); SHOP=$(get "['restaurants'][0]['token']")
SHOP_ID=$(get "['restaurants'][0]['id']"); RIDER=$(get "['riders'][0]['token']"); RIDER_ID=$(get "['riders'][0]['id']")

ORDER=$(curl -s $API/api/orders -H "authorization: Bearer $CUST" -H 'idempotency-key: demo-1' \
  -H 'content-type: application/json' -d "{\"restaurant_id\":\"$SHOP_ID\",
  \"items\":[{\"name\":\"Paneer Biryani\",\"quantity\":2}],\"drop\":{\"lat\":17.40,\"lng\":78.49}}")
ID=$(echo "$ORDER" | python3 -c "import json,sys; print(json.load(sys.stdin)['id'])")

# Sign a payment event exactly as the provider does
BODY="{\"id\":\"evt_$ID\",\"type\":\"payment.succeeded\",\"data\":{\"order_id\":\"$ID\",\"amount\":500}}"
T=$(date +%s); SIG=$(printf '%s.%s' "$T" "$BODY" | openssl dgst -sha256 -hmac whsec_aiopen_r2_test | sed 's/.*= //')
curl -s $API/api/payments/webhook -H "x-signature: t=$T,v1=$SIG" -d "$BODY"

status() { curl -s $API/api/orders/$ID/status -H "authorization: Bearer $1" -H 'content-type: application/json' -d "{\"status\":\"$2\"}"; }
status $SHOP ACCEPTED; status $SHOP READY; sleep 1
OFFER=$(curl -s $API/api/riders/$RIDER_ID/offers -H "authorization: Bearer $RIDER" | python3 -c "import json,sys; print(json.load(sys.stdin)['offers'][0]['offer_id'])")
curl -s -X POST $API/api/riders/$RIDER_ID/offers/$OFFER/accept -H "authorization: Bearer $RIDER"
status $RIDER PICKED_UP; status $RIDER DELIVERED
```

**Items:** name a dish by `menu_item_id` or menu name; the menu price always wins. Off-menu items with a
client `price` are accepted only when `EVAL_ENABLED=true`, because a tester cannot know our menus. `drop`
may be left out if the customer has a saved address.

### Payment webhook

`X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`

| Case | Reply |
|---|---|
| First valid delivery | 200 `processed` |
| Same event again | 200 `duplicate`, nothing changes |
| Different event for a paid order | 200 `already_paid`, recorded for refund |
| Order already cancelled | 200 `refund_due` |
| Forged, malformed or older than 300 s | 401 |
| Same event id, different body | 409 |
| Wrong amount | 422 |

`MOCK_PAYMENTS_ENABLED=true` adds `POST /api/payments/mock/{order_id}/pay`, which sends a really signed
webhook over HTTP.

### Live tracking

```bash
curl -N $API/api/orders/$ID/track -H "authorization: Bearer $CUST"
```

```
id: 1797998824231-0
data: {"type": "location", "order_id": "…", "status": "PICKED_UP", "rider_id": "…",
       "location": {"lat": 17.39, "lng": 78.488}, "eta_seconds": 420, "version": 6, "timestamp": "…"}
```

`type` is `snapshot`, `payment`, `status`, `assigned`, `unassigned`, `location` or `eta`. Events use the
default SSE event name, so `EventSource.onmessage` works; browsers pass the token as `?token=`.
Reconnecting with `Last-Event-ID` replays what was missed, then sends a snapshot. The stream closes
after DELIVERED or CANCELLED, when the token expires, or when a rider loses the order.

**ETA** = distance × 1.35 (road factor) ÷ 5.5 m/s, at least 60 s per leg, plus 90 s per stop. Before
assignment it includes cooking time left and an allowance for finding a rider. With two orders on board
it follows the actual stop order. It is `null` when there is no honest number.

### Support

`POST /api/support/ask` with `{"question": "Why is it late?", "order_id": "…"}` (without an id: your latest
order). The model looks data up through tool calls and chooses which topics to answer; the server writes every
sentence from the database, so a model cannot invent anything. The answer also carries `topics`, `status`,
`eta_seconds`, `is_late`, `delay_reason`, `tools_used` and `source`: `llm` when a model interpreted the
question, `deterministic_fallback` when keyword rules did. Set `LLM_API_KEY`, `LLM_BASE_URL` and `LLM_MODEL` for any OpenAI-compatible
provider that supports tools. The model gets 12 seconds in total (`LLM_TIMEOUT_SECONDS`); after that
the keyword rules answer.

## Bonus features

**Batching** (`batching_service.py`). A rider who has not yet collected an order can take a second when
the restaurants are within 1 km, the drops are close or in the same direction, and neither customer's
route grows by more than 2 km. Both assignments share a `batch_id` but keep their own status, history
and capacity slot, so cancelling one does not touch the other. If an order does not fit, the rider is
ranked by the distance they would really travel first.

**Surge** (`surge_service.py`). Ratio = waiting orders in a zone ÷ free slots nearby. With at least 3
waiting and a ratio of 1.5 or more, dispatch serves the longest-waiting order first, widens the radius
(5 km up to 10 km, growing with ratio and wait) and prefers riders who can batch. Below that it is plain
nearest-rider. Prices are never touched. Each offer records whether surge was active.

**Rate limiting** (`ratelimit.py`). Token buckets in Redis, shared by all instances, on Redis' clock.

| Bucket | Burst | Refill | Per |
|---|---|---|---|
| Orders | 400 | 10/s | customer |
| Rider pings | 20 | 2/s | rider (normal use is 0.2/s) |
| Support | 20 | 1 per 2 s | user |
| Login | 10 | 1 per 5 s | IP and e-mail |
| Login, any account | 60 | 1/s | IP |
| Sign-up | 60 | 1/s | IP |
| Webhook | 1000 | 200/s | IP |
| Evaluation hook | 60 | 2/s | IP |

Over the limit: `429` with `Retry-After`. If Redis is down, requests are allowed.

## Measured results

300 orders in 2 minutes, 100 riders with capacity 2, on one 2-core machine that also ran the load generator:

| | In containers | Without containers |
|---|---|---|
| Orders paid, assigned, delivered | 300 | 300 |
| **Double assignments, capacity violations** | **0, 0** | **0, 0** |
| Batched deliveries | 109 | 123 |
| READY to offer, p50 / p95 / p99 (database timestamps) | 0.12 / 0.32 / 0.63 s | 0.08 / 0.14 / 0.16 s |
| Failed requests | 0 of 27,713 | 0 of 38,948 |

Events reach the customer 4 to 12 ms after a ping when the machine is not saturated. When riders never deliver,
exactly 200 orders are assigned and 100 wait. In an earlier run one API process took 1,254 pings/s with p95 20 ms
(Locust), about 6,200 riders at one ping per 5 s.

Raw data: `docs/benchmark-*.json` and `docs/audit/`. The simulator's own latency figures are higher because it
competes for the same two cores; [the report](FINAL_EVALUATION_REPORT.md#measurements) explains the difference.

## Tests

```bash
pytest                                            # all; needs PostgreSQL, Redis, RabbitMQ
python -m scripts.simulator                       # 200 orders, 100 moving riders
python -m scripts.simulator --orders 300 --window 120    # evaluation scale
python -m scripts.audit                           # re-checks the invariants in the database
locust -f tests/load/locustfile.py --headless -u 100 -r 50 -t 30s --host http://localhost:8000
```

The suite starts two API processes and two worker processes against real services. Redis and RabbitMQ
sit behind a proxy the tests cut mid-flight, workers are killed with SIGKILL, and after the last test an
independent audit must find zero broken invariants. Override `TEST_DATABASE_URL` (its schema is wiped),
`TEST_REDIS_URL` and `TEST_RABBITMQ_URL` if needed. In tests offers last 3 s; `blackbox_check.py` covers
the real 30 s.

## Configuration

Required: `DATABASE_URL`, `REDIS_URL`, `RABBITMQ_URL`, `JWT_SECRET` (32+ characters),
`PAYMENT_WEBHOOK_SECRET`. The app refuses to start without them, or while a secret still has its
example value.

| Variable | Default | |
|---|---|---|
| `EVAL_ENABLED` | `false` | evaluation hook and off-menu items |
| `LLM_API_KEY`, `LLM_BASE_URL`, `LLM_MODEL` | empty, OpenAI, `gpt-4o-mini` | support agent |
| `METRICS_TOKEN` | empty (closed) | bearer token for `/metrics` |
| `CORS_ORIGINS` | none | comma-separated |
| `MOCK_PAYMENTS_ENABLED` | `false` | demo payments |
| `AUTO_ACCEPT_ON_PAYMENT` | `false` | skip the restaurant's manual accept |
| `OFFER_TTL_SECONDS`, `RIDER_OFFLINE_SECONDS` | 30, 60 | |
| `RIDER_ABANDON_SECONDS` | 300 | silence before an accepted order is reassigned; 0 = off |

Every tuning knob (radius, batching, surge, ETA) is in `app/core/config.py`.

Migrations: `alembic upgrade head`, `alembic downgrade -1`, `alembic revision --autogenerate -m "…"`.

## Security

Argon2 passwords; JWTs with a pinned algorithm, issuer and expiry; ownership checked in the service
layer, not only by role; signatures compared in constant time over the raw bytes; bodies limited to
64 KB; parameterised SQL only; non-root container; data stores not exposed. Validation errors never echo
input values, and logs record paths without query strings.

`EVAL_ENABLED` hands out valid tokens to anyone. Use it on the assessment deployment only.

## Trade-offs and limits

- **ETA has no traffic data**, only distance and a fixed city speed. A routing provider would replace
  `leg_seconds()`.
- **JWTs cannot be revoked** before they expire (12 h). A deny-list in Redis would fix that.
- **Offers are polled** by riders. Push would cut the largest share of API traffic.
- **Refunds are recorded, not executed**: `REFUND_DUE` waits for a real provider.
- **Redis is one node.** Losing it pauses dispatch and tracking but not ordering or payment; the next
  round of pings and a repair job rebuild its contents.
- **One city per GEO key.** For more cities, split `riders:geo` by city.
- **A rider silent for 5 minutes before pickup loses the order**, which goes to someone else
  (`RIDER_ABANDON_SECONDS`). After pickup only support can help: the food is with that rider.

## Feature status

| Feature | Status |
|---|---|
| M1 Auth and roles, M2 State machine and idempotency | Done |
| M3 Rider locations, M4 Dispatch, M5 Live tracking and ETA | Done |
| M6 Payment webhook, M7 AI support | Done |
| G1 Race tests, G2 Simulator | Done |
| Bonus: batching, surge, rate limiting | Done |
| Frontend, real refunds, traffic-aware ETA | Not built |

## AI usage log

| Stage | What AI did | What I did |
|---|---|---|
| Design and code | Claude wrote the architecture, application code and migrations from my prompt | Gave the brief and requirements |
| Tests and audit | Claude wrote the tests and simulator, then audited and fixed 13 defects | Asked for the audit and reviewed the report |
| 24 Dec: reassign orders from silent riders | Claude wrote the code and tests | Asked for it, deployed it |
| 25 Dec: end tracking streams when access ends | Claude found the leak, wrote the fix and tests | Asked for it, deployed it |
| 26 Dec: one time limit for the whole AI answer | Claude found the problem, wrote the fix and test | Asked for it, deployed it |
| 26 Dec: new rider no longer disconnected from tracking | Claude found and fixed a bug in its own 25 Dec change | Asked for it, deployed it |
| 27 Dec: script that checks every endpoint | Claude wrote the script and the CI step | Asked for it |
| Deployment | Claude gave the steps | Set up AWS, GitHub and the keys, deployed it and ran the live load test |

The running app uses a Groq-hosted model for support questions only (see Support).
