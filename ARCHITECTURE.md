# Architecture

## System diagram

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

Design decisions in depth: [docs/WALKTHROUGH.md](docs/WALKTHROUGH.md).
