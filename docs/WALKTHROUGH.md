# Walkthrough answers

### 1. How do you prevent double assignment?

Three layers, each enough on its own for its case.

1. **Row lock on the order.** Dispatch, accept, reject, expiry and cancel all lock the order row first
   and re-check its state. Two actors on one order run strictly one after the other.
2. **A column that says "waiting".** `next_dispatch_at` is set only while an order is READY with no offer
   and no rider. Making an offer clears it, so a second worker, or a duplicate message, finds nothing to do.
3. **Unique indexes.** One PENDING offer, one live reservation and one live assignment per order. A test
   bypasses all the code with raw SQL and PostgreSQL still refuses.

No Redis or Python lock is involved. Code: `dispatch_service._offer_to_best`, `accept`.

### 2. What happens when a rider accepts after the timeout?

`409 OFFER_EXPIRED`, and the current assignment is untouched. The deadline is `expires_at` in PostgreSQL,
compared with the database clock *after* the lock is obtained, so waiting for a lock cannot stretch the 30
seconds. If the rider is late but the expiry worker has not run yet, the accept request itself expires
the offer, frees the slot and requests the next rider. If accept and expiry collide, the lock picks one
winner (`test_accept_at_the_deadline`).

### 3. How do location writes scale?

A ping never touches PostgreSQL. It is one Lua call: update the GEO index, the last-seen sorted set and
the rider's hash, and return that rider's live orders for fan-out. Memory is one entry per rider, not
per ping. The API is stateless, so add instances; Redis is then the limit, and its GEO key splits by
city. The measured rate is in the README.

Offline detection compares last-seen with Redis' clock inside every nearest-rider query, so a rider
silent for 60 seconds is excluded at once, even if the clean-up worker is down. Riders who missed three
pings are ranked last, because an offer to a dead phone wastes 30 seconds.

### 4. How do you prevent capacity violations?

An offer takes a slot when it is *made*, not when it is accepted:

```sql
UPDATE riders SET active_load = active_load + 1
WHERE id = :id AND is_available AND active_load < capacity
```

Concurrent dispatchers queue on that row, and the loser matches zero rows and tries the next rider. Accept
turns the reservation into an assignment without changing the count. Release flips the reservation to
RELEASED and only the transaction that did so decrements, so it happens exactly once. A CHECK constraint
backs it up.

### 5. What happens when a dispatch worker crashes?

- **Before commit:** PostgreSQL rolls back, RabbitMQ redelivers the unacknowledged message.
- **After commit, before ack:** the message comes back, `processed_messages` marks it as done.
- **The message is lost altogether:** every waiting order carries a `next_dispatch_at` a few seconds ahead;
  the sweeper queues it again.
- **Offer timers:** they are rows, not timers in memory, so a restart loses none.
- **A message that always fails:** five tries with backoff, then the dead-letter queue.

The READY status and its dispatch event commit together (outbox), so neither exists without the other.

**And if the *rider* disappears after accepting?** If they have not picked up and are silent for 5 minutes, the
order goes back to dispatch. The worker must see the silence for 30 seconds itself, because after a Redis outage
every rider looks silent for a moment. It then re-checks under the order lock that the same rider still holds it.

### 6. How do you prevent duplicate payment processing?

The event id is a primary key. Of any number of parallel deliveries one insert wins; the others wait for
it and see a duplicate. `payments.order_id` is also unique, so a *different* event for a paid order is
recorded but not applied. Signature and age are checked first, over the raw bytes.

### 7. How does AI support avoid hallucinations?

**The model decides, it does not write.** It reads the question, calls lookup tools, and finishes by calling
`reply` with topics such as `status` or `delay`. The server writes each sentence from the database. No model
text reaches the customer, so nothing can be invented, even by a successful prompt injection.

- **Access:** the server fixes the user. Each tool re-checks ownership, so a prompt cannot reach other orders.
- **Order of work:** a reply without a successful lookup is refused.
- **Fallback:** if the model is missing, slow or off-protocol, keyword rules choose the topics. The same code
  writes the text, and `source` says `deterministic_fallback`.

The price is less varied wording. An earlier version let the model write and filtered the text for false
claims; the audit showed that a filter cannot recognise every lie.

Delay reasons are rules over timestamps, offers and pings, each with its evidence. No evidence: `UNKNOWN`.

### 8. How does batching preserve correctness?

It only changes the *ranking* of riders. Each order still has its own offer, slot, assignment and
history and goes through the same locks and constraints. `batch_id` is a label for route and ETA. If the
partner order is cancelled first, the second becomes a normal delivery.

### Lock order

Always order, then rider. Waking waiting orders uses `SKIP LOCKED`, so it never waits. Order locks are
`FOR NO KEY UPDATE`: a batched offer has a foreign key to a second order, and that check would block on a
plain `FOR UPDATE` and could deadlock.
