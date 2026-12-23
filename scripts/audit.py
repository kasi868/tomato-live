"""Independent check of the database: counts broken invariants. All must be zero.

python -m scripts.audit"""

import asyncio
import sys

from sqlalchemy import text

from app.infrastructure.database import close_db, session

CHECKS = {
    "orders_with_two_live_assignments": """
        SELECT count(*) FROM (SELECT order_id FROM rider_assignments
        WHERE state IN ('ACTIVE','COMPLETED') GROUP BY 1 HAVING count(*) > 1) x""",
    "orders_with_two_accepted_offers_live": """
        SELECT count(*) FROM (SELECT o.order_id FROM delivery_offers o JOIN rider_assignments a
        ON a.offer_id = o.id AND a.state <> 'CANCELLED' WHERE o.status = 'ACCEPTED'
        GROUP BY 1 HAVING count(DISTINCT o.rider_id) > 1) x""",
    "riders_over_capacity_now": """
        SELECT count(*) FROM riders r WHERE capacity < (SELECT count(*) FROM capacity_reservations c
        WHERE c.rider_id = r.id AND c.state <> 'RELEASED')""",
    # Replays history: at the start of every reservation, how many were open for that rider?
    "riders_over_capacity_ever": """
        SELECT count(*) FROM capacity_reservations a JOIN riders r ON r.id = a.rider_id
        WHERE r.capacity < (SELECT count(*) FROM capacity_reservations b WHERE b.rider_id = a.rider_id
          AND b.created_at <= a.created_at AND (b.released_at IS NULL OR b.released_at > a.created_at))""",
    "load_counter_mismatch": """
        SELECT count(*) FROM riders r WHERE active_load <> (SELECT count(*) FROM capacity_reservations c
        WHERE c.rider_id = r.id AND c.state <> 'RELEASED')""",
    "finished_orders_holding_capacity": """
        SELECT count(*) FROM capacity_reservations c JOIN orders o ON o.id = c.order_id
        WHERE c.state <> 'RELEASED' AND o.status NOT IN ('READY','PICKED_UP')""",
    "late_accepts": """
        SELECT count(*) FROM delivery_offers WHERE status = 'ACCEPTED' AND resolved_at >= expires_at""",
    "illegal_transitions": """
        SELECT count(*) FROM order_status_history WHERE (coalesce(from_status,'-'), to_status) NOT IN
        (('-','PLACED'),('PLACED','ACCEPTED'),('ACCEPTED','READY'),('READY','PICKED_UP'),
         ('PICKED_UP','DELIVERED'),('PLACED','CANCELLED'),('ACCEPTED','CANCELLED'),('READY','CANCELLED'))""",
    "history_disagrees_with_order": """
        SELECT count(*) FROM orders o WHERE status <> (SELECT to_status FROM order_status_history h
        WHERE h.order_id = o.id ORDER BY id DESC LIMIT 1)""",
    "accepted_before_payment": """
        SELECT count(*) FROM orders WHERE accepted_at IS NOT NULL
        AND (paid_at IS NULL OR paid_at > accepted_at)""",
    "orders_paid_twice": """
        SELECT count(*) FROM (SELECT order_id FROM payments GROUP BY 1 HAVING count(*) > 1) x""",
    "ready_orders_lost": """
        SELECT count(*) FROM orders o WHERE status = 'READY' AND rider_id IS NULL
        AND next_dispatch_at IS NULL AND NOT EXISTS (SELECT 1 FROM delivery_offers d
        WHERE d.order_id = o.id AND d.status = 'PENDING')""",
}


async def violations() -> dict[str, int]:
    async with session() as db:
        return {name: (await db.execute(text(query))).scalar_one() for name, query in CHECKS.items()}


async def main() -> int:
    found = await violations()
    await close_db()
    for name, count in found.items():
        print(f"{'OK  ' if count == 0 else 'FAIL'} {name}: {count}")
    return 1 if any(found.values()) else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
