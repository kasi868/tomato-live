"""Create the admin account (there is no sign-up for admins) and, optionally, demo actors.

ADMIN_EMAIL=ops@example.com ADMIN_PASSWORD=... python -m scripts.seed [--demo]"""

import asyncio
import os
import sys
from uuid import uuid4

from sqlalchemy.dialects.postgresql import insert

from app.core.security import create_token, hash_password
from app.infrastructure.database import close_db, session
from app.models import MenuItem, Restaurant, Rider, User

DEMO = [
    ("customer", "Asha", 17.401, 78.492),
    ("restaurant", "Biryani House", 17.385, 78.4867),
    ("rider", "Ravi", 17.386, 78.487),
]


async def main() -> None:
    email, password = os.environ["ADMIN_EMAIL"].lower(), os.environ["ADMIN_PASSWORD"]
    if len(password) < 12:
        sys.exit("ADMIN_PASSWORD needs at least 12 characters")
    await hash_password(password)
    async with session() as db, db.begin():
        await db.execute(
            insert(User)
            .values(
                id=str(uuid4()), role="admin", email=email, name="Admin", password_hash=await hash_password(password)
            )
            .on_conflict_do_nothing(index_elements=["email"])
        )
        print(f"admin {email} is ready")
        if "--demo" in sys.argv:
            for role, name, lat, lng in DEMO:
                uid = str(uuid4())
                db.add(User(id=uid, role=role, name=name, default_lat=lat, default_lng=lng))
                await db.flush()
                if role == "restaurant":
                    db.add(Restaurant(id=uid, name=name, lat=lat, lng=lng, prep_seconds=900))
                    await db.flush()
                    db.add(MenuItem(restaurant_id=uid, name="Paneer Biryani", price_minor=25000))
                elif role == "rider":
                    db.add(Rider(id=uid, capacity=2))
                print(f"{role} {name}: id={uid} token={create_token(uid, role)}")
    await close_db()


if __name__ == "__main__":
    asyncio.run(main())
