import asyncio
from datetime import datetime, timezone
from database import get_async_session, init_db
from models import PricingPlan
from models.entities import GridPrice  # ensure exported in models/__init__.py
from sqlalchemy import select, delete

async def main():
    await init_db()
    async with get_async_session() as s:
        # Plan
        plan = (await s.execute(select(PricingPlan).where(PricingPlan.name=="Default"))).scalar_one_or_none()
        if not plan:
            s.add(PricingPlan(name="Default", rate_per_kwh=0.30, markup_over_grid=0.30))
            print("✅ Default pricing plan added")
        else:
            print("ℹ️ Default pricing plan exists")

        # Simple grid day: off-peak 0–16h, peak 16–21h, shoulder 21–24h (USD/kWh)
        # Clear old demo bands and create “today’s” bands (UTC for simplicity)
        today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0).replace(tzinfo=None)
        await s.execute(delete(GridPrice))

        bands = [
            (today.replace(hour=0),  today.replace(hour=16), 0.12),
            (today.replace(hour=16), today.replace(hour=21), 0.25),
            (today.replace(hour=21), today.replace(hour=23, minute=59, second=59), 0.15),
        ]
        for start, end, price in bands:
            s.add(GridPrice(start_time=start, end_time=end, price_per_kwh=price, active=True))
        print("✅ Seeded demo grid price bands")

if __name__ == "__main__":
    asyncio.run(main())
