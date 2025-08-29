# pricing/engine.py
from datetime import datetime, timezone, timedelta
from sqlalchemy import select, and_, desc
from database import get_async_session
from models import GridPrice

MARKUP_PER_KWH = 0.30  # $0.30 above grid

async def get_grid_price_kwh(at_utc: datetime | None = None, lookback_days: int = 7) -> float | None:
    """Return $/kWh grid price for at_utc. If no exact interval, use most recent within lookback."""
    if at_utc is None:
        at_utc = datetime.now(timezone.utc)
    ts = at_utc.astimezone(timezone.utc).replace(tzinfo=None)  # naive UTC to match DB

    async with get_async_session() as s:
        # 1) Exact interval
        q1 = (
            select(GridPrice.price_per_kwh)
            .where(and_(GridPrice.start_time <= ts, GridPrice.end_time > ts, GridPrice.active == True))
            .limit(1)
        )
        r1 = await s.execute(q1)
        row = r1.first()
        if row:
            return row[0]

        # 2) Most recent interval before ts within lookback
        start_lb = ts - timedelta(days=lookback_days)
        q2 = (
            select(GridPrice.price_per_kwh)
            .where(and_(GridPrice.start_time >= start_lb, GridPrice.start_time <= ts, GridPrice.active == True))
            .order_by(desc(GridPrice.start_time))
            .limit(1)
        )
        r2 = await s.execute(q2)
        row2 = r2.first()
        return row2[0] if row2 else None

async def get_retail_price_kwh(at_utc: datetime | None = None) -> float | None:
    grid = await get_grid_price_kwh(at_utc)
    if grid is None:
        return None
    return round(grid + MARKUP_PER_KWH, 4)
