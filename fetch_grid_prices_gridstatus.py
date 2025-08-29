# scripts/fetch_grid_prices_gridstatus.py
import asyncio
import datetime as dt
import argparse
import pandas as pd
from collections import defaultdict

from database import init_db, get_async_session
from models import GridPrice
from sqlalchemy import and_, delete

import gridstatus as gs

LAP = "DLAP_SCE-APND"  # SCE Load Aggregation Point

def utc_midnight(d: dt.date) -> dt.datetime:
    return dt.datetime(d.year, d.month, d.day, tzinfo=dt.timezone.utc)

def utc_naive(x: dt.datetime) -> dt.datetime:
    return x.astimezone(dt.timezone.utc).replace(tzinfo=None)

def caiso_trade_window(day: dt.date):
    # CAISO trade day = 07:00Z → 07:00Z next day
    start = utc_midnight(day) + dt.timedelta(hours=7)
    end = start + dt.timedelta(days=1)
    return start, end

def _find_col(df: pd.DataFrame, candidates: list[str], contains_any: list[str] | None = None):
    cols = {c.lower(): c for c in df.columns}
    for cand in candidates:
        if cand.lower() in cols:
            return cols[cand.lower()]
    if contains_any:
        for c in df.columns:
            lc = c.lower()
            if all(token in lc for token in contains_any):
                return c
    return None

async def upsert_grid_prices_df(df: pd.DataFrame, ts_col: str, price_col: str, end_col: str | None = None, default_duration: dt.timedelta | None = None):
    """
    Upsert rows into GridPrice.
    - ts_col: start timestamp (tz-aware)
    - price_col: $/MWh
    - end_col: optional interval end; if missing, uses default_duration
    """
    if df.empty:
        return
    # Normalize timestamps
    df = df.copy()
    df[ts_col] = pd.to_datetime(df[ts_col], utc=True, errors="coerce")
    if end_col:
        df[end_col] = pd.to_datetime(df[end_col], utc=True, errors="coerce")

    # Bucket per day for efficient deletes
    by_date = defaultdict(list)
    for _, r in df.dropna(subset=[ts_col]).iterrows():
        st = r[ts_col].to_pydatetime()
        if end_col and pd.notna(r.get(end_col)):
            en = r[end_col].to_pydatetime()
        else:
            # Fall back to fixed duration if no explicit end
            dur = default_duration or dt.timedelta(hours=1)
            en = st + dur
        price_per_kwh = float(r[price_col]) / 1000.0
        by_date[st.date()].append((st, en, price_per_kwh))

    async with get_async_session() as s:
        for day, rows in sorted(by_date.items()):
            day_start = utc_naive(utc_midnight(day))
            day_end = utc_naive(utc_midnight(day + dt.timedelta(days=1)) - dt.timedelta(seconds=1))
            # Clean existing rows for that day window to avoid dupes
            await s.execute(
                delete(GridPrice).where(and_(GridPrice.start_time >= day_start, GridPrice.start_time <= day_end))
            )
            inserted = 0
            for st, en, p in sorted(rows, key=lambda x: x[0]):
                s.add(GridPrice(
                    start_time=utc_naive(st),
                    end_time=utc_naive(en),
                    price_per_kwh=round(p, 6),
                    active=True
                ))
                inserted += 1
            print(f"✅ Upserted {inserted} rows for {day.isoformat()}")

def _normalize_cols(df: pd.DataFrame):
    # timestamp start
    ts_col = _find_col(
        df, ["interval_start", "interval-start", "interval start", "interval_start_gmt", "INTERVALSTARTTIME_GMT", "timestamp", "time"],
        contains_any=["interval", "start"]
    )
    # timestamp end (often present for RT5M)
    end_col = _find_col(
        df, ["interval_end", "interval-end", "interval end", "INTERVALENDTIME_GMT"],
        contains_any=["interval", "end"]
    )
    # price column
    price_col = _find_col(df, ["lmp", "LMP", "LMP_PRC", "lmp_prc", "price", "lmp_da"], contains_any=["lmp"])
    # location column
    loc_col = _find_col(df, ["node", "location", "pnode", "PNODE", "location_name"], contains_any=["node"])
    return ts_col, end_col, price_col, loc_col

async def run_da_for_day(day: dt.date):
    start_utc, end_utc = caiso_trade_window(day)
    print(f"⏬ Fetching CAISO DA {LAP} {start_utc} → {end_utc}")

    iso = gs.CAISO()
    df = iso.get_lmp(date=day, market=gs.Markets.DAY_AHEAD_HOURLY, locations=[LAP], verbose=False)
    if df is None or df.empty:
        raise SystemExit("No DA rows returned.")

    ts_col, end_col, price_col, loc_col = _normalize_cols(df)
    if not ts_col or not price_col:
        raise SystemExit(f"Columns missing. Have: {list(df.columns)}")

    df[ts_col] = pd.to_datetime(df[ts_col], utc=True, errors="coerce")
    df = df.dropna(subset=[ts_col])
    df = df[(df[ts_col] >= start_utc) & (df[ts_col] < end_utc)]
    if loc_col:
        df = df[df[loc_col] == LAP]
    if df.empty:
        raise SystemExit("No DA rows inside trade-day window.")

    # DA is hourly if no end column → default 1 hour
    await upsert_grid_prices_df(df, ts_col=ts_col, price_col=price_col, end_col=end_col, default_duration=dt.timedelta(hours=1))

async def run_realtime():
    """
    Fetch CAISO Real-Time 5-minute LMPs for the recent window (last 60 minutes),
    then upsert into GridPrice using 5-minute intervals.
    """
    now = dt.datetime.now(dt.timezone.utc)
    start = now - dt.timedelta(minutes=60)
    end = now  # gridstatus will clip to available data

    print(f"⏬ Fetching CAISO RT5M {LAP} {start} → {end}")

    iso = gs.CAISO()
    # Many gridstatus versions support start/end for RT5M:
    df = iso.get_lmp(start=start, end=end, market=gs.Markets.REAL_TIME_5_MIN, locations=[LAP], verbose=False)
    if df is None or df.empty:
        print("ℹ️ No RT5M rows returned.")
        return

    ts_col, end_col, price_col, loc_col = _normalize_cols(df)
    if not ts_col or not price_col:
        print(f"⚠️ Columns missing for RT5M. Have: {list(df.columns)}")
        return

    # Filter to LAP (if multiple returned)
    if loc_col:
        df = df[df[loc_col] == LAP]

    if df.empty:
        print("ℹ️ No RT5M rows for the LAP in the window.")
        return

    # If RT5M doesn't include end_col, default to 5 minutes
    await upsert_grid_prices_df(df, ts_col=ts_col, price_col=price_col, end_col=end_col, default_duration=dt.timedelta(minutes=5))

async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--day", help="UTC trade day (YYYY-MM-DD) for Day-Ahead load.")
    parser.add_argument("--mode", choices=["da", "rt"], default="rt", help="da = day-ahead hourly, rt = real-time 5-minute")
    parser.add_argument("--loop", action="store_true", help="Run forever, fetching every 5 minutes (rt mode only).")
    args = parser.parse_args()

    await init_db()

    if args.mode == "da":
        if not args.day:
            now = dt.datetime.now(dt.timezone.utc)
            args.day = now.date().isoformat()
        await run_da_for_day(dt.date.fromisoformat(args.day))
        print("🎉 Done.")
        return

    # Real-time mode (default)
    if args.loop:
        while True:
            try:
                await run_realtime()
            except Exception as e:
                print(f"⚠️ RT5M fetch error: {e}")
            await asyncio.sleep(300)  # 5 minutes
    else:
        await run_realtime()
        print("🎉 Done.")

if __name__ == "__main__":
    asyncio.run(main())
