# api/server.py
from fastapi import FastAPI, HTTPException, Query
from typing import Optional
from sqlalchemy import select
from database import get_async_session
from models import Charger, Transaction, MeterValue

app = FastAPI(title="OCPP Backend API", version="1.0")

@app.get("/health")
async def health():
    return {"status": "ok"}

@app.get("/chargers")
async def list_chargers():
    async with get_async_session() as session:
        rows = (await session.execute(select(Charger))).scalars().all()
        return [
            {
                "cp_id": c.cp_id,
                "vendor": c.vendor,
                "model": c.model,
                "status": c.status,
                "last_heartbeat": c.last_heartbeat
            }
            for c in rows
        ]

@app.get("/transactions")
async def list_transactions(
    cp_id: Optional[str] = None,
    active: Optional[bool] = None
):
    async with get_async_session() as session:
        q = select(Transaction)
        if cp_id:
            q = q.where(Transaction.cp_id == cp_id)
        if active is True:
            q = q.where(Transaction.stop_time.is_(None))
        rows = (await session.execute(q)).scalars().all()
        return [
            {
                "ocpp_txn_id": t.ocpp_transaction_id,
                "cp_id": t.cp_id,
                "start_time": t.start_time,
                "stop_time": t.stop_time,
                "meter_start": t.meter_start,
                "meter_stop": t.meter_stop,
                "rate_per_kwh": t.rate_per_kwh
            }
            for t in rows
        ]

@app.get("/transactions/{txn_id}")
async def transaction_detail(txn_id: int, points: int = Query(50, ge=1, le=1000)):
    async with get_async_session() as session:
        txn = (await session.execute(
            select(Transaction).where(Transaction.ocpp_transaction_id == txn_id)
        )).scalar_one_or_none()
        if not txn:
            raise HTTPException(404, "Transaction not found")

        mv = (await session.execute(
            select(MeterValue)
            .where(MeterValue.transaction_id == txn.id)
            .order_by(MeterValue.ts.desc())
            .limit(points)
        )).scalars().all()

        return {
            "transaction": {
                "ocpp_txn_id": txn.ocpp_transaction_id,
                "cp_id": txn.cp_id,
                "start_time": txn.start_time,
                "stop_time": txn.stop_time,
                "meter_start": txn.meter_start,
                "meter_stop": txn.meter_stop,
                "rate_per_kwh": txn.rate_per_kwh
            },
            "meter_values": [
                {
                    "ts": m.ts,
                    "meter_reading_wh": m.meter_reading_wh
                } for m in reversed(mv)
            ]
        }
