# models/entities.py
from datetime import datetime
from typing import Optional

from sqlalchemy import (
    String, Integer, Float, ForeignKey, DateTime, BigInteger, UniqueConstraint
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from sqlalchemy import Boolean

from database import Base

def utcnow() -> datetime:
    return datetime.utcnow()

class Charger(Base):
    __tablename__ = "chargers"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    cp_id: Mapped[str] = mapped_column(String(64), unique=True, index=True)
    vendor: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    model: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    firmware_version: Mapped[Optional[str]] = mapped_column(String(64), nullable=True)

    status: Mapped[str] = mapped_column(String(32), default="Accepted")  # RegistrationStatus
    last_heartbeat: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, onupdate=utcnow)

    transactions: Mapped[list["Transaction"]] = relationship(back_populates="charger", cascade="all, delete-orphan")

class Transaction(Base):
    __tablename__ = "transactions"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    # OCPP transaction id sent back to CP (int in your code)
    ocpp_transaction_id: Mapped[int] = mapped_column(Integer, index=True)
    cp_id: Mapped[str] = mapped_column(String(64), index=True)
    charger_id: Mapped[int] = mapped_column(ForeignKey("chargers.id"))

    id_tag: Mapped[str] = mapped_column(String(64))
    connector_id: Mapped[int] = mapped_column(Integer)
    meter_start: Mapped[int] = mapped_column(BigInteger)  # Wh
    meter_stop: Mapped[Optional[int]] = mapped_column(BigInteger, nullable=True)

    rate_per_kwh: Mapped[float] = mapped_column(Float, default=0.30)

    start_time: Mapped[datetime] = mapped_column(DateTime, default=utcnow)
    stop_time: Mapped[Optional[datetime]] = mapped_column(DateTime, nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow, onupdate=utcnow)

    charger: Mapped["Charger"] = relationship(back_populates="transactions")
    meter_values: Mapped[list["MeterValue"]] = relationship(back_populates="transaction", cascade="all, delete-orphan")

    __table_args__ = (
        UniqueConstraint("ocpp_transaction_id", "cp_id", name="uq_ocpp_txn_cp"),
    )

class MeterValue(Base):
    __tablename__ = "meter_values"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    transaction_id: Mapped[int] = mapped_column(ForeignKey("transactions.id"), index=True)
    cp_id: Mapped[str] = mapped_column(String(64), index=True)
    connector_id: Mapped[int] = mapped_column(Integer)
    ts: Mapped[datetime] = mapped_column(DateTime, default=utcnow)
    meter_reading_wh: Mapped[int] = mapped_column(BigInteger)  # cumulative Wh

    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)

    transaction: Mapped["Transaction"] = relationship(back_populates="meter_values")

class PricingPlan(Base):
    __tablename__ = "pricing_plans"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    name: Mapped[str] = mapped_column(String(64), unique=True)
    # Keep a default, ut we will use markup + grid
    rate_per_kwh: Mapped[float] = mapped_column(Float, default = 0.30)
    # NEW: Explicit markup over grid
    markup_over_grid: Mapped[float] = mapped_column(Float, default = 0.30)
    # Optional future knobs
    idle_fee_per_min: Mapped[float] = mapped_column(Float, default = 0.0)
    time_of_use_json: Mapped[Optional[str]] = mapped_column(String, nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)

class GridPrice(Base):
    __tablename__ = "grid_prices"

    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    # Validity window for this grid price
    start_time: Mapped[datetime] = mapped_column(DateTime, index=True)
    end_time: Mapped[datetime] = mapped_column(DateTime, index=True)
    price_per_kwh: Mapped[float] = mapped_column(Float)
    active: Mapped[bool] = mapped_column(Boolean, default=True)

    created_at: Mapped[datetime] = mapped_column(DateTime, default=utcnow)


