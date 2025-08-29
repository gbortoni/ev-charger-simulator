import os
from contextlib import asynccontextmanager

from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from sqlalchemy.orm import DeclarativeBase

DB_URL = os.getenv("DB_URL", "sqlite+aiosqlite:///./ocpp_backend.db")

class Base(DeclarativeBase):
    pass

# echo=False to avoid noisy SQL logs; flip to True when debugging
async_engine = create_async_engine(DB_URL, echo=False, future=True)

AsyncSessionLocal = async_sessionmaker(

    bind=async_engine,
    expire_on_commit=False,
    autoflush=False,
    autocommit=False,
    class_=AsyncSession

)

@asynccontextmanager
async def get_async_session() -> AsyncSession:
    session: AsyncSession = AsyncSessionLocal()

    try:
        yield session
        await session.commit()
    except:  # noqa: E722
        await session.rollback()
        raise
    finally:
        await session.close()

async def init_db():
    """Create tables if they don't exist."""
    # Import models inside to avoid circulars
    from models.entities import Charger, Transaction, MeterValue # noqa: F401
    async with async_engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
