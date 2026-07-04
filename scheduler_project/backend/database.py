"""
database.py — Async database engine.
Dev:  sqlite+aiosqlite (zero-config local testing)
Prod: postgresql+asyncpg (pool_size=30, as specified)
"""

import os
from sqlalchemy.ext.asyncio import (
    create_async_engine,
    AsyncSession,
    async_sessionmaker,
)
from sqlalchemy.orm import DeclarativeBase
from dotenv import load_dotenv

load_dotenv()

DATABASE_URL: str = os.getenv(
    "DATABASE_URL", "sqlite+aiosqlite:///./scheduler.db"
)
IS_SQLITE: bool = DATABASE_URL.startswith("sqlite")

# ── Engine ────────────────────────────────────────────────
if IS_SQLITE:
    engine = create_async_engine(
        DATABASE_URL,
        echo=False,
        connect_args={"check_same_thread": False},
    )
else:
    engine = create_async_engine(
        DATABASE_URL,
        echo=False,
        pool_size=30,          # required spec: pool_size=30
        max_overflow=10,
        pool_timeout=30,
        pool_recycle=1800,     # prevent stale connections
        pool_pre_ping=True,    # verify connection health before use
    )

# ── Session factory ───────────────────────────────────────
AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autocommit=False,
    autoflush=False,
)

# ── ORM base ──────────────────────────────────────────────
class Base(DeclarativeBase):
    pass


# ── FastAPI dependency ────────────────────────────────────
async def get_db():
    """Yield an async session; rollback on error, always close."""
    async with AsyncSessionLocal() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()


async def init_db() -> None:
    """Create all tables (idempotent). Called at application startup."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
