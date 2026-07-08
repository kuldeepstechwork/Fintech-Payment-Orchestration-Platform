"""
Async PostgreSQL database setup with connection pooling.
Uses asyncpg driver for maximum async performance.

Bulkhead isolation (Finding 1.4): a single shared connection pool means one
merchant's traffic spike can starve every other merchant of DB connections.
Each merchant tier (enterprise/pro/basic, from Payment.plan set at merchant
onboarding — see merchant-service) gets its own engine + pool, sized so a
basic-tier flood can't exhaust the connections enterprise-tier requests need.
All tiers point at the same DATABASE_URL — this isolates pool capacity, not data.
"""

from sqlalchemy.ext.asyncio import (
    create_async_engine,
    AsyncSession,
    async_sessionmaker,
    AsyncEngine,
)
from sqlalchemy.orm import DeclarativeBase
from typing import AsyncGenerator, Dict
from fastapi import Request
import structlog

from app.config import Settings

logger = structlog.get_logger(__name__)
settings = Settings()

DEFAULT_TIER = "basic"

TIER_POOL_CONFIG = {
    "enterprise": {
        "pool_size": settings.DB_POOL_SIZE_ENTERPRISE,
        "max_overflow": settings.DB_MAX_OVERFLOW_ENTERPRISE,
    },
    "pro": {
        "pool_size": settings.DB_POOL_SIZE_PRO,
        "max_overflow": settings.DB_MAX_OVERFLOW_PRO,
    },
    DEFAULT_TIER: {
        "pool_size": settings.DB_POOL_SIZE_BASIC,
        "max_overflow": settings.DB_MAX_OVERFLOW_BASIC,
    },
}


class Base(DeclarativeBase):
    pass


def _build_engine(pool_size: int, max_overflow: int) -> AsyncEngine:
    return create_async_engine(
        settings.DATABASE_URL,
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_pre_ping=True,  # Validate connections before use
        pool_recycle=3600,  # Recycle connections every hour
        echo=settings.ENVIRONMENT == "development",
    )


_engines: Dict[str, AsyncEngine] = {
    tier: _build_engine(cfg["pool_size"], cfg["max_overflow"])
    for tier, cfg in TIER_POOL_CONFIG.items()
}

_session_factories: Dict[str, async_sessionmaker] = {
    tier: async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    for tier, engine in _engines.items()
}

# Backwards-compatible aliases for anything constructing a session outside get_db()
engine = _engines[DEFAULT_TIER]
AsyncSessionFactory = _session_factories[DEFAULT_TIER]


async def init_db():
    """Initialize database schema on startup. Schema is shared across all tier engines."""
    async with _engines[DEFAULT_TIER].begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    logger.info("database_initialized", tiers=list(_engines.keys()))


def _resolve_tier(request: Request) -> str:
    tenant = getattr(request.state, "tenant", None)
    plan = getattr(tenant, "plan", None)
    return plan if plan in _session_factories else DEFAULT_TIER


async def get_db(request: Request) -> AsyncGenerator[AsyncSession, None]:
    """FastAPI dependency for database sessions — routes to the requesting merchant's tier pool."""
    tier = _resolve_tier(request)
    session_factory = _session_factories[tier]
    async with session_factory() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()
