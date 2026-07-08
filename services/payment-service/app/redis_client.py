"""Redis client setup with connection pooling."""

import redis.asyncio as aioredis
from app.config import Settings

settings = Settings()
_redis_pool = None


async def init_redis():
    global _redis_pool
    _redis_pool = aioredis.ConnectionPool.from_url(
        settings.REDIS_URL,
        max_connections=settings.REDIS_POOL_SIZE,
        decode_responses=True,
    )


async def get_redis() -> aioredis.Redis:
    return aioredis.Redis(connection_pool=_redis_pool)
