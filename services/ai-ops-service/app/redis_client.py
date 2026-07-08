"""Redis client — backs the AI Ops daily token-budget cost guard (see app/agents/ops_agent.py)."""

import os
import redis.asyncio as aioredis

_redis: aioredis.Redis = None


async def init_redis():
    global _redis
    _redis = aioredis.from_url(
        os.environ.get("REDIS_URL", "redis://localhost:6379/0"),
        decode_responses=True,
    )


def get_redis() -> aioredis.Redis:
    return _redis
