"""
Sliding window rate limiter using Redis sorted sets.
Supports per-merchant, per-endpoint, and global rate limits.

Algorithm: Sliding window using Redis ZADD/ZCOUNT.
Time complexity: O(log N) per request.
"""

import time
from typing import Tuple, Optional
import redis.asyncio as aioredis
from fastapi import Request, HTTPException, status
import structlog

logger = structlog.get_logger(__name__)


PLAN_LIMITS = {
    "basic": {"requests_per_minute": 100, "burst_multiplier": 2},
    "pro": {"requests_per_minute": 1000, "burst_multiplier": 3},
    "enterprise": {"requests_per_minute": 10000, "burst_multiplier": 5},
}

ENDPOINT_LIMITS = {
    "/v1/payments": {"multiplier": 1.0},  # Standard rate
    "/v1/payments/search": {"multiplier": 0.5},  # Expensive queries
    "/v1/refunds": {"multiplier": 0.3},  # Conservative
}


class SlidingWindowRateLimiter:
    """
    Redis-based sliding window rate limiter.

    Uses sorted set with timestamp as score.
    Window: last 60 seconds.
    Cleanup: Remove entries older than window on each check.
    """

    def __init__(self, redis_client: aioredis.Redis):
        self.redis = redis_client
        self._lua_script = None

    async def _get_lua_script(self) -> str:
        """Atomic sliding window check via Lua script."""
        return """
        local key = KEYS[1]
        local now = tonumber(ARGV[1])
        local window = tonumber(ARGV[2])
        local limit = tonumber(ARGV[3])
        local request_id = ARGV[4]
        
        -- Remove expired entries
        redis.call('ZREMRANGEBYSCORE', key, 0, now - window)
        
        -- Count current requests in window
        local count = redis.call('ZCARD', key)
        
        if count >= limit then
            -- Rate limit exceeded
            local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
            local reset_at = tonumber(oldest[2]) + window
            return {0, count, reset_at}
        end
        
        -- Add current request
        redis.call('ZADD', key, now, request_id)
        redis.call('EXPIRE', key, math.ceil(window / 1000))
        
        return {1, count + 1, now + window}
        """

    async def check_rate_limit(
        self,
        merchant_id: str,
        endpoint: str,
        plan: str = "basic",
        window_ms: int = 60_000,
    ) -> Tuple[bool, int, Optional[float]]:
        """
        Check if request is within rate limit.

        Returns: (allowed, current_count, reset_timestamp)
        """
        plan_config = PLAN_LIMITS.get(plan, PLAN_LIMITS["basic"])
        endpoint_config = ENDPOINT_LIMITS.get(endpoint, {"multiplier": 1.0})

        limit = int(plan_config["requests_per_minute"] * endpoint_config["multiplier"])

        now_ms = int(time.time() * 1000)
        request_id = f"{now_ms}:{id(object())}"
        key = f"rate:{merchant_id}:{endpoint.replace('/', ':')}"

        script = await self._get_lua_script()
        result = await self.redis.eval(
            script,
            1,  # numkeys
            key,
            now_ms,
            window_ms,
            limit,
            request_id,
        )

        allowed = bool(result[0])
        count = int(result[1])
        reset_at = float(result[2]) / 1000

        if not allowed:
            logger.warning(
                "rate_limit_exceeded",
                merchant_id=merchant_id,
                endpoint=endpoint,
                plan=plan,
                count=count,
                limit=limit,
            )

        return allowed, count, reset_at


async def rate_limit_dependency(request: Request, redis: aioredis.Redis):
    """FastAPI dependency for rate limiting."""
    limiter = SlidingWindowRateLimiter(redis)

    merchant_id = getattr(
        getattr(request.state, "tenant", None), "merchant_id", "anonymous"
    )
    plan = getattr(getattr(request.state, "tenant", None), "plan", "basic")

    allowed, count, reset_at = await limiter.check_rate_limit(
        merchant_id=merchant_id,
        endpoint=request.url.path,
        plan=plan,
    )

    if not allowed:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail={
                "error": "rate_limit_exceeded",
                "message": f"Rate limit exceeded for plan '{plan}'",
                "retry_after": reset_at,
            },
            headers={
                "X-RateLimit-Limit": str(PLAN_LIMITS[plan]["requests_per_minute"]),
                "X-RateLimit-Remaining": "0",
                "X-RateLimit-Reset": str(int(reset_at)),
                "Retry-After": str(int(reset_at - time.time())),
            },
        )

    request.state.rate_limit_count = count
