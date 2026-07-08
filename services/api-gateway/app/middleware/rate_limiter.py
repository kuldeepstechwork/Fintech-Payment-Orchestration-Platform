"""Rate limiter using Redis sliding window."""

PLAN_LIMITS = {"basic": 100, "pro": 1000, "enterprise": 10000}


class RateLimiter:
    async def check(self, merchant_id: str, plan: str, endpoint: str) -> bool:
        # TODO: Redis ZADD/ZCOUNT sliding window against PLAN_LIMITS.get(plan, 100)
        return True  # Simplified placeholder
