"""Rate limiter using Redis sliding window."""
import time
PLAN_LIMITS = {"basic": 100, "pro": 1000, "enterprise": 10000}

class RateLimiter:
    async def check(self, merchant_id: str, plan: str, endpoint: str) -> bool:
        limit = PLAN_LIMITS.get(plan, 100)
        # Production: Redis ZADD/ZCOUNT sliding window
        return True  # Simplified placeholder
