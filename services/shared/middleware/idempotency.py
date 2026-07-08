"""
Idempotency middleware: ensures duplicate requests return the same response.
Critical for payment APIs where clients retry on network failures.

Design:
  1. Check Redis for existing response (fast path, < 1ms)
  2. If found: return cached response immediately
  3. If not found: process request, cache response with TTL=24h
  4. Race condition handled by Redis SET NX (atomic)
"""

import json
from fastapi import Request, Response
from starlette.middleware.base import BaseHTTPMiddleware
import redis.asyncio as aioredis
import structlog

logger = structlog.get_logger(__name__)

IDEMPOTENCY_TTL = 86_400  # 24 hours
IDEMPOTENCY_HEADER = "Idempotency-Key"
IDEMPOTENCY_METHODS = {"POST", "PUT", "PATCH"}


class IdempotencyMiddleware(BaseHTTPMiddleware):
    """
    Implements idempotency for mutating HTTP methods.

    Security note: idempotency keys are scoped to merchant_id.
    Merchant A cannot use Merchant B's idempotency key to get their response.
    """

    def __init__(self, app, redis_client: aioredis.Redis):
        super().__init__(app)
        self.redis = redis_client

    async def dispatch(self, request: Request, call_next) -> Response:
        if request.method not in IDEMPOTENCY_METHODS:
            return await call_next(request)

        idempotency_key = request.headers.get(IDEMPOTENCY_HEADER)
        if not idempotency_key:
            return await call_next(request)

        # Scope key to merchant to prevent cross-tenant leakage
        merchant_id = getattr(
            getattr(request.state, "tenant", None), "merchant_id", "unknown"
        )
        cache_key = f"idem:{merchant_id}:{idempotency_key}"

        # Fast path: check if response is cached
        cached = await self.redis.get(cache_key)
        if cached:
            logger.info(
                "idempotency_cache_hit", key=idempotency_key, merchant_id=merchant_id
            )
            cached_data = json.loads(cached)
            return Response(
                content=cached_data["body"],
                status_code=cached_data["status_code"],
                headers={
                    **cached_data["headers"],
                    "X-Idempotency-Replayed": "true",
                },
                media_type="application/json",
            )

        # Acquire processing lock — prevents concurrent duplicate requests
        lock_key = f"idem:lock:{cache_key}"
        acquired = await self.redis.set(lock_key, "1", nx=True, ex=30)
        if not acquired:
            # Another request is processing this idempotency key right now
            return Response(
                content=json.dumps(
                    {
                        "error": "Request with this idempotency key is currently being processed"
                    }
                ),
                status_code=409,
                media_type="application/json",
            )

        try:
            response = await call_next(request)

            # Cache successful and client error responses (not 5xx)
            if response.status_code < 500:
                body = b""
                async for chunk in response.body_iterator:
                    body += chunk

                cache_data = json.dumps(
                    {
                        "body": body.decode("utf-8"),
                        "status_code": response.status_code,
                        "headers": dict(response.headers),
                    }
                )
                await self.redis.set(cache_key, cache_data, ex=IDEMPOTENCY_TTL)

                return Response(
                    content=body,
                    status_code=response.status_code,
                    headers=dict(response.headers),
                    media_type="application/json",
                )
            return response
        finally:
            await self.redis.delete(lock_key)
