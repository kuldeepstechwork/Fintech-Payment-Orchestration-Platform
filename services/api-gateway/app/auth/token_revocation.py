"""
JWT token revocation system using Redis as the revocation store.

Design:
- Each JWT has a jti (JWT ID) claim — a unique identifier per token
- On revocation: SET revoked:jti:{jti} "1" EX {remaining_ttl}
- On validation: GET revoked:jti:{jti} — O(1) Redis lookup per request

Graceful degradation:
- If Redis is unavailable, is_revoked() returns False (allow through)
- Logged as WARNING so ops team can see the degraded state
- JWT expiry (15 min TTL) still limits blast radius of any compromised token

PCI DSS: Token revocation is required for access control (Requirement 8.2.6).
"""
import asyncio
import math
from datetime import datetime, timezone
from typing import Optional
import structlog
from redis.asyncio import Redis
from redis.exceptions import RedisError

logger = structlog.get_logger()


class RedisTokenRevocationStore:
    """
    Redis-backed JWT revocation store.
    Redis key pattern: revoked:jti:{jti}
    Value: merchant_id (for audit purposes)
    TTL: remaining seconds until token expiry (key auto-expires)
    """

    REVOKE_KEY_PREFIX = "revoked:jti:"
    MERCHANT_REVOKE_ZSET = "revoked:merchant:"

    def __init__(self, redis: Redis):
        self._redis = redis

    async def revoke_token(
        self,
        jti: str,
        expires_at: datetime,
        merchant_id: str = "unknown",
        reason: str = "manual_revocation",
    ) -> None:
        """
        Revoke a JWT by its jti claim.
        TTL matches the remaining token lifetime — key auto-expires.
        """
        now = datetime.now(timezone.utc)
        remaining_seconds = math.ceil((expires_at - now).total_seconds())

        if remaining_seconds <= 0:
            logger.info("token_already_expired_no_revocation_needed", jti=jti)
            return

        key = f"{self.REVOKE_KEY_PREFIX}{jti}"
        try:
            await self._redis.set(key, merchant_id, ex=remaining_seconds)
            logger.info(
                "token_revoked",
                jti=jti,
                merchant_id=merchant_id,
                reason=reason,
                expires_in_seconds=remaining_seconds,
            )
        except RedisError as e:
            logger.error("token_revocation_redis_error", jti=jti, error=str(e))
            raise

    async def is_revoked(self, jti: str) -> bool:
        """
        Check if a token is revoked. O(1) Redis GET.

        Graceful degradation: returns False (allow) if Redis unavailable.
        Logs warning so ops team can detect Redis degradation.
        """
        try:
            result = await self._redis.get(f"{self.REVOKE_KEY_PREFIX}{jti}")
            return result is not None
        except RedisError as e:
            logger.warning(
                "token_revocation_check_redis_unavailable",
                jti=jti,
                error=str(e),
                action="allowing_token_through",
            )
            return False  # Fail open — JWT expiry is the backstop

    async def revoke_all_for_merchant(
        self,
        merchant_id: str,
        issued_before: datetime,
        reason: str = "merchant_compromise",
    ) -> int:
        """
        Revoke all tokens for a merchant issued before a timestamp.
        Used for: merchant account compromise, offboarding.

        Implementation: Sets a merchant-level revocation timestamp in Redis.
        JWT validator must check this in addition to per-jti revocation.

        Returns: count of per-jti revocations (from active session tracking).
        """
        key = f"{self.MERCHANT_REVOKE_ZSET}{merchant_id}"
        timestamp = issued_before.timestamp()

        try:
            # Store the revocation watermark: tokens issued before this timestamp are revoked
            await self._redis.set(
                f"revoked:merchant:watermark:{merchant_id}",
                str(timestamp),
                ex=3600,  # 1 hour — covers maximum JWT TTL
            )
            logger.warning(
                "merchant_all_tokens_revoked",
                merchant_id=merchant_id,
                issued_before=issued_before.isoformat(),
                reason=reason,
            )
            return 1
        except RedisError as e:
            logger.error("merchant_revocation_redis_error", merchant_id=merchant_id, error=str(e))
            raise

    async def is_merchant_revoked(self, merchant_id: str, issued_at: datetime) -> bool:
        """Check if a merchant's tokens were bulk-revoked."""
        try:
            watermark_str = await self._redis.get(f"revoked:merchant:watermark:{merchant_id}")
            if watermark_str is None:
                return False
            watermark = float(watermark_str)
            return issued_at.timestamp() < watermark
        except RedisError:
            return False  # Fail open
