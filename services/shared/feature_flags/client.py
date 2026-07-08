"""
Redis-backed feature flag system for the payment platform.

Supports:
- Boolean flags (on/off globally)
- Percentage rollouts (deterministic via consistent hashing)
- Tenant-specific overrides

Redis key structure:
  ff:bool:{flag_name}          → "1" or "0" (global boolean)
  ff:pct:{flag_name}           → "0.25" (percentage as float 0.0-1.0)
  ff:tenant:{flag_name}:{tid}  → "1" or "0" (tenant override)

Design principles:
- Deterministic rollouts: same tenant always gets same flag value
- Consistent hashing: SHA-256(tenant_id + flag_name) % 100 < percentage
- Fast path: O(1) Redis GET per flag check
- Graceful degradation: returns default if Redis unavailable
"""

import hashlib
from typing import Optional
import structlog
from redis.asyncio import Redis
from redis.exceptions import RedisError

logger = structlog.get_logger()


class FeatureFlagClient:
    """
    Redis-backed feature flag client.

    Priority order for flag resolution:
    1. Tenant-specific override (highest priority)
    2. Percentage rollout (deterministic hash-based)
    3. Global boolean flag
    4. Default value (lowest priority)
    """

    FLAG_BOOL_PREFIX = "ff:bool:"
    FLAG_PCT_PREFIX = "ff:pct:"
    FLAG_TENANT_PREFIX = "ff:tenant:"

    def __init__(self, redis: Redis):
        self._redis = redis

    async def is_enabled(
        self,
        flag_name: str,
        tenant_id: Optional[str] = None,
        default: bool = False,
    ) -> bool:
        """Check if a feature flag is enabled for the given tenant."""
        try:
            # 1. Check tenant-specific override
            if tenant_id:
                tenant_key = f"{self.FLAG_TENANT_PREFIX}{flag_name}:{tenant_id}"
                tenant_val = await self._redis.get(tenant_key)
                if tenant_val is not None:
                    return tenant_val.decode() == "1"

            # 2. Check percentage rollout
            pct_key = f"{self.FLAG_PCT_PREFIX}{flag_name}"
            pct_val = await self._redis.get(pct_key)
            if pct_val is not None:
                percentage = float(pct_val.decode())
                if tenant_id:
                    return self._hash_bucket(tenant_id, flag_name) < percentage
                else:
                    return percentage >= 1.0  # 100% rollout

            # 3. Check global boolean
            bool_key = f"{self.FLAG_BOOL_PREFIX}{flag_name}"
            bool_val = await self._redis.get(bool_key)
            if bool_val is not None:
                return bool_val.decode() == "1"

            return default

        except RedisError as e:
            logger.warning("feature_flag_redis_error", flag=flag_name, error=str(e))
            return default

    def _hash_bucket(self, tenant_id: str, flag_name: str) -> float:
        """
        Deterministic hash to a value 0.0-1.0.
        Same tenant + flag always maps to the same bucket.
        This ensures a tenant always sees a flag as either on or off (no flickering).
        """
        seed = f"{flag_name}:{tenant_id}".encode()
        hash_bytes = hashlib.sha256(seed).digest()
        hash_int = int.from_bytes(hash_bytes[:4], "big")
        return (hash_int % 10000) / 10000.0  # 0.0000 to 0.9999

    async def set_flag(self, flag_name: str, enabled: bool) -> None:
        """Enable/disable a flag globally."""
        key = f"{self.FLAG_BOOL_PREFIX}{flag_name}"
        await self._redis.set(key, "1" if enabled else "0")
        logger.info("feature_flag_set", flag=flag_name, enabled=enabled)

    async def set_percentage_rollout(self, flag_name: str, percentage: float) -> None:
        """Enable flag for X% of tenants. percentage: 0.0 to 1.0."""
        if not 0.0 <= percentage <= 1.0:
            raise ValueError(f"Percentage must be 0.0-1.0, got {percentage}")
        key = f"{self.FLAG_PCT_PREFIX}{flag_name}"
        await self._redis.set(key, str(percentage))
        logger.info(
            "feature_flag_percentage_rollout", flag=flag_name, percentage=percentage
        )

    async def set_tenant_override(
        self, flag_name: str, tenant_id: str, enabled: bool, ttl: Optional[int] = None
    ) -> None:
        """Override flag for a specific tenant. Optionally set TTL in seconds."""
        key = f"{self.FLAG_TENANT_PREFIX}{flag_name}:{tenant_id}"
        if ttl:
            await self._redis.set(key, "1" if enabled else "0", ex=ttl)
        else:
            await self._redis.set(key, "1" if enabled else "0")
        logger.info(
            "feature_flag_tenant_override",
            flag=flag_name,
            tenant=tenant_id,
            enabled=enabled,
        )

    async def get_all_flags(self) -> dict:
        """Get all current flag states for debugging."""
        result = {"boolean": {}, "percentage": {}, "tenant_overrides": {}}
        try:
            bool_keys = await self._redis.keys(f"{self.FLAG_BOOL_PREFIX}*")
            for key in bool_keys:
                name = key.decode().replace(self.FLAG_BOOL_PREFIX, "")
                val = await self._redis.get(key)
                result["boolean"][name] = val.decode() == "1" if val else None

            pct_keys = await self._redis.keys(f"{self.FLAG_PCT_PREFIX}*")
            for key in pct_keys:
                name = key.decode().replace(self.FLAG_PCT_PREFIX, "")
                val = await self._redis.get(key)
                result["percentage"][name] = float(val.decode()) if val else None
        except RedisError as e:
            logger.error("get_all_flags_error", error=str(e))
        return result


class PlatformFlags:
    """Platform-wide feature flag constants. Use these instead of magic strings."""

    NEW_ROUTING_ALGORITHM = "new_routing_algorithm"  # A/B test new gateway routing
    AI_OPS_ENABLED = "ai_ops_enabled"  # Enable/disable AI Ops agent
    SCHEMA_VALIDATION_STRICT = (
        "schema_validation_strict"  # Enforce schema validation on publish
    )
    FRAUD_SERVICE_ASYNC = "fraud_service_async"  # Move fraud check to async
    FRAUD_SERVICE_FAIL_CLOSED = (
        "fraud_service_fail_closed"  # Reject on fraud service timeout
    )
    ENHANCED_IDEMPOTENCY = "enhanced_idempotency"  # 3-layer vs 2-layer idempotency
    KARPENTER_BACKGROUND_NODES = (
        "karpenter_background_nodes"  # Enable Karpenter for background
    )
    HMAC_FINGERPRINT_V2 = "hmac_fingerprint_v2"  # Use new HMAC key version 2
    API_V2_ENABLED = "api_v2_enabled"  # Enable /v2 API endpoints
