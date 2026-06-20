"""
Circuit Breaker pattern for gateway integrations.
States: CLOSED (normal) → OPEN (failing) → HALF-OPEN (testing recovery)

Uses Redis for distributed state — all Payment Service pods share circuit state.
If Stripe fails for pod A, pods B and C will also stop sending to Stripe.
"""
import time
import asyncio
from enum import Enum
from typing import Dict, Optional
import redis.asyncio as aioredis
import structlog

logger = structlog.get_logger(__name__)


class CircuitState(str, Enum):
    CLOSED = "CLOSED"        # Normal operation
    OPEN = "OPEN"            # Failing — reject requests immediately
    HALF_OPEN = "HALF_OPEN"  # Testing if service recovered


class CircuitBreakerOpen(Exception):
    """Raised when circuit is OPEN and request is rejected."""
    pass


class DistributedCircuitBreaker:
    """
    Redis-backed circuit breaker for distributed systems.
    
    All service pods share circuit state via Redis.
    This prevents a failing gateway from being hammered by all pods.
    """

    def __init__(
        self,
        redis: aioredis.Redis,
        name: str,
        failure_threshold: int = 5,
        timeout_seconds: int = 60,
        half_open_requests: int = 3,
    ):
        self.redis = redis
        self.name = name
        self.failure_threshold = failure_threshold
        self.timeout_seconds = timeout_seconds
        self.half_open_requests = half_open_requests

        self._state_key = f"cb:state:{name}"
        self._failure_key = f"cb:failures:{name}"
        self._last_failure_key = f"cb:last_failure:{name}"
        self._half_open_key = f"cb:half_open:{name}"

    async def get_state(self) -> CircuitState:
        state_val = await self.redis.get(self._state_key)
        if not state_val:
            return CircuitState.CLOSED

        state = CircuitState(state_val)

        if state == CircuitState.OPEN:
            # Check if timeout has elapsed → transition to HALF_OPEN
            last_failure = await self.redis.get(self._last_failure_key)
            if last_failure and (time.time() - float(last_failure)) > self.timeout_seconds:
                await self._transition_to_half_open()
                return CircuitState.HALF_OPEN

        return state

    async def call(self, coro):
        """
        Execute coroutine through the circuit breaker.
        Tracks failures and trips the breaker when threshold is exceeded.
        """
        state = await self.get_state()

        if state == CircuitState.OPEN:
            logger.warning("circuit_breaker_open_reject", gateway=self.name)
            raise CircuitBreakerOpen(self.name)

        if state == CircuitState.HALF_OPEN:
            # Allow limited test requests through
            probe_count = await self.redis.incr(self._half_open_key)
            if probe_count > self.half_open_requests:
                raise CircuitBreakerOpen(self.name)

        try:
            result = await coro
            await self._on_success(state)
            return result
        except Exception as e:
            await self._on_failure()
            raise

    async def _on_success(self, previous_state: CircuitState) -> None:
        if previous_state == CircuitState.HALF_OPEN:
            # Successful test — close the circuit
            await self._transition_to_closed()
            logger.info("circuit_breaker_closed", gateway=self.name)
        else:
            # Reset failure count on success
            await self.redis.delete(self._failure_key)

    async def _on_failure(self) -> None:
        failures = await self.redis.incr(self._failure_key)
        await self.redis.set(self._last_failure_key, time.time())

        if failures >= self.failure_threshold:
            await self._transition_to_open()
            logger.error(
                "circuit_breaker_tripped",
                gateway=self.name,
                failures=failures,
                threshold=self.failure_threshold,
            )

    async def _transition_to_open(self) -> None:
        await self.redis.set(self._state_key, CircuitState.OPEN, ex=self.timeout_seconds * 2)
        await self.redis.set(self._last_failure_key, time.time())

    async def _transition_to_half_open(self) -> None:
        await self.redis.set(self._state_key, CircuitState.HALF_OPEN, ex=30)
        await self.redis.set(self._half_open_key, 0, ex=30)

    async def _transition_to_closed(self) -> None:
        await self.redis.delete(self._state_key)
        await self.redis.delete(self._failure_key)
        await self.redis.delete(self._half_open_key)
