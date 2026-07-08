"""
ResilientRedis — Redis client with circuit breaker and graceful degradation.

PCI DSS context:
- Redis stores idempotency keys, session tokens, rate limit counters, and
  feature flags. A hard Redis failure must NOT cause cascading payment failures.
- Circuit breaker prevents thundering herd against a degraded Redis node.
- Each fallback decision is documented with its PCI DSS implication.

Circuit breaker states:
  CLOSED    -> Normal operation. All Redis calls pass through.
  OPEN      -> Redis is down. Calls fail immediately without hitting Redis.
               Auto-resets to HALF-OPEN after recovery_timeout (default 30s).
  HALF-OPEN -> One probe call is allowed through; success closes circuit.

Failure threshold: 3 consecutive failures -> OPEN
Reset timeout:     30 seconds
"""

import enum
import time
from typing import Any, Optional, List, Union
import structlog
from redis.asyncio import Redis
from redis.exceptions import RedisError, ConnectionError as RedisConnectionError
from prometheus_client import Counter, Gauge, Histogram

logger = structlog.get_logger()

# ─────────────────────────────────────────────────────────────────────────────
# Prometheus metrics
# ─────────────────────────────────────────────────────────────────────────────

redis_circuit_breaker_state = Gauge(
    "redis_circuit_breaker_state",
    "Circuit breaker state: 0=CLOSED (healthy), 1=OPEN (degraded), 2=HALF_OPEN (probing)",
    ["instance"],
)

redis_circuit_transitions = Counter(
    "redis_circuit_breaker_transitions_total",
    "Number of circuit breaker state transitions",
    ["instance", "from_state", "to_state"],
)

redis_errors_total = Counter(
    "redis_errors_total",
    "Total Redis errors by operation type",
    ["operation", "error_type"],
)

redis_fallbacks_total = Counter(
    "redis_fallbacks_total",
    "Total times a Redis call was skipped due to open circuit",
    ["operation"],
)

redis_operation_duration = Histogram(
    "redis_operation_duration_seconds",
    "Duration of Redis operations",
    ["operation"],
    buckets=[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0],
)


class CircuitState(enum.Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


# Circuit breaker thresholds
_FAILURE_THRESHOLD = 3  # consecutive failures before opening
_CIRCUIT_RESET_SECONDS = 30  # seconds before attempting HALF-OPEN probe


class ResilientRedis:
    """
    Redis wrapper with circuit breaker (3 failures / 30s) and per-operation
    graceful degradation.

    Args:
        redis:             Underlying redis.asyncio.Redis instance.
        failure_threshold: Consecutive failures before circuit opens. Default 3.
        recovery_timeout:  Seconds OPEN before half-open probe. Default 30.
        name:              Instance name for metrics labels.

    Usage:
        redis = ResilientRedis(Redis.from_url(settings.REDIS_URL))
        value = await redis.get("my-key")          # returns None if Redis down
        acquired = await redis.setnx("lock:id", 1) # returns False if Redis down (fall back to DB)
    """

    def __init__(
        self,
        redis: Redis,
        failure_threshold: int = _FAILURE_THRESHOLD,
        recovery_timeout: float = _CIRCUIT_RESET_SECONDS,
        name: str = "default",
    ) -> None:
        self._redis = redis
        self._failure_threshold = failure_threshold
        self._recovery_timeout = recovery_timeout
        self._name = name

        self._state = CircuitState.CLOSED
        self._consecutive_failures: int = 0
        self._circuit_open_until: float = 0.0  # monotonic epoch; 0 = closed

        self._log = logger.bind(redis_instance=name)
        redis_circuit_breaker_state.labels(instance=name).set(0)

    # ------------------------------------------------------------------
    # Circuit breaker internals
    # ------------------------------------------------------------------

    def _is_circuit_open(self) -> bool:
        """
        Return True if the circuit is OPEN (Redis calls should be skipped).
        Transitions to HALF-OPEN after recovery_timeout elapses.
        """
        if self._state == CircuitState.CLOSED:
            return False
        if self._state == CircuitState.OPEN:
            if time.monotonic() >= self._circuit_open_until:
                # Recovery window elapsed — allow one probe through
                self._transition(CircuitState.HALF_OPEN)
                return False
            return True
        # HALF_OPEN — allow the probe through
        return False

    def _transition(self, new_state: CircuitState) -> None:
        """Transition to a new circuit state, updating metrics and logs."""
        old_state = self._state
        if old_state == new_state:
            return
        self._state = new_state
        state_value = {
            CircuitState.CLOSED: 0,
            CircuitState.OPEN: 1,
            CircuitState.HALF_OPEN: 2,
        }[new_state]
        redis_circuit_breaker_state.labels(instance=self._name).set(state_value)
        redis_circuit_transitions.labels(
            instance=self._name,
            from_state=old_state.value,
            to_state=new_state.value,
        ).inc()
        self._log.warning(
            "redis_circuit_state_change",
            from_state=old_state.value,
            to_state=new_state.value,
            failure_count=self._consecutive_failures,
        )

    def _on_success(self) -> None:
        """Called after a successful Redis operation. Resets failure count."""
        if self._state != CircuitState.CLOSED:
            self._transition(CircuitState.CLOSED)
        self._consecutive_failures = 0
        self._circuit_open_until = 0.0

    def _on_failure(self, operation: str, error: Exception) -> None:
        """
        Called after a failed Redis operation.
        Opens the circuit after failure_threshold consecutive failures.
        """
        self._consecutive_failures += 1
        redis_errors_total.labels(
            operation=operation, error_type=type(error).__name__
        ).inc()

        self._log.warning(
            "redis_operation_failed",
            operation=operation,
            error=str(error),
            error_type=type(error).__name__,
            consecutive_failures=self._consecutive_failures,
            threshold=self._failure_threshold,
        )

        if self._consecutive_failures >= self._failure_threshold:
            self._circuit_open_until = time.monotonic() + self._recovery_timeout
            self._transition(CircuitState.OPEN)
            self._log.error(
                "redis_circuit_breaker_opened",
                reset_in_seconds=self._recovery_timeout,
                consecutive_failures=self._consecutive_failures,
            )

    # ------------------------------------------------------------------
    # Redis operations with fallbacks
    # ------------------------------------------------------------------

    async def get(self, key: str) -> Optional[bytes]:
        """
        GET key.

        Fallback: returns None if Redis is unavailable.

        PCI DSS implication: Feature flags and rate limit counters will use
        their default values. Idempotency keys will be treated as cache miss
        (higher risk of duplicate processing — acceptable for short outages).
        """
        if self._is_circuit_open():
            redis_fallbacks_total.labels(operation="get").inc()
            return None
        start = time.monotonic()
        try:
            result = await self._redis.get(key)
            redis_operation_duration.labels(operation="get").observe(
                time.monotonic() - start
            )
            self._on_success()
            return result
        except (RedisError, RedisConnectionError, OSError) as e:
            self._on_failure("get", e)
            return None

    async def set(
        self,
        key: str,
        value: Union[str, bytes, int, float],
        ex: Optional[int] = None,
        px: Optional[int] = None,
    ) -> Optional[bool]:
        """
        SET key value [EX seconds] [PX milliseconds].

        Fallback: silently drops the write if Redis is unavailable.

        PCI DSS implication: Session and cache writes will be lost during
        outage. On recovery, the next read will be a cache miss and the
        value will be recomputed from the authoritative source (DB).
        """
        if self._is_circuit_open():
            redis_fallbacks_total.labels(operation="set").inc()
            return None
        start = time.monotonic()
        try:
            result = await self._redis.set(key, value, ex=ex, px=px)
            redis_operation_duration.labels(operation="set").observe(
                time.monotonic() - start
            )
            self._on_success()
            return result
        except (RedisError, RedisConnectionError, OSError) as e:
            self._on_failure("set", e)
            return None

    async def setex(
        self, key: str, seconds: int, value: Union[str, int]
    ) -> Optional[bool]:
        """
        SETEX key seconds value.

        Fallback: None (write dropped).
        """
        if self._is_circuit_open():
            redis_fallbacks_total.labels(operation="setex").inc()
            return None
        start = time.monotonic()
        try:
            result = await self._redis.setex(key, seconds, value)
            redis_operation_duration.labels(operation="setex").observe(
                time.monotonic() - start
            )
            self._on_success()
            return result
        except (RedisError, RedisConnectionError, OSError) as e:
            self._on_failure("setex", e)
            return None

    async def setnx(
        self,
        key: str,
        value: Union[str, bytes, int, float],
        ex: Optional[int] = None,
    ) -> bool:
        """
        SETNX key value — atomic set-if-not-exists for idempotency locks.

        Fallback: returns False (lock NOT acquired) when circuit is OPEN.

        Rationale for fail-closed (False) on Redis outage:
        Returning False signals the caller that the lock could not be acquired.
        The caller MUST then fall back to the DB-level UNIQUE constraint on
        payment_id (idempotency table) to determine whether the operation has
        already run. This is safer than fail-open (True) which would allow
        concurrent workers to both believe they hold the lock.

        Caller contract:
            locked = await redis.setnx("idempotency:pay_123", 1, ex=300)
            if not locked:
                # Check DB idempotency table before proceeding.
                # Redis may be down OR another worker holds the lock.
                if await db_idempotency_check(payment_id):
                    return existing_result
                # DB says it's new — proceed (DB constraint is the safety net)

        PCI DSS implication: Short Redis outages will cause all idempotency
        checks to fall to the DB layer. The DB UNIQUE constraint prevents
        actual duplicates; the only risk is increased DB load.
        """
        if self._is_circuit_open():
            redis_fallbacks_total.labels(operation="setnx").inc()
            self._log.warning(
                "setnx_circuit_open_fail_closed",
                key=key,
                note="Returning False — caller must check DB idempotency table",
            )
            return False
        start = time.monotonic()
        try:
            if ex is not None:
                result = await self._redis.set(key, value, nx=True, ex=ex)
            else:
                result = await self._redis.set(key, value, nx=True)
            redis_operation_duration.labels(operation="setnx").observe(
                time.monotonic() - start
            )
            self._on_success()
            # Redis returns True if key was set (lock acquired), None if key already existed
            return result is True
        except (RedisError, RedisConnectionError, OSError) as e:
            self._on_failure("setnx", e)
            return False

    async def delete(self, *keys: str) -> int:
        """
        DEL key [key ...].

        Fallback: returns 0 (no keys deleted) if Redis is unavailable.

        PCI DSS implication: Stale idempotency keys and session tokens may
        persist longer than intended. TTL-based expiry cleans them up.
        """
        if self._is_circuit_open():
            redis_fallbacks_total.labels(operation="delete").inc()
            return 0
        start = time.monotonic()
        try:
            result = await self._redis.delete(*keys)
            redis_operation_duration.labels(operation="delete").observe(
                time.monotonic() - start
            )
            self._on_success()
            return result
        except (RedisError, RedisConnectionError, OSError) as e:
            self._on_failure("delete", e)
            return 0

    async def incr(self, key: str) -> Optional[int]:
        """
        INCR key.

        Fallback: returns None if Redis is unavailable.

        PCI DSS implication: Rate limit counters will not increment during
        outage. Acceptable for short outages; API gateway provides secondary
        rate limiting control.
        """
        if self._is_circuit_open():
            redis_fallbacks_total.labels(operation="incr").inc()
            return None
        start = time.monotonic()
        try:
            result = await self._redis.incr(key)
            redis_operation_duration.labels(operation="incr").observe(
                time.monotonic() - start
            )
            self._on_success()
            return result
        except (RedisError, RedisConnectionError, OSError) as e:
            self._on_failure("incr", e)
            return None

    async def incrby(self, key: str, amount: int) -> Optional[int]:
        """
        INCRBY key amount.

        Fallback: returns None.
        """
        if self._is_circuit_open():
            redis_fallbacks_total.labels(operation="incrby").inc()
            return None
        start = time.monotonic()
        try:
            result = await self._redis.incrby(key, amount)
            redis_operation_duration.labels(operation="incrby").observe(
                time.monotonic() - start
            )
            self._on_success()
            return result
        except (RedisError, RedisConnectionError, OSError) as e:
            self._on_failure("incrby", e)
            return None

    async def expire(self, key: str, seconds: int) -> bool:
        """
        EXPIRE key seconds.

        Fallback: returns False if Redis is unavailable.

        PCI DSS implication: Keys without TTL may persist beyond their
        intended lifetime. TTL sweep job provides secondary cleanup.
        """
        if self._is_circuit_open():
            redis_fallbacks_total.labels(operation="expire").inc()
            return False
        start = time.monotonic()
        try:
            result = await self._redis.expire(key, seconds)
            redis_operation_duration.labels(operation="expire").observe(
                time.monotonic() - start
            )
            self._on_success()
            return bool(result)
        except (RedisError, RedisConnectionError, OSError) as e:
            self._on_failure("expire", e)
            return False

    async def exists(self, *keys: str) -> int:
        """
        EXISTS key [key ...].

        Fallback: returns 0 (assume key does not exist).
        """
        if self._is_circuit_open():
            redis_fallbacks_total.labels(operation="exists").inc()
            return 0
        start = time.monotonic()
        try:
            result = await self._redis.exists(*keys)
            redis_operation_duration.labels(operation="exists").observe(
                time.monotonic() - start
            )
            self._on_success()
            return result
        except (RedisError, RedisConnectionError, OSError) as e:
            self._on_failure("exists", e)
            return 0

    async def hget(self, name: str, key: str) -> Optional[str]:
        """
        HGET name key.

        Fallback: returns None.
        """
        if self._is_circuit_open():
            redis_fallbacks_total.labels(operation="hget").inc()
            return None
        start = time.monotonic()
        try:
            result = await self._redis.hget(name, key)
            redis_operation_duration.labels(operation="hget").observe(
                time.monotonic() - start
            )
            self._on_success()
            return result
        except (RedisError, RedisConnectionError, OSError) as e:
            self._on_failure("hget", e)
            return None

    async def hset(self, name: str, key: str, value: Union[str, int]) -> int:
        """
        HSET name key value.

        Fallback: returns 0.
        """
        if self._is_circuit_open():
            redis_fallbacks_total.labels(operation="hset").inc()
            return 0
        start = time.monotonic()
        try:
            result = await self._redis.hset(name, key, value)
            redis_operation_duration.labels(operation="hset").observe(
                time.monotonic() - start
            )
            self._on_success()
            return result
        except (RedisError, RedisConnectionError, OSError) as e:
            self._on_failure("hset", e)
            return 0

    async def hgetall(self, name: str) -> dict:
        """
        HGETALL name.

        Fallback: returns {} (empty dict).
        """
        if self._is_circuit_open():
            redis_fallbacks_total.labels(operation="hgetall").inc()
            return {}
        start = time.monotonic()
        try:
            result = await self._redis.hgetall(name)
            redis_operation_duration.labels(operation="hgetall").observe(
                time.monotonic() - start
            )
            self._on_success()
            return result
        except (RedisError, RedisConnectionError, OSError) as e:
            self._on_failure("hgetall", e)
            return {}

    async def zadd(
        self, key: str, mapping: dict, nx: bool = False, xx: bool = False
    ) -> int:
        """
        ZADD key [NX|XX] member score [...].

        Fallback: returns 0 if Redis is unavailable.

        PCI DSS implication: Sorted sets are used for sliding window rate
        limiting. Degraded during outage — same trade-off as incr.
        """
        if self._is_circuit_open():
            redis_fallbacks_total.labels(operation="zadd").inc()
            return 0
        start = time.monotonic()
        try:
            result = await self._redis.zadd(key, mapping, nx=nx, xx=xx)
            redis_operation_duration.labels(operation="zadd").observe(
                time.monotonic() - start
            )
            self._on_success()
            return result
        except (RedisError, RedisConnectionError, OSError) as e:
            self._on_failure("zadd", e)
            return 0

    async def zrange(
        self,
        key: str,
        start: int,
        stop: int,
        withscores: bool = False,
    ) -> List[Any]:
        """
        ZRANGE key start stop [WITHSCORES].

        Fallback: returns empty list if Redis is unavailable.

        PCI DSS implication: Sliding window rate limit checks will see an
        empty window and allow all requests through (fail-open).
        """
        if self._is_circuit_open():
            redis_fallbacks_total.labels(operation="zrange").inc()
            return []
        t = time.monotonic()
        try:
            result = await self._redis.zrange(key, start, stop, withscores=withscores)
            redis_operation_duration.labels(operation="zrange").observe(
                time.monotonic() - t
            )
            self._on_success()
            return result
        except (RedisError, RedisConnectionError, OSError) as e:
            self._on_failure("zrange", e)
            return []

    async def zremrangebyscore(
        self, key: str, min_score: Union[float, str], max_score: Union[float, str]
    ) -> int:
        """
        ZREMRANGEBYSCORE key min max.

        Fallback: returns 0 if Redis is unavailable.

        PCI DSS implication: Expired sliding window entries won't be pruned
        during outage. Memory usage may grow slightly. Not a security risk.
        """
        if self._is_circuit_open():
            redis_fallbacks_total.labels(operation="zremrangebyscore").inc()
            return 0
        start = time.monotonic()
        try:
            result = await self._redis.zremrangebyscore(key, min_score, max_score)
            redis_operation_duration.labels(operation="zremrangebyscore").observe(
                time.monotonic() - start
            )
            self._on_success()
            return result
        except (RedisError, RedisConnectionError, OSError) as e:
            self._on_failure("zremrangebyscore", e)
            return 0

    async def ping(self) -> bool:
        """
        PING — health check.

        Fallback: returns False if Redis is unavailable.
        Used by /health endpoints. Ping failures DO trip the circuit breaker.
        """
        start = time.monotonic()
        try:
            await self._redis.ping()
            redis_operation_duration.labels(operation="ping").observe(
                time.monotonic() - start
            )
            self._on_success()
            return True
        except (RedisError, RedisConnectionError, OSError) as e:
            self._on_failure("ping", e)
            return False

    async def aclose(self) -> None:
        """Close the underlying Redis connection."""
        await self._redis.aclose()

    # ------------------------------------------------------------------
    # Circuit breaker status
    # ------------------------------------------------------------------

    @property
    def circuit_state(self) -> CircuitState:
        """Current circuit breaker state."""
        return self._state

    @property
    def is_healthy(self) -> bool:
        """True if the circuit is CLOSED (Redis is responding normally)."""
        return self._state == CircuitState.CLOSED

    @property
    def consecutive_failures(self) -> int:
        """Number of consecutive failures since last success."""
        return self._consecutive_failures

    def health_dict(self) -> dict:
        """Return a dict suitable for inclusion in a /health endpoint response."""
        return {
            "redis": {
                "instance": self._name,
                "circuit_state": self._state.value,
                "consecutive_failures": self._consecutive_failures,
                "healthy": self.is_healthy,
            }
        }


# ─────────────────────────────────────────────────────────────────────────────
# Factory helper
# ─────────────────────────────────────────────────────────────────────────────


def create_resilient_redis(
    url: str,
    name: str = "default",
    failure_threshold: int = _FAILURE_THRESHOLD,
    recovery_timeout: float = _CIRCUIT_RESET_SECONDS,
    **redis_kwargs: Any,
) -> ResilientRedis:
    """
    Create a ResilientRedis from a URL string.

    Args:
        url:               Redis connection URL (e.g. "redis://localhost:6379/0").
        name:              Identifier for observability (e.g. "idempotency").
        failure_threshold: Failures before opening circuit. Default 3.
        recovery_timeout:  Seconds open before half-open probe. Default 30.
        **redis_kwargs:    Extra kwargs passed to Redis.from_url().

    Returns:
        ResilientRedis instance ready for use.

    Example:
        redis = create_resilient_redis(
            os.environ["REDIS_URL"],
            name="payment-service",
            socket_timeout=1.0,
        )
    """
    client = Redis.from_url(url, decode_responses=True, **redis_kwargs)
    return ResilientRedis(
        redis=client,
        failure_threshold=failure_threshold,
        recovery_timeout=recovery_timeout,
        name=name,
    )
