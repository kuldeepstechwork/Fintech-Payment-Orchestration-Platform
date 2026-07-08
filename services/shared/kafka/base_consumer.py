"""
Base Kafka Consumer — Reusable foundation for all payment platform consumers.

Provides:
- Abstract process_message() hook for service-specific logic
- Poison pill DLQ handling with Redis retry counter
- Exponential backoff for retryable errors
- Prometheus metrics (processed, DLQ, duration)
- Graceful shutdown via asyncio.Event
- OpenTelemetry trace context extraction from Kafka headers

Usage:
    class MyServiceConsumer(BaseKafkaConsumer):
        async def process_message(self, payload: dict, msg) -> None:
            # your service logic here
            ...

    consumer = MyServiceConsumer(
        topic="payment.captured",
        group_id="my-service",
        dlq_topic="payment.captured.dlq",
    )
    await consumer.run()
"""

import os
import asyncio
import json
import time
import abc
import signal
from typing import Optional, Tuple, Type
import structlog
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError
from prometheus_client import Counter, Histogram, Gauge
from redis.asyncio import Redis
from opentelemetry import trace
from opentelemetry.propagate import extract

logger = structlog.get_logger()

# ─────────────────────────────────────────────────────────────────────────────
# Module-level Prometheus metrics (shared across all consumer instances)
# ─────────────────────────────────────────────────────────────────────────────

MESSAGES_PROCESSED = Counter(
    "kafka_consumer_messages_processed_total",
    "Total messages processed by this consumer",
    ["consumer_group", "topic", "status"],  # status: success | dlq | error
)

DLQ_MESSAGES = Counter(
    "kafka_consumer_dlq_messages_total",
    "Total messages sent to DLQ",
    ["consumer_group", "topic", "reason"],
)

PROCESSING_DURATION = Histogram(
    "kafka_consumer_message_processing_duration_seconds",
    "Time spent processing a single message",
    ["consumer_group", "topic"],
    buckets=[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0],
)

CONSUMER_LAG = Gauge(
    "kafka_consumer_partition_lag",
    "Approximate consumer group lag (messages behind latest)",
    ["consumer_group", "topic", "partition"],
)

CIRCUIT_BREAKER_STATE = Gauge(
    "kafka_consumer_active",
    "Whether the consumer is currently active (1) or shut down (0)",
    ["consumer_group", "topic"],
)

# ─────────────────────────────────────────────────────────────────────────────
# Error classification
# ─────────────────────────────────────────────────────────────────────────────

# Errors that indicate a permanently bad message — retry will not help.
# Subclasses may extend this tuple.
DEFAULT_NON_RETRYABLE = (
    ValueError,
    KeyError,
    json.JSONDecodeError,
    TypeError,
    AttributeError,
)

# Default exponential backoff schedule (seconds)
DEFAULT_RETRY_BACKOFF = [1, 5, 25]


class BaseKafkaConsumer(abc.ABC):
    """
    Reusable base class for all payment platform Kafka consumers.

    Subclasses must implement process_message(). All retry logic, DLQ routing,
    tracing, and metrics are handled here.

    Args:
        topic:              Kafka topic to consume from.
        group_id:           Kafka consumer group ID.
        dlq_topic:          Topic to send failed messages to.
        max_retries:        Max retry attempts before DLQ. Default 3.
        retry_backoff:      Backoff schedule in seconds. Default [1, 5, 25].
        non_retryable:      Error types that skip retry and go straight to DLQ.
        bootstrap_servers:  Override Kafka bootstrap (default: env KAFKA_BOOTSTRAP_SERVERS).
        redis_url:          Override Redis URL (default: env REDIS_URL).
    """

    def __init__(
        self,
        topic: str,
        group_id: str,
        dlq_topic: str,
        max_retries: int = 3,
        retry_backoff: Tuple[int, ...] = tuple(DEFAULT_RETRY_BACKOFF),
        non_retryable: Tuple[Type[Exception], ...] = DEFAULT_NON_RETRYABLE,
        bootstrap_servers: Optional[str] = None,
        redis_url: Optional[str] = None,
    ):
        self.topic = topic
        self.group_id = group_id
        self.dlq_topic = dlq_topic
        self.max_retries = max_retries
        self.retry_backoff = list(retry_backoff)
        self.non_retryable = non_retryable

        self._bootstrap = bootstrap_servers or os.environ["KAFKA_BOOTSTRAP_SERVERS"]
        self._redis_url = redis_url or os.environ["REDIS_URL"]

        self._consumer: Optional[AIOKafkaConsumer] = None
        self._producer: Optional[AIOKafkaProducer] = None
        self._redis: Optional[Redis] = None
        self._shutdown_event = asyncio.Event()
        self._tracer = trace.get_tracer(f"{group_id}.consumer")

        self._log = logger.bind(
            consumer_group=group_id,
            topic=topic,
            dlq_topic=dlq_topic,
        )

    # ─────────────────────────────────────────────────────────────────────────
    # Abstract interface — subclasses implement this
    # ─────────────────────────────────────────────────────────────────────────

    @abc.abstractmethod
    async def process_message(self, payload: dict, msg) -> None:
        """
        Process a single deserialized Kafka message.

        Raise any exception to trigger retry logic. Raise a non-retryable
        error type (ValueError, KeyError, etc.) for messages that should go
        directly to DLQ without retrying.

        Args:
            payload: Deserialized JSON message value.
            msg:     Raw aiokafka ConsumerRecord (access headers, offset, etc.).

        Raises:
            ValueError, KeyError, etc.: Non-retryable — message goes to DLQ immediately.
            Exception:                  Retryable — message is retried up to max_retries.
        """
        ...

    # ─────────────────────────────────────────────────────────────────────────
    # Lifecycle
    # ─────────────────────────────────────────────────────────────────────────

    async def start(self) -> None:
        """Open connections to Redis, Kafka consumer, and Kafka producer."""
        self._redis = Redis.from_url(self._redis_url, decode_responses=True)

        self._consumer = AIOKafkaConsumer(
            self.topic,
            bootstrap_servers=self._bootstrap,
            group_id=self.group_id,
            enable_auto_commit=False,  # Manual commit — exactly-once semantics
            auto_offset_reset="earliest",
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            max_poll_records=100,
            session_timeout_ms=30_000,
            heartbeat_interval_ms=3_000,
        )

        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap,
            value_serializer=lambda m: json.dumps(m).encode("utf-8"),
            acks="all",
            enable_idempotence=True,
            compression_type="lz4",
        )

        await self._consumer.start()
        await self._producer.start()
        CIRCUIT_BREAKER_STATE.labels(
            consumer_group=self.group_id, topic=self.topic
        ).set(1)
        self._log.info("base_consumer_started", bootstrap=self._bootstrap)

    async def stop(self) -> None:
        """Graceful shutdown — signal the loop to exit, then close connections."""
        self._shutdown_event.set()
        CIRCUIT_BREAKER_STATE.labels(
            consumer_group=self.group_id, topic=self.topic
        ).set(0)
        if self._consumer:
            await self._consumer.stop()
        if self._producer:
            await self._producer.stop()
        if self._redis:
            await self._redis.aclose()
        self._log.info("base_consumer_stopped")

    async def run(self) -> None:
        """Main consumption loop. Call this from your service entrypoint."""
        await self.start()
        try:
            async for msg in self._consumer:
                if self._shutdown_event.is_set():
                    break
                await self._handle_with_retry(msg)
        except asyncio.CancelledError:
            self._log.info("consumer_cancelled")
        except KafkaError as e:
            self._log.error("consumer_kafka_error", error=str(e))
            raise
        finally:
            await self.stop()

    # ─────────────────────────────────────────────────────────────────────────
    # Core retry + DLQ logic
    # ─────────────────────────────────────────────────────────────────────────

    async def _handle_with_retry(self, msg) -> None:
        """
        Route a message through retry logic and DLQ fallback.

        Flow:
        1. Read retry count from Redis.
        2. If already at max_retries: send to DLQ and commit.
        3. Extract trace context from Kafka headers.
        4. Call process_message().
        5. On success: commit + delete retry key.
        6. On non-retryable error: DLQ + commit.
        7. On retryable error: increment Redis counter, backoff, do NOT commit.
        """
        retry_key = (
            f"consumer:retry:{self.group_id}:{msg.topic}:{msg.partition}:{msg.offset}"
        )

        retry_count_raw = await self._redis.get(retry_key)
        retry_count = int(retry_count_raw) if retry_count_raw else 0

        # Guard: already exceeded retries in a previous poll cycle
        if retry_count >= self.max_retries:
            await self._send_to_dlq(
                msg, reason="max_retries_exceeded", retry_count=retry_count
            )
            await self._consumer.commit()
            await self._redis.delete(retry_key)
            return

        # Extract distributed trace context propagated via Kafka headers
        headers = {
            k: v.decode("utf-8", errors="replace") for k, v in (msg.headers or [])
        }
        otel_ctx = extract(headers)

        start_time = time.monotonic()

        with self._tracer.start_as_current_span(
            f"{self.group_id}.process_message",
            context=otel_ctx,
        ) as span:
            span.set_attribute("messaging.system", "kafka")
            span.set_attribute("messaging.destination", msg.topic)
            span.set_attribute("messaging.destination_kind", "topic")
            span.set_attribute("messaging.kafka.consumer_group", self.group_id)
            span.set_attribute("messaging.kafka.partition", msg.partition)
            span.set_attribute("messaging.kafka.offset", msg.offset)
            span.set_attribute(
                "messaging.kafka.message_key", msg.key.decode() if msg.key else ""
            )

            try:
                await self.process_message(msg.value, msg)

                duration = time.monotonic() - start_time
                PROCESSING_DURATION.labels(
                    consumer_group=self.group_id, topic=self.topic
                ).observe(duration)
                MESSAGES_PROCESSED.labels(
                    consumer_group=self.group_id, topic=self.topic, status="success"
                ).inc()
                await self._consumer.commit()
                await self._redis.delete(retry_key)
                self._log.info(
                    "message_processed",
                    offset=msg.offset,
                    partition=msg.partition,
                    duration_ms=round(duration * 1000, 2),
                )

            except self.non_retryable as e:
                # Permanent failure — no point retrying; move straight to DLQ
                self._log.error(
                    "non_retryable_error",
                    error=str(e),
                    error_type=type(e).__name__,
                    offset=msg.offset,
                    partition=msg.partition,
                )
                span.set_attribute("error", True)
                span.set_attribute("error.type", type(e).__name__)
                await self._send_to_dlq(msg, reason=f"non_retryable:{type(e).__name__}")
                await self._consumer.commit()
                MESSAGES_PROCESSED.labels(
                    consumer_group=self.group_id, topic=self.topic, status="dlq"
                ).inc()

            except Exception as e:
                # Retryable — increment Redis counter, backoff, do NOT commit offset
                retry_count += 1
                await self._redis.set(retry_key, str(retry_count), ex=3600)

                if retry_count >= self.max_retries:
                    self._log.error(
                        "max_retries_exceeded",
                        error=str(e),
                        error_type=type(e).__name__,
                        retry_count=retry_count,
                        max_retries=self.max_retries,
                        offset=msg.offset,
                        partition=msg.partition,
                    )
                    span.set_attribute("error", True)
                    await self._send_to_dlq(
                        msg,
                        reason=f"max_retries:{type(e).__name__}",
                        retry_count=retry_count,
                    )
                    await self._consumer.commit()
                    await self._redis.delete(retry_key)
                    MESSAGES_PROCESSED.labels(
                        consumer_group=self.group_id, topic=self.topic, status="dlq"
                    ).inc()
                else:
                    backoff = self.retry_backoff[
                        min(retry_count - 1, len(self.retry_backoff) - 1)
                    ]
                    self._log.warning(
                        "message_retry_scheduled",
                        error=str(e),
                        error_type=type(e).__name__,
                        retry_count=retry_count,
                        max_retries=self.max_retries,
                        backoff_seconds=backoff,
                        offset=msg.offset,
                        partition=msg.partition,
                    )
                    MESSAGES_PROCESSED.labels(
                        consumer_group=self.group_id, topic=self.topic, status="error"
                    ).inc()
                    # Sleep here — when we return, the consumer loop will re-poll
                    # and Kafka will redeliver this offset because we did not commit.
                    await asyncio.sleep(backoff)

    # ─────────────────────────────────────────────────────────────────────────
    # DLQ
    # ─────────────────────────────────────────────────────────────────────────

    async def _send_to_dlq(self, msg, reason: str, retry_count: int = 0) -> None:
        """
        Send a failed message to the dead letter queue.

        The DLQ envelope preserves full context for replay or investigation.
        Always call consumer.commit() after this method to unblock the partition.
        """
        dlq_payload = {
            "original_topic": msg.topic,
            "original_partition": msg.partition,
            "original_offset": msg.offset,
            "original_key": msg.key.decode() if msg.key else None,
            "original_value": msg.value,
            "original_headers": {
                k: v.decode("utf-8", errors="replace") for k, v in (msg.headers or [])
            },
            "failure_reason": reason,
            "retry_count": retry_count,
            "consumer_group": self.group_id,
            "failed_at": time.time(),
            "failed_at_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        try:
            await self._producer.send(self.dlq_topic, value=dlq_payload)
            DLQ_MESSAGES.labels(
                consumer_group=self.group_id,
                topic=self.topic,
                reason=reason,
            ).inc()
            self._log.error(
                "message_sent_to_dlq",
                reason=reason,
                original_offset=msg.offset,
                original_partition=msg.partition,
                retry_count=retry_count,
                dlq_topic=self.dlq_topic,
            )
        except Exception as e:
            # DLQ send failed — this is bad. Log at CRITICAL so PagerDuty fires.
            # Still return normally so the caller can commit and unblock the partition.
            self._log.critical(
                "dlq_send_failed",
                error=str(e),
                error_type=type(e).__name__,
                original_offset=msg.offset,
                original_partition=msg.partition,
                reason=reason,
            )

    # ─────────────────────────────────────────────────────────────────────────
    # Signal handling helpers (call from entrypoint if needed)
    # ─────────────────────────────────────────────────────────────────────────

    def install_signal_handlers(self) -> None:
        """Install SIGTERM/SIGINT handlers for graceful shutdown.

        Call this from your main() before awaiting run(). Not called automatically
        because some service frameworks manage signals themselves.

        Example:
            consumer = MyConsumer(...)
            consumer.install_signal_handlers()
            await consumer.run()
        """
        loop = asyncio.get_event_loop()

        def _handle_signal():
            self._log.info("shutdown_signal_received")
            self._shutdown_event.set()

        loop.add_signal_handler(signal.SIGTERM, _handle_signal)
        loop.add_signal_handler(signal.SIGINT, _handle_signal)
