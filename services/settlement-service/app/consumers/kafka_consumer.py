"""
Settlement Service Kafka Consumer

CRITICAL FIX: Reads KAFKA_BOOTSTRAP_SERVERS from environment variables.
Previously had KAFKA_BOOTSTRAP = "localhost:9092" which fails in Kubernetes.

Poison pill protection: Messages that consistently fail are moved to DLQ
after MAX_RETRIES attempts, preventing partition blocking.
"""

import os
import asyncio
import json
import time
import structlog
from typing import Optional
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError
from prometheus_client import Counter, Histogram
from redis.asyncio import Redis
from opentelemetry import trace
from opentelemetry.propagate import extract

logger = structlog.get_logger()

# FIXED: Read from environment (was hardcoded to localhost:9092)
KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "payment.captured")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "settlement-service")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "settlement.events.dlq")
REDIS_URL = os.environ["REDIS_URL"]
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))
RETRY_BACKOFF = [1, 5, 25]  # seconds — exponential backoff

# Prometheus metrics
MESSAGES_PROCESSED = Counter(
    "settlement_messages_processed_total",
    "Total settlement messages processed",
    ["status"],  # success, dlq, error
)
DLQ_MESSAGES = Counter(
    "settlement_messages_dlq_total", "Messages sent to DLQ", ["reason"]
)
PROCESSING_DURATION = Histogram(
    "settlement_message_processing_duration_seconds",
    "Time spent processing a settlement message",
    buckets=[0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0, 30.0],
)

# Non-retryable errors — send straight to DLQ without retry
NON_RETRYABLE_ERRORS = (ValueError, KeyError, json.JSONDecodeError, TypeError)


class SettlementConsumer:
    def __init__(self):
        self._consumer: Optional[AIOKafkaConsumer] = None
        self._producer: Optional[AIOKafkaProducer] = None
        self._redis: Optional[Redis] = None
        self._shutdown_event = asyncio.Event()
        self._tracer = trace.get_tracer(__name__)

    async def start(self):
        """Initialize Redis, Kafka consumer, and Kafka producer connections."""
        self._redis = Redis.from_url(REDIS_URL, decode_responses=True)
        self._consumer = AIOKafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id=KAFKA_GROUP_ID,
            enable_auto_commit=False,  # Manual commit for exactly-once semantics
            auto_offset_reset="earliest",
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            max_poll_records=100,
        )
        self._producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP,
            value_serializer=lambda m: json.dumps(m).encode("utf-8"),
            acks="all",  # Wait for all in-sync replicas
            enable_idempotence=True,
        )
        await self._consumer.start()
        await self._producer.start()
        logger.info(
            "settlement_consumer_started",
            topic=KAFKA_TOPIC,
            group=KAFKA_GROUP_ID,
            bootstrap=KAFKA_BOOTSTRAP,
        )

    async def stop(self):
        """Graceful shutdown — drain in-flight work, then close connections."""
        self._shutdown_event.set()
        if self._consumer:
            await self._consumer.stop()
        if self._producer:
            await self._producer.stop()
        if self._redis:
            await self._redis.aclose()
        logger.info("settlement_consumer_stopped")

    async def run(self):
        """Main consumption loop with poison pill protection."""
        await self.start()
        try:
            async for msg in self._consumer:
                if self._shutdown_event.is_set():
                    break
                await self._handle_message_with_retry(msg)
        except asyncio.CancelledError:
            logger.info("settlement_consumer_cancelled")
        except KafkaError as e:
            logger.error("settlement_consumer_kafka_error", error=str(e))
            raise
        finally:
            await self.stop()

    async def _handle_message_with_retry(self, msg) -> None:
        """Handle a single message with retry logic and DLQ fallback.

        Strategy:
        - Non-retryable errors (bad schema, type errors) -> immediate DLQ
        - Retryable errors (DB transient, downstream timeout) -> increment Redis counter,
          apply exponential backoff, then DLQ after MAX_RETRIES
        - On DLQ send: always commit offset so the partition is not blocked
        """
        retry_key = f"settlement:retry:{msg.topic}:{msg.partition}:{msg.offset}"

        # Check retry count in Redis
        retry_count_str = await self._redis.get(retry_key)
        retry_count = int(retry_count_str) if retry_count_str else 0

        if retry_count >= MAX_RETRIES:
            # Already exhausted retries in a prior poll cycle
            await self._send_to_dlq(
                msg, reason="max_retries_exceeded", retry_count=retry_count
            )
            await self._consumer.commit()
            await self._redis.delete(retry_key)
            return

        # Extract OpenTelemetry trace context from Kafka message headers
        headers = {k: v.decode() for k, v in (msg.headers or [])}
        ctx = extract(headers)

        start_time = time.monotonic()
        with self._tracer.start_as_current_span(
            "settlement.process_payment_captured",
            context=ctx,
        ) as span:
            span.set_attribute("messaging.system", "kafka")
            span.set_attribute("messaging.destination", msg.topic)
            span.set_attribute("messaging.kafka.partition", msg.partition)
            span.set_attribute("messaging.kafka.offset", msg.offset)
            span.set_attribute("messaging.kafka.consumer_group", KAFKA_GROUP_ID)

            try:
                await self._process_payment(msg.value)
                duration = time.monotonic() - start_time
                PROCESSING_DURATION.observe(duration)
                MESSAGES_PROCESSED.labels(status="success").inc()
                await self._consumer.commit()
                await self._redis.delete(retry_key)
                logger.info(
                    "settlement_message_processed",
                    offset=msg.offset,
                    partition=msg.partition,
                    topic=msg.topic,
                    duration_ms=round(duration * 1000, 2),
                )

            except NON_RETRYABLE_ERRORS as e:
                # Schema errors, missing required fields, type mismatches — no point retrying.
                # These will always fail the same way.
                logger.error(
                    "settlement_non_retryable_error",
                    error=str(e),
                    error_type=type(e).__name__,
                    offset=msg.offset,
                    partition=msg.partition,
                    topic=msg.topic,
                )
                span.set_attribute("error", True)
                span.set_attribute("error.type", type(e).__name__)
                await self._send_to_dlq(msg, reason=f"non_retryable:{type(e).__name__}")
                await self._consumer.commit()
                MESSAGES_PROCESSED.labels(status="dlq").inc()

            except Exception as e:
                # Retryable error — increment counter, apply backoff, DO NOT commit offset.
                # Not committing means Kafka will re-deliver this message.
                retry_count += 1
                # TTL of 1 hour — if a message is not retried within that window, clean up counter
                await self._redis.set(retry_key, str(retry_count), ex=3600)

                if retry_count >= MAX_RETRIES:
                    logger.error(
                        "settlement_max_retries_exceeded",
                        error=str(e),
                        error_type=type(e).__name__,
                        retry_count=retry_count,
                        max_retries=MAX_RETRIES,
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
                    MESSAGES_PROCESSED.labels(status="dlq").inc()
                else:
                    backoff = RETRY_BACKOFF[
                        min(retry_count - 1, len(RETRY_BACKOFF) - 1)
                    ]
                    logger.warning(
                        "settlement_message_retry",
                        error=str(e),
                        error_type=type(e).__name__,
                        retry_count=retry_count,
                        max_retries=MAX_RETRIES,
                        backoff_seconds=backoff,
                        offset=msg.offset,
                        partition=msg.partition,
                    )
                    MESSAGES_PROCESSED.labels(status="error").inc()
                    # Sleep before returning — consumer loop will re-poll and re-deliver
                    await asyncio.sleep(backoff)

    async def _process_payment(self, payload: dict) -> None:
        """Process a captured payment — create settlement batch entry.

        Raises:
            ValueError: If required fields are missing or invalid (non-retryable)
            KeyError: If payload schema is unexpected (non-retryable)
            Exception: Any transient error (retryable — DB timeout, etc.)
        """
        # These raise KeyError (non-retryable) if fields are missing
        payment_id = payload["payment_id"]
        merchant_id = payload["merchant_id"]
        amount = payload["amount"]
        currency = payload["currency"]

        # Validate amount is positive
        if not isinstance(amount, (int, float)) or amount <= 0:
            raise ValueError(f"Invalid payment amount: {amount!r}")

        logger.info(
            "creating_settlement_entry",
            payment_id=payment_id,
            merchant_id=merchant_id,
            amount=amount,
            currency=currency,
        )
        # ... settlement batch creation logic goes here ...

    async def _send_to_dlq(self, msg, reason: str, retry_count: int = 0) -> None:
        """Send failed message to dead letter queue for manual inspection.

        The DLQ envelope preserves the original message context so it can be
        replayed or investigated by the ops team.

        Always call commit() after this method to unblock the partition.
        """
        dlq_payload = {
            "original_topic": msg.topic,
            "original_partition": msg.partition,
            "original_offset": msg.offset,
            "original_value": msg.value,
            "failure_reason": reason,
            "retry_count": retry_count,
            "failed_at": time.time(),
            "consumer_group": KAFKA_GROUP_ID,
        }
        try:
            await self._producer.send(DLQ_TOPIC, value=dlq_payload)
            DLQ_MESSAGES.labels(reason=reason).inc()
            logger.error(
                "message_sent_to_dlq",
                reason=reason,
                original_topic=msg.topic,
                original_offset=msg.offset,
                original_partition=msg.partition,
                retry_count=retry_count,
            )
        except Exception as e:
            # DLQ send itself failed — log critically, still commit to unblock partition
            logger.critical(
                "dlq_send_failed",
                error=str(e),
                original_offset=msg.offset,
                original_partition=msg.partition,
                reason=reason,
            )


async def main():
    """Entry point — start the settlement consumer."""
    consumer = SettlementConsumer()

    loop = asyncio.get_event_loop()

    def shutdown_handler():
        logger.info("shutdown_signal_received")
        asyncio.create_task(consumer.stop())

    import signal

    loop.add_signal_handler(signal.SIGTERM, shutdown_handler)
    loop.add_signal_handler(signal.SIGINT, shutdown_handler)

    await consumer.run()


if __name__ == "__main__":
    asyncio.run(main())
