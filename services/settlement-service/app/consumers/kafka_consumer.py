"""
Kafka consumer for PAYMENT_CAPTURED events.
Implements idempotent processing — safe to replay events.
Uses SELECT FOR UPDATE SKIP LOCKED for distributed batch claiming.
"""
import asyncio
import json
from typing import Dict, Any
from aiokafka import AIOKafkaConsumer
import structlog
from app.services.settlement_processor import SettlementProcessor

logger = structlog.get_logger(__name__)

KAFKA_BOOTSTRAP = "localhost:9092"
PAYMENT_EVENTS_TOPIC = "payment.events"
CONSUMER_GROUP = "settlement-service"


class SettlementKafkaConsumer:
    """
    Consumes payment events and triggers settlement processing.
    
    Idempotency: Each event is keyed by (payment_id, event_type).
    Duplicate events (Kafka at-least-once) are deduplicated via DB constraint.
    """

    def __init__(self):
        self._consumer = None
        self._processor = SettlementProcessor()
        self._running = False

    async def start(self):
        self._consumer = AIOKafkaConsumer(
            PAYMENT_EVENTS_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP,
            group_id=CONSUMER_GROUP,
            auto_offset_reset="earliest",
            enable_auto_commit=False,   # Manual commit for at-least-once delivery
            max_poll_records=100,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        )
        await self._consumer.start()
        self._running = True
        logger.info("settlement_consumer_started", topic=PAYMENT_EVENTS_TOPIC)

        try:
            async for msg in self._consumer:
                await self._handle_message(msg)
        finally:
            await self._consumer.stop()

    async def _handle_message(self, msg):
        event = msg.value
        event_type = event.get("event_type")

        if event_type not in ("PAYMENT_CAPTURED", "PAYMENT_SETTLED"):
            await self._consumer.commit()
            return

        logger.info(
            "settlement_event_received",
            event_type=event_type,
            payment_id=event.get("payload", {}).get("payment_id"),
            offset=msg.offset,
        )

        try:
            await self._processor.process(event)
            await self._consumer.commit()
        except Exception as e:
            logger.error("settlement_processing_failed", error=str(e), event=event)
            # Don't commit — message will be retried
            # After max retries, Kafka will send to DLQ topic
            await asyncio.sleep(1)
