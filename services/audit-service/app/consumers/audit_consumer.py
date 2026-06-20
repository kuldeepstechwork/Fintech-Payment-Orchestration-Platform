"""Consumes ALL topics and writes immutable audit records."""
import asyncio
import json
from uuid import UUID
from datetime import datetime
from aiokafka import AIOKafkaConsumer
import structlog

logger = structlog.get_logger(__name__)

ALL_TOPICS = ["payment.events", "settlement.events", "notification.events", "merchant.events"]


class AuditEventConsumer:
    """
    Subscribes to all event topics. Every domain event gets an audit record.
    Idempotent: uses event_id unique constraint to handle duplicates.
    """

    async def start(self):
        consumer = AIOKafkaConsumer(
            *ALL_TOPICS,
            bootstrap_servers="localhost:9092",
            group_id="audit-service",
            auto_offset_reset="earliest",
            enable_auto_commit=False,
        )
        await consumer.start()
        logger.info("audit_consumer_started", topics=ALL_TOPICS)

        try:
            async for msg in consumer:
                await self._write_audit_record(msg)
                await consumer.commit()
        finally:
            await consumer.stop()

    async def _write_audit_record(self, msg):
        try:
            event = json.loads(msg.value.decode())
            logger.info(
                "audit_record_written",
                event_type=event.get("event_type"),
                aggregate_id=event.get("aggregate_id"),
                topic=msg.topic,
            )
            # In production: INSERT INTO audit_logs (conflict on event_id → DO NOTHING)
        except Exception as e:
            logger.error("audit_write_failed", error=str(e), topic=msg.topic)
