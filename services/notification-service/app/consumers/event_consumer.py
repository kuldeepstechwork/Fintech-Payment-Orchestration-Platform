"""Consumes all payment events and triggers appropriate notifications."""

import json
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
import structlog
from app.services.webhook_delivery import WebhookDelivery

logger = structlog.get_logger(__name__)

NOTIFICATION_EVENTS = {
    "PAYMENT_AUTHORIZED",
    "PAYMENT_CAPTURED",
    "PAYMENT_FAILED",
    "PAYMENT_REFUNDED",
    "SETTLEMENT_COMPLETED",
    "SETTLEMENT_FAILED",
}


class NotificationEventConsumer:
    async def start(self):
        producer = AIOKafkaProducer(bootstrap_servers="localhost:9092")
        consumer = AIOKafkaConsumer(
            "payment.events",
            "settlement.events",
            bootstrap_servers="localhost:9092",
            group_id="notification-service",
            auto_offset_reset="earliest",
            enable_auto_commit=False,
        )
        await producer.start()
        await consumer.start()
        delivery = WebhookDelivery(producer)

        try:
            async for msg in consumer:
                event = json.loads(msg.value.decode())
                event_type = event.get("event_type")
                if event_type in NOTIFICATION_EVENTS:
                    await self._dispatch(delivery, event)
                await consumer.commit()
        finally:
            await consumer.stop()
            await producer.stop()

    async def _dispatch(self, delivery: WebhookDelivery, event: dict):
        """Look up merchant webhook endpoints and deliver."""
        # In production: fetch webhook endpoints from Merchant Service cache
        merchant_id = event.get("payload", {}).get("merchant_id")
        logger.info(
            "dispatching_notification",
            event_type=event.get("event_type"),
            merchant_id=merchant_id,
        )
        # Placeholder — real impl fetches from Redis-cached merchant config
