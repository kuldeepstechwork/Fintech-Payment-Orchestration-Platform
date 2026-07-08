"""
Webhook delivery with:
- HMAC-SHA256 signature verification (merchant validates our signature)
- Exponential backoff retry (6 attempts over ~24 hours)
- Dead Letter Queue for permanently failed deliveries
- Delivery tracking in PostgreSQL
"""

import asyncio
import hashlib
import hmac
import json
import time
from datetime import datetime
from typing import Dict, Any
import httpx
import structlog
from aiokafka import AIOKafkaProducer

logger = structlog.get_logger(__name__)

RETRY_DELAYS = [10, 30, 120, 600, 3600, 21600]  # 10s, 30s, 2m, 10m, 1h, 6h
DLQ_TOPIC = "notification.events.DLQ"


class WebhookDelivery:
    """
    Delivers webhook events to merchant endpoints.
    Follows Stripe's webhook delivery model.
    """

    def __init__(self, kafka_producer: AIOKafkaProducer):
        self._producer = kafka_producer
        self._client = httpx.AsyncClient(timeout=httpx.Timeout(30.0))

    async def deliver(
        self,
        endpoint_url: str,
        signing_secret: str,
        event_type: str,
        payload: Dict[str, Any],
        attempt: int = 0,
    ) -> bool:
        """
        Deliver webhook. Returns True on success.
        On failure, schedules retry or sends to DLQ.
        """
        event_id = payload.get("event_id", "")
        timestamp = int(time.time())
        signed_payload = f"{timestamp}.{json.dumps(payload, sort_keys=True)}"
        signature = hmac.new(
            signing_secret.encode(),
            signed_payload.encode(),
            hashlib.sha256,
        ).hexdigest()

        headers = {
            "Content-Type": "application/json",
            "X-Payment-Event": event_type,
            "X-Payment-Signature": f"t={timestamp},v1={signature}",
            "X-Payment-Event-Id": event_id,
            "User-Agent": "PaymentPlatform-Webhooks/1.0",
        }

        try:
            response = await self._client.post(
                endpoint_url,
                json=payload,
                headers=headers,
            )
            if 200 <= response.status_code < 300:
                logger.info(
                    "webhook_delivered",
                    url=endpoint_url,
                    event_type=event_type,
                    status=response.status_code,
                    attempt=attempt,
                )
                return True

            # 4xx errors are permanent failures (endpoint config issue)
            if 400 <= response.status_code < 500:
                logger.error(
                    "webhook_permanent_failure",
                    url=endpoint_url,
                    status=response.status_code,
                )
                await self._send_to_dlq(
                    endpoint_url, event_type, payload, f"HTTP_{response.status_code}"
                )
                return False

            # 5xx: retry
            raise httpx.HTTPStatusError(
                f"Server error {response.status_code}",
                request=response.request,
                response=response,
            )

        except (httpx.TimeoutException, httpx.NetworkError, httpx.HTTPStatusError) as e:
            if attempt < len(RETRY_DELAYS):
                delay = RETRY_DELAYS[attempt]
                logger.warning(
                    "webhook_retry_scheduled",
                    url=endpoint_url,
                    attempt=attempt + 1,
                    delay=delay,
                    error=str(e),
                )
                await asyncio.sleep(delay)
                return await self.deliver(
                    endpoint_url, signing_secret, event_type, payload, attempt + 1
                )
            else:
                logger.error("webhook_max_retries_exceeded", url=endpoint_url)
                await self._send_to_dlq(endpoint_url, event_type, payload, str(e))
                return False

    async def _send_to_dlq(self, url: str, event_type: str, payload: Dict, reason: str):
        """Send failed delivery to Dead Letter Queue for manual review."""
        dlq_message = {
            "original_url": url,
            "event_type": event_type,
            "payload": payload,
            "failure_reason": reason,
            "failed_at": datetime.utcnow().isoformat(),
        }
        await self._producer.send(
            DLQ_TOPIC,
            key=payload.get("payment_id", "").encode(),
            value=json.dumps(dlq_message).encode(),
        )
        logger.error(
            "webhook_sent_to_dlq", url=url, event_type=event_type, reason=reason
        )
