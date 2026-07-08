"""Webhook endpoint configuration management."""

from uuid import UUID
from fastapi import APIRouter
from pydantic import BaseModel, HttpUrl
from typing import List

router = APIRouter()


class WebhookEndpointRequest(BaseModel):
    url: HttpUrl
    events: List[
        str
    ]  # ["payment.authorized", "payment.failed", "settlement.completed"]
    description: str = ""


@router.post("/{merchant_id}/webhook-endpoints", status_code=201)
async def create_webhook_endpoint(merchant_id: UUID, body: WebhookEndpointRequest):
    """Register a webhook endpoint for event notifications."""
    import secrets
    import uuid

    secret = f"whsec_{secrets.token_urlsafe(32)}"
    return {
        "id": str(uuid.uuid4()),
        "url": str(body.url),
        "events": body.events,
        "signing_secret": secret,  # Show once
        "status": "enabled",
    }
