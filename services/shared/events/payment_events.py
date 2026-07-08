"""
Payment domain events — the contract between services.
All inter-service communication happens through these events.
Event versioning: include schema_version for backward compatibility.
"""

from uuid import UUID
from datetime import datetime
from typing import Optional, Dict, Any
from pydantic import BaseModel, Field


class PaymentInitiatedEvent(BaseModel):
    schema_version: str = "1.0"
    event_type: str = "PAYMENT_INITIATED"
    payment_id: UUID
    merchant_id: UUID
    tenant_id: str
    amount: int
    currency: str
    payment_method: str
    idempotency_key: str
    occurred_at: datetime = Field(default_factory=datetime.utcnow)
    metadata: Dict[str, Any] = Field(default_factory=dict)


class PaymentAuthorizedEvent(BaseModel):
    schema_version: str = "1.0"
    event_type: str = "PAYMENT_AUTHORIZED"
    payment_id: UUID
    merchant_id: UUID
    tenant_id: str
    amount: int
    currency: str
    gateway: str
    gateway_payment_id: str
    authorized_at: datetime
    occurred_at: datetime = Field(default_factory=datetime.utcnow)


class PaymentCapturedEvent(BaseModel):
    schema_version: str = "1.0"
    event_type: str = "PAYMENT_CAPTURED"
    payment_id: UUID
    merchant_id: UUID
    tenant_id: str
    amount: int
    currency: str
    captured_at: datetime
    occurred_at: datetime = Field(default_factory=datetime.utcnow)


class PaymentFailedEvent(BaseModel):
    schema_version: str = "1.0"
    event_type: str = "PAYMENT_FAILED"
    payment_id: UUID
    merchant_id: UUID
    tenant_id: str
    failure_reason: str
    failure_code: str
    gateway: Optional[str] = None
    occurred_at: datetime = Field(default_factory=datetime.utcnow)


class PaymentSettledEvent(BaseModel):
    schema_version: str = "1.0"
    event_type: str = "PAYMENT_SETTLED"
    payment_id: UUID
    merchant_id: UUID
    tenant_id: str
    settlement_id: UUID
    settled_amount: int
    currency: str
    settled_at: datetime
    occurred_at: datetime = Field(default_factory=datetime.utcnow)
