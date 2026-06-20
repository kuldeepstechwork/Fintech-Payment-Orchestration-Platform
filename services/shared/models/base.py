"""
Shared base models for all services.
Domain-Driven Design: Value Objects and Base Entities.
"""
from datetime import datetime
from uuid import UUID, uuid4
from enum import Enum
from typing import Optional, Dict, Any, List
from pydantic import BaseModel, Field, field_validator


class Money(BaseModel):
    """Value Object: Immutable monetary amount with currency."""
    amount: int  # Smallest currency unit (cents)
    currency: str  # ISO 4217

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, v: str) -> str:
        supported = {"USD", "EUR", "GBP", "SGD", "AUD", "CAD", "JPY", "INR"}
        if v.upper() not in supported:
            raise ValueError(f"Unsupported currency: {v}")
        return v.upper()

    @field_validator("amount")
    @classmethod
    def validate_amount(cls, v: int) -> int:
        if v < 0:
            raise ValueError("Amount cannot be negative")
        if v > 100_000_000_00:
            raise ValueError("Amount exceeds maximum transaction limit")
        return v

    def __repr__(self) -> str:
        return f"{self.currency} {self.amount / 100:.2f}"


class PaymentStatus(str, Enum):
    INITIATING = "INITIATING"
    PENDING = "PENDING"
    AUTHORIZED = "AUTHORIZED"
    CAPTURED = "CAPTURED"
    SETTLED = "SETTLED"
    REFUNDED = "REFUNDED"
    PARTIALLY_REFUNDED = "PARTIALLY_REFUNDED"
    VOIDED = "VOIDED"
    FAILED = "FAILED"
    EXPIRED = "EXPIRED"


class PaymentMethod(str, Enum):
    CARD = "CARD"
    ACH = "ACH"
    SEPA = "SEPA"
    WALLET = "WALLET"
    BANK_TRANSFER = "BANK_TRANSFER"


class DomainEvent(BaseModel):
    """Base class for all domain events (Event Sourcing)."""
    event_id: UUID = Field(default_factory=uuid4)
    event_type: str
    aggregate_id: UUID
    aggregate_type: str
    tenant_id: str
    occurred_at: datetime = Field(default_factory=datetime.utcnow)
    payload: Dict[str, Any]
    metadata: Dict[str, Any] = Field(default_factory=dict)
    correlation_id: Optional[UUID] = None
