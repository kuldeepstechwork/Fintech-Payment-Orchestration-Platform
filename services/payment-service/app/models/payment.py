"""
Payment domain model — DDD Aggregate Root with state machine.
"""

from datetime import datetime
from uuid import UUID, uuid4
from typing import List, Dict, Any
from enum import Enum
from sqlalchemy import Column, String, Integer, DateTime, JSON, Index, UniqueConstraint
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from app.database import Base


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


VALID_TRANSITIONS = {
    PaymentStatus.INITIATING: {PaymentStatus.PENDING, PaymentStatus.FAILED},
    PaymentStatus.PENDING: {
        PaymentStatus.AUTHORIZED,
        PaymentStatus.FAILED,
        PaymentStatus.EXPIRED,
    },
    PaymentStatus.AUTHORIZED: {
        PaymentStatus.CAPTURED,
        PaymentStatus.VOIDED,
        PaymentStatus.FAILED,
    },
    PaymentStatus.CAPTURED: {
        PaymentStatus.SETTLED,
        PaymentStatus.REFUNDED,
        PaymentStatus.PARTIALLY_REFUNDED,
    },
    PaymentStatus.SETTLED: {PaymentStatus.REFUNDED, PaymentStatus.PARTIALLY_REFUNDED},
    PaymentStatus.PARTIALLY_REFUNDED: {PaymentStatus.REFUNDED},
    PaymentStatus.REFUNDED: set(),
    PaymentStatus.VOIDED: set(),
    PaymentStatus.FAILED: set(),
    PaymentStatus.EXPIRED: set(),
}


class Payment(Base):
    """Payment SQLAlchemy model. Partitioned by created_at for scale."""

    __tablename__ = "payments"

    id = Column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    tenant_id = Column(String(50), nullable=False, index=True)
    merchant_id = Column(PGUUID(as_uuid=True), nullable=False)
    idempotency_key = Column(String(255), nullable=False)
    status = Column(String(30), nullable=False, default="INITIATING")
    amount = Column(Integer, nullable=False)  # Cents
    currency = Column(String(3), nullable=False)
    captured_amount = Column(Integer, default=0)
    refunded_amount = Column(Integer, default=0)
    payment_method = Column(String(20), nullable=False)
    card_brand = Column(String(20), nullable=True)
    card_last_four = Column(String(4), nullable=True)
    card_fingerprint = Column(String(64), nullable=True)
    gateway = Column(String(50), nullable=True)
    gateway_payment_id = Column(String(255), nullable=True)
    gateway_response = Column(JSON, nullable=True)
    description = Column(String(1000), nullable=True)
    # NOTE: named payment_metadata, not metadata — `metadata` is a reserved
    # attribute name on SQLAlchemy's DeclarativeBase (holds the MetaData
    # instance); a column literally named `metadata` fails to map at all.
    payment_metadata = Column(JSON, default=dict)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    authorized_at = Column(DateTime, nullable=True)
    captured_at = Column(DateTime, nullable=True)
    settled_at = Column(DateTime, nullable=True)
    version = Column(Integer, default=1, nullable=False)

    __table_args__ = (
        UniqueConstraint(
            "tenant_id", "merchant_id", "idempotency_key", name="uq_payment_idempotency"
        ),
        Index("ix_payments_merchant_status", "merchant_id", "status"),
        Index("ix_payments_created_at", "created_at"),
        Index("ix_payments_gateway", "gateway", "gateway_payment_id"),
    )


class OutboxEvent(Base):
    """Transactional Outbox — events written in same transaction as payment."""

    __tablename__ = "outbox_events"

    id = Column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    aggregate_id = Column(PGUUID(as_uuid=True), nullable=False)
    aggregate_type = Column(String(50), nullable=False, default="Payment")
    event_type = Column(String(100), nullable=False)
    payload = Column(JSON, nullable=False)
    published = Column(Integer, default=0)  # 0=pending, 1=published
    created_at = Column(DateTime, default=datetime.utcnow)
    published_at = Column(DateTime, nullable=True)

    __table_args__ = (Index("ix_outbox_unpublished", "published", "created_at"),)


class PaymentAggregate:
    """DDD Aggregate Root: encapsulates payment business rules."""

    def __init__(self, payment: Payment):
        self._payment = payment
        self._events: List[Dict[str, Any]] = []

    @property
    def id(self) -> UUID:
        return self._payment.id

    @property
    def status(self) -> str:
        return self._payment.status

    @property
    def tenant_id(self) -> str:
        return self._payment.tenant_id

    def transition_to(self, new_status: str, context: Dict = None) -> None:
        """Enforce valid state transitions."""
        current = PaymentStatus(self._payment.status)
        target = PaymentStatus(new_status)
        allowed = VALID_TRANSITIONS.get(current, set())

        if target not in allowed:
            raise ValueError(
                f"Invalid transition {current} → {target}. Allowed: {allowed}"
            )

        self._payment.status = new_status
        self._payment.updated_at = datetime.utcnow()
        self._payment.version += 1

        if target == PaymentStatus.AUTHORIZED:
            self._payment.authorized_at = datetime.utcnow()
        elif target == PaymentStatus.CAPTURED:
            self._payment.captured_at = datetime.utcnow()
        elif target == PaymentStatus.SETTLED:
            self._payment.settled_at = datetime.utcnow()

        self._events.append(
            {
                "event_type": f"PAYMENT_{new_status}",
                "aggregate_id": str(self._payment.id),
                "payload": {
                    "payment_id": str(self._payment.id),
                    "merchant_id": str(self._payment.merchant_id),
                    "tenant_id": self._payment.tenant_id,
                    "status": new_status,
                    "amount": self._payment.amount,
                    "currency": self._payment.currency,
                    "gateway": self._payment.gateway,
                    "context": context or {},
                },
            }
        )

    def collect_events(self) -> List[Dict]:
        events = self._events.copy()
        self._events.clear()
        return events

    def record_initiated(self) -> None:
        """
        Emit the PAYMENT_INITIATING event. INITIATING is the payment's starting
        state (set directly on creation, not reached via transition_to), so this
        bypasses the state-machine check rather than treating it as a transition.
        """
        self._events.append(
            {
                "event_type": "PAYMENT_INITIATING",
                "aggregate_id": str(self._payment.id),
                "payload": {
                    "payment_id": str(self._payment.id),
                    "merchant_id": str(self._payment.merchant_id),
                    "tenant_id": self._payment.tenant_id,
                    "status": PaymentStatus.INITIATING.value,
                    "amount": self._payment.amount,
                    "currency": self._payment.currency,
                    "gateway": self._payment.gateway,
                    "context": {},
                },
            }
        )
