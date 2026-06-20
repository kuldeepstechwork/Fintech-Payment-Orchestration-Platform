"""Settlement domain models."""
from uuid import uuid4
from datetime import datetime
from sqlalchemy import Column, String, Integer, DateTime, JSON, Index, Numeric
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import DeclarativeBase

class Base(DeclarativeBase):
    pass

class Settlement(Base):
    """Represents a settlement batch for a merchant."""
    __tablename__ = "settlements"
    id = Column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    merchant_id = Column(PGUUID(as_uuid=True), nullable=False)
    tenant_id = Column(String(50), nullable=False)
    status = Column(String(30), default="PENDING")    # PENDING|PROCESSING|IN_TRANSIT|SETTLED|FAILED
    amount = Column(Integer, nullable=False)           # Total settlement amount in cents
    fee_amount = Column(Integer, default=0)            # Platform fee
    net_amount = Column(Integer, nullable=False)       # amount - fee_amount
    currency = Column(String(3), nullable=False)
    settlement_date = Column(DateTime, nullable=False)
    bank_account_id = Column(String(255), nullable=True)
    batch_reference = Column(String(255), nullable=True)
    payment_ids = Column(JSON, default=list)          # List of payment IDs in this batch
    metadata = Column(JSON, default=dict)
    created_at = Column(DateTime, default=datetime.utcnow)
    settled_at = Column(DateTime, nullable=True)

    __table_args__ = (
        Index("ix_settlements_merchant", "merchant_id", "status"),
        Index("ix_settlements_date", "settlement_date"),
    )


class SettlementTransaction(Base):
    """Individual payment within a settlement batch."""
    __tablename__ = "settlement_transactions"
    id = Column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    settlement_id = Column(PGUUID(as_uuid=True), nullable=False, index=True)
    payment_id = Column(PGUUID(as_uuid=True), nullable=False)
    amount = Column(Integer, nullable=False)
    fee = Column(Integer, default=0)
    net = Column(Integer, nullable=False)
    gateway = Column(String(50))
    created_at = Column(DateTime, default=datetime.utcnow)
