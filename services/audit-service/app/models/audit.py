"""
Audit log model — append-only, never modified.
PostgreSQL RLS + trigger enforces immutability at DB level.
"""
from uuid import uuid4
from datetime import datetime
from sqlalchemy import Column, String, DateTime, JSON, Index, event
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import DeclarativeBase

class Base(DeclarativeBase):
    pass

class AuditLog(Base):
    """
    Immutable audit record. One row per domain event.
    Partitioned by created_at (monthly) for retention management.
    """
    __tablename__ = "audit_logs"

    id = Column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    event_id = Column(PGUUID(as_uuid=True), nullable=False, unique=True)  # Idempotency
    event_type = Column(String(100), nullable=False)
    aggregate_id = Column(PGUUID(as_uuid=True), nullable=False)
    aggregate_type = Column(String(50), nullable=False)
    tenant_id = Column(String(50), nullable=False)
    merchant_id = Column(PGUUID(as_uuid=True), nullable=True)
    actor_id = Column(String(255), nullable=True)   # User or service that caused event
    actor_type = Column(String(50), nullable=True)  # "merchant", "service", "admin"
    ip_address = Column(String(45), nullable=True)  # IPv6 compatible
    payload = Column(JSON, nullable=False)
    metadata = Column(JSON, default=dict)
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)

    __table_args__ = (
        Index("ix_audit_aggregate", "aggregate_id", "aggregate_type"),
        Index("ix_audit_tenant_date", "tenant_id", "created_at"),
        Index("ix_audit_event_type", "event_type", "created_at"),
        Index("ix_audit_event_id", "event_id"),
    )
