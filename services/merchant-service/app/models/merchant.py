"""Merchant domain model."""
from uuid import uuid4
from datetime import datetime
from sqlalchemy import Column, String, Boolean, DateTime, JSON, Integer, Index
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from app.database import Base


class Merchant(Base):
    __tablename__ = "merchants"
    id = Column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    tenant_id = Column(String(50), nullable=False)
    name = Column(String(255), nullable=False)
    email = Column(String(255), nullable=False, unique=True)
    business_name = Column(String(255), nullable=False)
    business_type = Column(String(50), nullable=True)
    status = Column(String(30), default="PENDING_VERIFICATION")
    plan = Column(String(20), default="basic")
    country = Column(String(2), nullable=False)   # ISO 3166-1 alpha-2
    currency = Column(String(3), default="USD")
    gateway_preferences = Column(JSON, default=dict)
    routing_rules = Column(JSON, default=dict)
    webhook_config = Column(JSON, default=dict)
    rate_limit_override = Column(Integer, nullable=True)
    metadata = Column(JSON, default=dict)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    __table_args__ = (
        Index("ix_merchants_tenant", "tenant_id"),
        Index("ix_merchants_status", "status"),
    )


class ApiKey(Base):
    __tablename__ = "api_keys"
    id = Column(PGUUID(as_uuid=True), primary_key=True, default=uuid4)
    merchant_id = Column(PGUUID(as_uuid=True), nullable=False, index=True)
    key_hash = Column(String(64), nullable=False, unique=True)  # SHA-256 of actual key
    key_prefix = Column(String(12), nullable=False)  # "pk_live_XXXX" for display
    environment = Column(String(10), default="live")  # live | test
    scopes = Column(JSON, default=list)  # ["payments:write", "refunds:write"]
    is_active = Column(Boolean, default=True)
    last_used_at = Column(DateTime, nullable=True)
    expires_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
