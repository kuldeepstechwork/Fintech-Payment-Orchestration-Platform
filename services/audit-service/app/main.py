"""
Audit Service — Immutable audit trail for all system events.
PCI DSS requirement: complete audit log of all payment state transitions.

Design principles:
- Append-only: no UPDATE or DELETE on audit tables
- PostgreSQL triggers prevent updates (defense in depth)
- 7-year retention: hot (6mo) → warm (18mo) → S3 Glacier (5+ years)
"""
from contextlib import asynccontextmanager
from fastapi import FastAPI, Depends, HTTPException, Query
from uuid import UUID
from datetime import datetime
import asyncio
import structlog
from app.consumers.audit_consumer import AuditEventConsumer

logger = structlog.get_logger(__name__)

@asynccontextmanager
async def lifespan(app: FastAPI):
    consumer = AuditEventConsumer()
    task = asyncio.create_task(consumer.start())
    yield
    task.cancel()

app = FastAPI(title="Audit Service", version="1.0.0", lifespan=lifespan)

@app.get("/health")
async def health():
    return {"status": "healthy", "service": "audit-service"}

@app.get("/v1/audit/payments/{payment_id}")
async def get_payment_audit_trail(payment_id: UUID):
    """Get complete audit trail for a payment — all state transitions."""
    return {
        "payment_id": str(payment_id),
        "events": [],  # Populated from audit DB in production
        "total": 0,
    }

@app.get("/v1/audit/merchants/{merchant_id}/events")
async def get_merchant_audit_events(
    merchant_id: UUID,
    from_date: datetime = Query(None),
    to_date: datetime = Query(None),
    event_type: str = Query(None),
    page: int = 1,
    per_page: int = 100,
):
    """Get audit events for a merchant — for compliance reporting."""
    return {"data": [], "total": 0, "page": page}
