"""
Unit tests for PaymentSagaOrchestrator — the end-to-end saga wiring
(gateway adapters, circuit breaker, outbox events, schema validation,
compensation on capture failure).
"""
import pytest
import pytest_asyncio
from uuid import uuid4
from unittest.mock import AsyncMock
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../services/payment-service"))

from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession
from sqlalchemy import select

from app.database import Base
from app.models.payment import Payment, OutboxEvent, PaymentStatus
from app.saga import payment_saga as saga_module
from app.saga.payment_saga import PaymentSagaOrchestrator
from app.services.fraud_service import FraudCheckResult
from app.gateway.adapters import GatewayPermanentError
from app.events.schema_registry import GlueSchemaRegistryClient, PAYMENT_EVENT_SCHEMAS
import jsonschema


class FakeRedis:
    """Minimal async Redis stand-in — enough for DistributedCircuitBreaker."""

    def __init__(self):
        self._store = {}

    async def get(self, key):
        return self._store.get(key)

    async def set(self, key, value, ex=None):
        self._store[key] = str(value)

    async def incr(self, key):
        self._store[key] = str(int(self._store.get(key, 0)) + 1)
        return int(self._store[key])

    async def delete(self, key):
        self._store.pop(key, None)


class FakeGatewayRouter:
    async def select_gateway(self, **kwargs):
        return "stripe"


class FakeFraudClient:
    def __init__(self, approved=True):
        self.approved = approved

    async def check(self, payment):
        return FraudCheckResult(approved=self.approved, score=0.1)


def make_schema_registry():
    """Offline-only schema registry — avoids real AWS calls in tests."""
    registry = GlueSchemaRegistryClient(registry_name="test-registry")
    registry._glue = None
    return registry


@pytest_asyncio.fixture
async def session():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with factory() as s:
        yield s
    await engine.dispose()


def payment_data(**overrides):
    data = {
        "tenant_id": "tenant-1",
        "merchant_id": str(uuid4()),
        "amount": 10000,
        "currency": "USD",
        "card_token": "tok_visa",
        "payment_method": "CARD",
        "capture_method": "automatic",
        "idempotency_key": "idem-key-1",
        "metadata": {},
        "description": "test payment",
    }
    data.update(overrides)
    return data


@pytest.mark.asyncio
async def test_saga_happy_path_captures_payment_and_writes_valid_outbox_events(session, monkeypatch):
    fake_adapter = AsyncMock()
    fake_adapter.authorize.return_value = {
        "gateway_payment_id": "pi_123",
        "status": "requires_capture",
        "amount": 10000,
        "currency": "USD",
        "raw_response": {"id": "pi_123"},
    }
    fake_adapter.capture.return_value = {"id": "pi_123", "status": "succeeded"}
    monkeypatch.setattr(saga_module, "get_gateway_adapter", lambda name: fake_adapter)

    saga = PaymentSagaOrchestrator(
        gateway_router=FakeGatewayRouter(),
        fraud_client=FakeFraudClient(approved=True),
        session=session,
        redis=FakeRedis(),
        schema_registry=make_schema_registry(),
    )

    payment_id = uuid4()
    payment = await saga.execute(payment_id=payment_id, payment_data=payment_data())

    assert payment.status == PaymentStatus.CAPTURED
    assert payment.gateway == "stripe"
    assert payment.gateway_payment_id == "pi_123"

    events = (await session.execute(
        select(OutboxEvent).where(OutboxEvent.aggregate_id == payment_id).order_by(OutboxEvent.created_at)
    )).scalars().all()
    event_types = [e.event_type for e in events]
    assert event_types == ["PaymentInitiated", "PAYMENT_PENDING", "PaymentAuthorized", "PaymentCaptured"]

    for evt in events:
        if evt.event_type in PAYMENT_EVENT_SCHEMAS:
            jsonschema.validate(instance=evt.payload, schema=PAYMENT_EVENT_SCHEMAS[evt.event_type])


@pytest.mark.asyncio
async def test_saga_capture_failure_voids_authorization_and_fails_payment(session, monkeypatch):
    fake_adapter = AsyncMock()
    fake_adapter.authorize.return_value = {
        "gateway_payment_id": "pi_456",
        "status": "requires_capture",
        "amount": 10000,
        "currency": "USD",
        "raw_response": {},
    }
    fake_adapter.capture.side_effect = RuntimeError("gateway 500")
    fake_adapter.void.return_value = {"id": "pi_456", "status": "canceled"}
    monkeypatch.setattr(saga_module, "get_gateway_adapter", lambda name: fake_adapter)

    saga = PaymentSagaOrchestrator(
        gateway_router=FakeGatewayRouter(),
        fraud_client=FakeFraudClient(approved=True),
        session=session,
        redis=FakeRedis(),
        schema_registry=make_schema_registry(),
    )

    payment_id = uuid4()
    with pytest.raises(RuntimeError):
        await saga.execute(payment_id=payment_id, payment_data=payment_data())

    fake_adapter.void.assert_awaited_once()

    payment = await session.get(Payment, payment_id)
    assert payment.status == PaymentStatus.FAILED

    events = (await session.execute(
        select(OutboxEvent).where(OutboxEvent.aggregate_id == payment_id).order_by(OutboxEvent.created_at)
    )).scalars().all()
    assert [e.event_type for e in events] == ["PaymentInitiated", "PAYMENT_PENDING", "PaymentAuthorized", "PaymentFailed"]
    jsonschema.validate(instance=events[-1].payload, schema=PAYMENT_EVENT_SCHEMAS["PaymentFailed"])


@pytest.mark.asyncio
async def test_saga_fraud_rejection_fails_payment_before_gateway_call(session, monkeypatch):
    fake_adapter = AsyncMock()
    monkeypatch.setattr(saga_module, "get_gateway_adapter", lambda name: fake_adapter)

    saga = PaymentSagaOrchestrator(
        gateway_router=FakeGatewayRouter(),
        fraud_client=FakeFraudClient(approved=False),
        session=session,
        redis=FakeRedis(),
        schema_registry=make_schema_registry(),
    )

    payment_id = uuid4()
    with pytest.raises(saga_module.FraudRejectedError):
        await saga.execute(payment_id=payment_id, payment_data=payment_data())

    fake_adapter.authorize.assert_not_called()
    payment = await session.get(Payment, payment_id)
    assert payment.status == PaymentStatus.FAILED


@pytest.mark.asyncio
async def test_saga_declined_card_fails_payment(session, monkeypatch):
    fake_adapter = AsyncMock()
    fake_adapter.authorize.side_effect = GatewayPermanentError(code="card_declined", message="Card declined")
    monkeypatch.setattr(saga_module, "get_gateway_adapter", lambda name: fake_adapter)

    saga = PaymentSagaOrchestrator(
        gateway_router=FakeGatewayRouter(),
        fraud_client=FakeFraudClient(approved=True),
        session=session,
        redis=FakeRedis(),
        schema_registry=make_schema_registry(),
    )

    payment_id = uuid4()
    with pytest.raises(saga_module.PaymentDeclinedError):
        await saga.execute(payment_id=payment_id, payment_data=payment_data())

    payment = await session.get(Payment, payment_id)
    assert payment.status == PaymentStatus.FAILED
