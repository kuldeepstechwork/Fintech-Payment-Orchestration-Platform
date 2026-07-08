"""
Unit tests for PaymentSagaOrchestrator — the end-to-end saga wiring
(gateway adapters, circuit breaker, outbox events, schema validation,
compensation on capture failure, gateway fallback, failure durability).
"""
import asyncio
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
from app.gateway.circuit_breaker import CircuitBreakerOpen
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
    def __init__(self, gateway="stripe"):
        self.gateway = gateway
        self.calls = []

    async def select_gateway(self, **kwargs):
        self.calls.append(kwargs)
        return self.gateway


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
async def test_saga_happy_path_captures_payment_and_writes_internal_contract_events(session, monkeypatch):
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
    # Outbox events keep the platform's existing internal contract (the
    # SCREAMING_SNAKE_CASE names notification-service/settlement-service
    # already filter on) — not the PascalCase schema-registry names.
    assert event_types == ["PAYMENT_INITIATING", "PAYMENT_PENDING", "PAYMENT_AUTHORIZED", "PAYMENT_CAPTURED"]
    # And the payload is the rich internal shape (merchant_id present),
    # not the narrower canonical schema shape.
    for evt in events:
        assert evt.payload["merchant_id"] == str(payment.merchant_id)


@pytest.mark.asyncio
async def test_canonical_payloads_are_schema_valid(session, monkeypatch):
    """The payload built for schema validation (not what's published) must
    actually satisfy the registered schema for every event type the saga emits."""
    fake_adapter = AsyncMock()
    fake_adapter.authorize.return_value = {
        "gateway_payment_id": "pi_789",
        "status": "requires_capture",
        "amount": 10000,
        "currency": "USD",
        "raw_response": {},
    }
    fake_adapter.capture.return_value = {"id": "pi_789", "status": "succeeded"}
    monkeypatch.setattr(saga_module, "get_gateway_adapter", lambda name: fake_adapter)

    schema_registry = make_schema_registry()
    validated = []
    original_validate = schema_registry.validate_event

    def spy_validate(event_type, payload):
        result = original_validate(event_type, payload)
        validated.append((event_type, payload, result))
        return result

    schema_registry.validate_event = spy_validate

    saga = PaymentSagaOrchestrator(
        gateway_router=FakeGatewayRouter(),
        fraud_client=FakeFraudClient(approved=True),
        session=session,
        redis=FakeRedis(),
        schema_registry=schema_registry,
    )
    await saga.execute(payment_id=uuid4(), payment_data=payment_data())

    assert {event_type for event_type, _, _ in validated} == {"PaymentInitiated", "PaymentAuthorized", "PaymentCaptured"}
    for event_type, payload, result in validated:
        assert result is True
        jsonschema.validate(instance=payload, schema=PAYMENT_EVENT_SCHEMAS[event_type])


@pytest.mark.asyncio
async def test_persist_events_drops_events_that_fail_schema_validation(session):
    saga = PaymentSagaOrchestrator(
        gateway_router=FakeGatewayRouter(),
        fraud_client=FakeFraudClient(approved=True),
        session=session,
        redis=FakeRedis(),
        schema_registry=make_schema_registry(),
    )
    saga._schema_registry.validate_event = lambda event_type, payload: False

    payment = Payment(
        id=uuid4(), tenant_id="t1", merchant_id=uuid4(), idempotency_key="k1",
        amount=100, currency="USD", payment_method="CARD", status=PaymentStatus.INITIATING,
    )
    session.add(payment)
    await session.flush()

    await saga._persist_events(
        [{"event_type": "PAYMENT_AUTHORIZED", "aggregate_id": str(payment.id), "payload": {"amount": 100}}],
        payment,
    )

    events = (await session.execute(
        select(OutboxEvent).where(OutboxEvent.aggregate_id == payment.id)
    )).scalars().all()
    assert events == []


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
    assert [e.event_type for e in events] == ["PAYMENT_INITIATING", "PAYMENT_PENDING", "PAYMENT_AUTHORIZED", "PAYMENT_FAILED"]


@pytest.mark.asyncio
async def test_failed_payment_survives_a_rollback_after_the_saga_raises(session, monkeypatch):
    """
    Reproduces the real request lifecycle: routes.py converts a saga failure
    into an HTTPException, which propagates through Depends(get_db) and
    triggers session.rollback() (see app/database.py's get_db). Without
    _fail_payment's explicit commit, the FAILED row and its event would be
    rolled back along with everything else, leaving no trace the payment was
    ever attempted.
    """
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

    # Simulate what Depends(get_db) does when the route handler's exception
    # propagates back through it.
    await session.rollback()

    payment = await session.get(Payment, payment_id)
    assert payment is not None
    assert payment.status == PaymentStatus.FAILED

    events = (await session.execute(
        select(OutboxEvent).where(OutboxEvent.aggregate_id == payment_id)
    )).scalars().all()
    assert any(e.event_type == "PAYMENT_FAILED" for e in events)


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


@pytest.mark.asyncio
async def test_saga_manual_capture_method_leaves_payment_authorized(session, monkeypatch):
    fake_adapter = AsyncMock()
    fake_adapter.authorize.return_value = {
        "gateway_payment_id": "pi_manual",
        "status": "requires_capture",
        "amount": 10000,
        "currency": "USD",
        "raw_response": {},
    }
    monkeypatch.setattr(saga_module, "get_gateway_adapter", lambda name: fake_adapter)

    saga = PaymentSagaOrchestrator(
        gateway_router=FakeGatewayRouter(),
        fraud_client=FakeFraudClient(approved=True),
        session=session,
        redis=FakeRedis(),
        schema_registry=make_schema_registry(),
    )

    payment = await saga.execute(
        payment_id=uuid4(), payment_data=payment_data(capture_method="manual")
    )

    assert payment.status == PaymentStatus.AUTHORIZED
    fake_adapter.capture.assert_not_called()


@pytest.mark.asyncio
async def test_saga_falls_back_to_alternate_gateway_when_circuit_breaker_open(session, monkeypatch):
    fake_adapter = AsyncMock()
    fake_adapter.authorize.side_effect = [
        CircuitBreakerOpen("stripe"),
        {
            "gateway_payment_id": "pi_fallback",
            "status": "requires_capture",
            "amount": 10000,
            "currency": "USD",
            "raw_response": {},
        },
    ]
    fake_adapter.capture.return_value = {"id": "pi_fallback", "status": "succeeded"}
    monkeypatch.setattr(saga_module, "get_gateway_adapter", lambda name: fake_adapter)

    router = FakeGatewayRouter(gateway="stripe")

    saga = PaymentSagaOrchestrator(
        gateway_router=router,
        fraud_client=FakeFraudClient(approved=True),
        session=session,
        redis=FakeRedis(),
        schema_registry=make_schema_registry(),
    )

    # First call returns "stripe" (whose breaker is open); the fallback
    # lookup should ask for a gateway excluding stripe.
    call_count = {"n": 0}
    original_select = router.select_gateway

    async def select_gateway(**kwargs):
        call_count["n"] += 1
        if call_count["n"] == 2:
            assert kwargs.get("exclude") == ["stripe"]
            return "adyen"
        return await original_select(**kwargs)

    router.select_gateway = select_gateway

    payment = await saga.execute(payment_id=uuid4(), payment_data=payment_data())

    assert payment.status == PaymentStatus.CAPTURED
    assert payment.gateway == "adyen"
    assert payment.gateway_payment_id == "pi_fallback"
    assert fake_adapter.authorize.call_count == 2


@pytest.mark.asyncio
async def test_void_compensation_reraises_cancelled_error_from_outer_timeout(session, monkeypatch):
    """A void interrupted by the outer saga timeout must still flag for
    manual intervention, and must re-raise CancelledError rather than
    swallow it — otherwise the outer asyncio.timeout() can't observe its
    own cancellation and would hang instead of raising TimeoutError."""
    fake_adapter = AsyncMock()
    fake_adapter.void.side_effect = asyncio.CancelledError()
    monkeypatch.setattr(saga_module, "get_gateway_adapter", lambda name: fake_adapter)

    saga = PaymentSagaOrchestrator(
        gateway_router=FakeGatewayRouter(),
        fraud_client=FakeFraudClient(approved=True),
        session=session,
        redis=FakeRedis(),
        schema_registry=make_schema_registry(),
    )

    flagged = []
    saga._flag_for_manual_void = AsyncMock(side_effect=lambda pid, auth_id: flagged.append((pid, auth_id)))

    payment_id = uuid4()
    with pytest.raises(asyncio.CancelledError):
        await saga._void_with_flag(payment_id, "stripe", "pi_cancelled")

    assert flagged == [(payment_id, "pi_cancelled")]
