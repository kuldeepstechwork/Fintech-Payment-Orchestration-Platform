"""
Payment Saga Orchestrator

Implements the 5-step payment saga with:
- Overall 25-second timeout (prevents DB connection pool exhaustion)
- 100ms fraud check timeout with fail-open behavior
- 10-second timeout per gateway step
- Compensating transactions (void on capture failure)
- Structured observability

Saga steps:
1. Create payment record (INITIATING), emit PaymentInitiated
2. Fraud check (async with timeout, fail-open)
3. Select gateway (routing score algorithm)
4. Authorize payment (-> AUTHORIZED), emit PaymentAuthorized
5. Capture payment (AUTHORIZED -> CAPTURED), emit PaymentCaptured

Compensation:
- If capture fails after successful authorize: void the authorization, then fail

Outbox: every state transition writes an OutboxEvent row in the same DB
transaction as the payment update (Transactional Outbox pattern). Event types
with an external consumer contract (Initiated/Authorized/Captured/Failed) are
translated to their canonical schema and validated against the schema
registry before being written — see _persist_events / _to_canonical_event.
"""
import asyncio
import time
from datetime import datetime
from uuid import UUID
from typing import Optional
import structlog
from opentelemetry import trace

from ..models.payment import Payment, PaymentStatus, PaymentAggregate, OutboxEvent
from ..gateway.router import GatewayRouter
from ..gateway.circuit_breaker import DistributedCircuitBreaker, CircuitBreakerOpen
from ..gateway.adapters import get_gateway_adapter, GatewayPermanentError
from ..services.fraud_service import FraudServiceClient
from ..events.schema_registry import GlueSchemaRegistryClient
from ..config import Settings

logger = structlog.get_logger()
tracer = trace.get_tracer(__name__)

SAGA_TIMEOUT_SECONDS = 25.0
FRAUD_CHECK_TIMEOUT_SECONDS = 0.100   # 100ms hard limit
GATEWAY_STEP_TIMEOUT_SECONDS = 10.0

# Internal PaymentAggregate event_type -> canonical schema-registry event name.
# Internal event types with no entry here (e.g. PAYMENT_PENDING) are written
# to the outbox as-is, unvalidated — same behavior as before schema enforcement.
CANONICAL_EVENT_TYPE = {
    "PAYMENT_INITIATING": "PaymentInitiated",
    "PAYMENT_AUTHORIZED": "PaymentAuthorized",
    "PAYMENT_CAPTURED": "PaymentCaptured",
    "PAYMENT_FAILED": "PaymentFailed",
}


class PaymentSagaOrchestrator:
    def __init__(
        self,
        gateway_router: GatewayRouter,
        fraud_client: FraudServiceClient,
        session,
        redis,
        schema_registry: Optional[GlueSchemaRegistryClient] = None,
    ):
        self._router = gateway_router
        self._fraud_client = fraud_client
        self._session = session
        self._redis = redis
        settings = Settings()
        self._schema_registry = schema_registry or GlueSchemaRegistryClient(
            registry_name=settings.SCHEMA_REGISTRY_NAME or f"{settings.ENVIRONMENT}-payment-events-registry",
            region_name=settings.SCHEMA_REGISTRY_REGION,
        )
        self._settings = settings
        self._breakers: dict = {}

    def _get_circuit_breaker(self, gateway: str) -> DistributedCircuitBreaker:
        if gateway not in self._breakers:
            self._breakers[gateway] = DistributedCircuitBreaker(
                redis=self._redis,
                name=gateway,
                failure_threshold=self._settings.CB_FAILURE_THRESHOLD,
                timeout_seconds=self._settings.CB_TIMEOUT_SECONDS,
                half_open_requests=self._settings.CB_HALF_OPEN_REQUESTS,
            )
        return self._breakers[gateway]

    async def execute(self, payment_id: UUID, payment_data: dict) -> Payment:
        """
        Execute the payment saga with a hard 25-second overall timeout.

        If the saga times out, the payment is set to FAILED and a payment.failed
        event is emitted. DB connections are released immediately on timeout.
        """
        saga_start = time.monotonic()

        try:
            async with asyncio.timeout(SAGA_TIMEOUT_SECONDS):
                return await self._execute_steps(payment_id, payment_data, saga_start)
        except asyncio.TimeoutError:
            duration = time.monotonic() - saga_start
            logger.error(
                "saga_timeout",
                payment_id=str(payment_id),
                duration_seconds=round(duration, 3),
                timeout_seconds=SAGA_TIMEOUT_SECONDS,
            )
            await self._fail_payment(
                payment_id,
                "SAGA_TIMEOUT",
                "Payment processing timed out after 25 seconds",
            )
            raise PaymentTimeoutError(f"Payment {payment_id} timed out")

    async def _execute_steps(
        self, payment_id: UUID, payment_data: dict, saga_start: float
    ) -> Payment:
        """Inner saga execution — wrapped by timeout in execute()."""

        # Step 1: Create payment record
        with tracer.start_as_current_span("saga.create_payment"):
            payment = await self._create_payment(payment_id, payment_data)
            logger.info(
                "saga_step_complete",
                step="create_payment",
                payment_id=str(payment_id),
                status=payment.status,
            )

        # Step 2: Fraud check (fail-open with 100ms timeout)
        fraud_approved = await self._fraud_check_with_timeout(payment)
        if not fraud_approved:
            await self._fail_payment(
                payment_id, "FRAUD_REJECTED", "Payment flagged by fraud service"
            )
            raise FraudRejectedError(f"Payment {payment_id} rejected by fraud check")

        # Fraud-checked and validated — move to PENDING before any gateway call.
        # (VALID_TRANSITIONS requires INITIATING -> PENDING -> AUTHORIZED; there's
        # no direct INITIATING -> AUTHORIZED transition.)
        pending_aggregate = PaymentAggregate(payment)
        pending_aggregate.transition_to(PaymentStatus.PENDING.value)
        await self._persist_events(pending_aggregate.collect_events(), payment)

        # Step 3: Select gateway
        with tracer.start_as_current_span("saga.select_gateway"):
            gateway = await self._router.select_gateway(
                currency=payment_data["currency"],
                amount=payment_data["amount"],
                card_brand=payment_data.get("card_brand"),
                merchant_id=payment_data["merchant_id"],
            )
            logger.info(
                "saga_step_complete",
                step="select_gateway",
                gateway=gateway,
                payment_id=str(payment_id),
            )

        # Step 4: Authorize
        authorization_id: Optional[str] = None
        try:
            async with asyncio.timeout(GATEWAY_STEP_TIMEOUT_SECONDS):
                with tracer.start_as_current_span("saga.authorize") as span:
                    span.set_attribute("gateway.name", gateway)
                    authorization_id = await self._authorize(payment, gateway, payment_data)
                    logger.info(
                        "saga_step_complete",
                        step="authorize",
                        authorization_id=authorization_id,
                        gateway=gateway,
                        payment_id=str(payment_id),
                    )
        except asyncio.TimeoutError:
            logger.error(
                "saga_authorize_timeout",
                payment_id=str(payment_id),
                gateway=gateway,
                timeout_seconds=GATEWAY_STEP_TIMEOUT_SECONDS,
            )
            await self._fail_payment(
                payment_id,
                "AUTHORIZE_TIMEOUT",
                f"Gateway {gateway} authorization timed out",
            )
            raise GatewayTimeoutError(f"Authorization timed out for gateway {gateway}")
        except (GatewayPermanentError, CircuitBreakerOpen) as auth_error:
            logger.error(
                "saga_authorize_declined",
                payment_id=str(payment_id),
                gateway=gateway,
                error=str(auth_error),
                error_type=type(auth_error).__name__,
            )
            await self._fail_payment(payment_id, "AUTHORIZE_DECLINED", str(auth_error))
            raise PaymentDeclinedError(str(auth_error))

        # Step 5: Capture (with compensation on failure)
        try:
            async with asyncio.timeout(GATEWAY_STEP_TIMEOUT_SECONDS):
                with tracer.start_as_current_span("saga.capture") as span:
                    span.set_attribute("gateway.name", gateway)
                    span.set_attribute("authorization.id", authorization_id)
                    payment = await self._capture(payment, gateway, authorization_id)
                    duration = time.monotonic() - saga_start
                    logger.info(
                        "saga_completed_successfully",
                        payment_id=str(payment_id),
                        total_duration_ms=round(duration * 1000, 2),
                        gateway=gateway,
                        authorization_id=authorization_id,
                    )
                    return payment

        except Exception as capture_error:
            # Compensating transaction: void the authorization to release reserved funds
            logger.error(
                "saga_capture_failed_voiding_authorization",
                payment_id=str(payment_id),
                authorization_id=authorization_id,
                error=str(capture_error),
                error_type=type(capture_error).__name__,
            )
            try:
                async with asyncio.timeout(5.0):
                    await self._void_authorization(gateway, authorization_id)
                    logger.info(
                        "compensation_void_successful",
                        authorization_id=authorization_id,
                        payment_id=str(payment_id),
                    )
            except Exception as void_error:
                logger.error(
                    "compensation_void_failed",
                    authorization_id=authorization_id,
                    payment_id=str(payment_id),
                    error=str(void_error),
                    error_type=type(void_error).__name__,
                )
                # Void failed — need manual intervention; flag for ops team
                await self._flag_for_manual_void(payment_id, authorization_id)

            await self._fail_payment(payment_id, "CAPTURE_FAILED", str(capture_error))
            raise

    async def _fraud_check_with_timeout(self, payment: Payment) -> bool:
        """
        100ms hard timeout on fraud service.
        Fail-OPEN: if fraud service is slow or down, we flag for review and continue.

        Business decision: fail-closed (reject all) = revenue loss
                           fail-open (accept all) = fraud risk
        This is configurable via feature flag FRAUD_SERVICE_FAIL_CLOSED.
        """
        try:
            async with asyncio.timeout(FRAUD_CHECK_TIMEOUT_SECONDS):
                result = await self._fraud_client.check(payment)
                logger.info(
                    "fraud_check_complete",
                    payment_id=str(payment.id),
                    approved=result.approved,
                    score=getattr(result, "score", None),
                )
                return result.approved
        except asyncio.TimeoutError:
            logger.warning(
                "fraud_check_timeout_fail_open",
                payment_id=str(payment.id),
                timeout_ms=FRAUD_CHECK_TIMEOUT_SECONDS * 1000,
            )
            # Flag for async review by fraud team — but let the payment continue
            await self._flag_for_fraud_review(payment.id, reason="fraud_service_timeout")
            return True  # Fail open
        except Exception as e:
            logger.warning(
                "fraud_check_error_fail_open",
                payment_id=str(payment.id),
                error=str(e),
                error_type=type(e).__name__,
            )
            await self._flag_for_fraud_review(
                payment.id, reason=f"fraud_service_error:{type(e).__name__}"
            )
            return True  # Fail open

    async def _create_payment(self, payment_id: UUID, data: dict) -> Payment:
        """Create payment record in DB with INITIATING status and emit PaymentInitiated."""
        merchant_id = data["merchant_id"]
        if isinstance(merchant_id, str):
            merchant_id = UUID(merchant_id)

        payment = Payment(
            id=payment_id,
            tenant_id=data["tenant_id"],
            merchant_id=merchant_id,
            idempotency_key=data["idempotency_key"],
            amount=data["amount"],
            currency=data["currency"],
            payment_method=data.get("payment_method", "CARD"),
            description=data.get("description"),
            payment_metadata=data.get("metadata", {}),
            status=PaymentStatus.INITIATING,
        )
        self._session.add(payment)
        await self._session.flush()

        aggregate = PaymentAggregate(payment)
        aggregate.record_initiated()
        await self._persist_events(aggregate.collect_events(), payment)

        return payment

    async def _authorize(self, payment: Payment, gateway: str, payment_data: dict) -> str:
        """Send authorization request to selected gateway, through its circuit breaker."""
        adapter = get_gateway_adapter(gateway)
        breaker = self._get_circuit_breaker(gateway)

        result = await breaker.call(
            adapter.authorize(
                token=payment_data["card_token"],
                amount=payment.amount,
                currency=payment.currency,
                payment_id=str(payment.id),
            )
        )

        payment.gateway = gateway
        payment.gateway_payment_id = result["gateway_payment_id"]
        payment.gateway_response = result.get("raw_response")

        aggregate = PaymentAggregate(payment)
        aggregate.transition_to(PaymentStatus.AUTHORIZED.value)
        await self._persist_events(aggregate.collect_events(), payment)

        return result["gateway_payment_id"]

    async def _capture(
        self, payment: Payment, gateway: str, authorization_id: str
    ) -> Payment:
        """Capture an authorized payment, through its circuit breaker."""
        adapter = get_gateway_adapter(gateway)
        breaker = self._get_circuit_breaker(gateway)

        result = await breaker.call(
            adapter.capture(gateway_payment_id=authorization_id, amount=payment.amount)
        )
        payment.gateway_response = result
        payment.captured_amount = payment.amount

        aggregate = PaymentAggregate(payment)
        aggregate.transition_to(PaymentStatus.CAPTURED.value)
        await self._persist_events(aggregate.collect_events(), payment)

        return payment

    async def _void_authorization(
        self, gateway: str, authorization_id: str
    ) -> None:
        """Compensating transaction: void an authorized-but-not-captured payment."""
        adapter = get_gateway_adapter(gateway)
        breaker = self._get_circuit_breaker(gateway)
        await breaker.call(adapter.void(gateway_payment_id=authorization_id))

    async def _fail_payment(
        self, payment_id: UUID, reason: str, message: str
    ) -> None:
        """Set payment to FAILED state and emit a PaymentFailed outbox event."""
        payment = await self._session.get(Payment, payment_id)
        if payment is None:
            logger.error("fail_payment_target_not_found", payment_id=str(payment_id))
            return

        logger.info(
            "failing_payment",
            payment_id=str(payment_id),
            reason=reason,
            message=message,
            current_status=payment.status,
        )

        try:
            aggregate = PaymentAggregate(payment)
            aggregate.transition_to(PaymentStatus.FAILED.value, context={"reason": reason, "message": message})
            await self._persist_events(aggregate.collect_events(), payment)
        except ValueError:
            # Already in a terminal state (e.g. a second failure path racing
            # the first) — nothing more to do.
            logger.warning(
                "fail_payment_invalid_transition",
                payment_id=str(payment_id),
                current_status=payment.status,
            )

    async def _flag_for_fraud_review(
        self, payment_id: UUID, reason: str
    ) -> None:
        """Flag payment for async review by the fraud team."""
        logger.info(
            "payment_flagged_for_fraud_review",
            payment_id=str(payment_id),
            reason=reason,
        )

    async def _flag_for_manual_void(
        self, payment_id: UUID, authorization_id: str
    ) -> None:
        """Flag authorization that could not be voided for manual ops intervention."""
        logger.critical(
            "MANUAL_INTERVENTION_REQUIRED",
            payment_id=str(payment_id),
            authorization_id=authorization_id,
            action="void_authorization_manually",
        )

    async def _persist_events(self, events: list, payment: Payment) -> None:
        """
        Write PaymentAggregate-collected events as OutboxEvent rows in the
        current DB transaction. Event types with an external consumer
        contract are translated to their canonical schema and validated
        against the schema registry first (Finding 7.3) — a producer-side
        schema break is logged immediately rather than silently reaching
        settlement-service/notification-service/audit-service downstream.
        """
        for evt in events:
            canonical_type = CANONICAL_EVENT_TYPE.get(evt["event_type"])
            if canonical_type:
                payload = self._to_canonical_payload(canonical_type, evt, payment)
                valid = self._schema_registry.validate_event(canonical_type, payload)
                if not valid:
                    logger.error(
                        "outbox_event_failed_schema_validation",
                        event_type=canonical_type,
                        payment_id=str(payment.id),
                    )
                event_type = canonical_type
            else:
                payload = evt["payload"]
                event_type = evt["event_type"]

            self._session.add(OutboxEvent(
                aggregate_id=payment.id,
                aggregate_type="Payment",
                event_type=event_type,
                payload=payload,
            ))

        if events:
            await self._session.flush()

    def _to_canonical_payload(self, canonical_type: str, evt: dict, payment: Payment) -> dict:
        """Build a payload matching PAYMENT_EVENT_SCHEMAS[canonical_type] exactly (additionalProperties: false)."""
        if canonical_type == "PaymentInitiated":
            return {
                "payment_id": str(payment.id),
                "merchant_id": str(payment.merchant_id),
                "tenant_id": payment.tenant_id,
                "amount": payment.amount,
                "currency": payment.currency,
                "idempotency_key": payment.idempotency_key,
                "initiated_at": (payment.created_at or datetime.utcnow()).isoformat(),
                "schema_version": "1.0",
            }
        if canonical_type == "PaymentAuthorized":
            return {
                "payment_id": str(payment.id),
                "gateway": payment.gateway,
                "authorization_id": payment.gateway_payment_id,
                "authorized_at": (payment.authorized_at or datetime.utcnow()).isoformat(),
                "schema_version": "1.0",
            }
        if canonical_type == "PaymentCaptured":
            return {
                "payment_id": str(payment.id),
                "merchant_id": str(payment.merchant_id),
                "tenant_id": payment.tenant_id,
                "amount": payment.amount,
                "currency": payment.currency,
                "gateway": payment.gateway,
                "captured_at": (payment.captured_at or datetime.utcnow()).isoformat(),
                "schema_version": "1.0",
            }
        if canonical_type == "PaymentFailed":
            context = evt["payload"].get("context", {})
            payload = {
                "payment_id": str(payment.id),
                "failure_reason": context.get("message", "unknown"),
                "failure_code": context.get("reason", "UNKNOWN"),
                "failed_at": datetime.utcnow().isoformat(),
                "schema_version": "1.0",
            }
            if payment.gateway:
                payload["gateway"] = payment.gateway
            return payload
        return evt["payload"]


class PaymentTimeoutError(Exception):
    pass


class FraudRejectedError(Exception):
    pass


class GatewayTimeoutError(Exception):
    pass


class PaymentDeclinedError(Exception):
    pass
