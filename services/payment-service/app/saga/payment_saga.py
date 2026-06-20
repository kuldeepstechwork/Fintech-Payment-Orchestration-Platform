"""
Payment Saga Orchestrator — Distributed Transaction Coordination.

The Saga pattern handles distributed transactions where multiple services
need to participate. Unlike 2PC (Two-Phase Commit), Saga uses a sequence
of local transactions with compensating actions on failure.

Payment Saga steps:
1. Create payment record (INITIATING)
2. Fraud check
3. Select optimal gateway
4. Authorize payment on gateway
5. Capture payment (if capture_method=automatic)
6. Publish events via Outbox

Compensation:
- If step 4 fails after step 3: no compensation needed (gateway not charged)
- If step 5 fails: void the authorization (compensating transaction)
"""
import asyncio
from uuid import uuid4, UUID
from typing import Optional, Dict, Any
from datetime import datetime
import httpx
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
import redis.asyncio as aioredis
import structlog
from opentelemetry import trace

from app.models.payment import Payment, OutboxEvent, PaymentAggregate, PaymentStatus
from app.gateway.router import GatewayRouter
from app.gateway.circuit_breaker import CircuitBreakerOpen

logger = structlog.get_logger(__name__)
tracer = trace.get_tracer(__name__)


class PaymentSagaOrchestrator:
    """
    Orchestrator-style Saga: the Payment Service drives all steps.
    Alternative: Choreography (event-driven) — but orchestrator gives clearer failure visibility.
    """

    def __init__(self, db: AsyncSession, redis: aioredis.Redis):
        self.db = db
        self.redis = redis
        self.gateway_router = GatewayRouter(redis)

    async def execute(
        self,
        tenant_id: str,
        merchant_id: str,
        amount: int,
        currency: str,
        card_token: str,
        capture_method: str = "automatic",
        idempotency_key: Optional[str] = None,
        metadata: Dict[str, Any] = None,
        description: Optional[str] = None,
    ) -> Payment:
        """
        Execute payment saga. Returns completed Payment aggregate.
        
        Atomicity: DB writes are transactional. Gateway calls are NOT —
        hence the compensation logic.
        """
        saga_id = uuid4()

        with tracer.start_as_current_span("saga.payment.execute") as span:
            span.set_attribute("saga.id", str(saga_id))
            span.set_attribute("payment.amount", amount)

            # Step 1: Create payment in INITIATING state
            payment = await self._create_payment(
                tenant_id=tenant_id,
                merchant_id=merchant_id,
                amount=amount,
                currency=currency,
                idempotency_key=idempotency_key or str(saga_id),
                metadata=metadata or {},
                description=description,
            )

            aggregate = PaymentAggregate(payment)

            try:
                # Step 2: Fraud check (async, non-blocking for basic fraud)
                await self._check_fraud(payment, saga_id)
                aggregate.transition_to("PENDING")

                # Step 3: Select gateway
                gateway_name = await self.gateway_router.select_gateway(
                    amount=amount,
                    currency=currency,
                    card_brand=None,
                    merchant_id=merchant_id,
                )
                logger.info("gateway_selected", gateway=gateway_name, saga_id=str(saga_id))

                # Step 4: Authorize payment
                auth_result = await self._authorize_payment(
                    gateway_name=gateway_name,
                    card_token=card_token,
                    amount=amount,
                    currency=currency,
                    payment_id=payment.id,
                )

                payment.gateway = gateway_name
                payment.gateway_payment_id = auth_result["gateway_payment_id"]
                payment.gateway_response = auth_result
                aggregate.transition_to("AUTHORIZED", context={"gateway": gateway_name})

                # Step 5: Capture (if automatic)
                if capture_method == "automatic":
                    await self._capture_payment(
                        gateway=gateway_name,
                        gateway_payment_id=auth_result["gateway_payment_id"],
                        amount=amount,
                    )
                    aggregate.transition_to("CAPTURED")

            except CircuitBreakerOpen as e:
                logger.error("circuit_breaker_open", gateway=str(e), saga_id=str(saga_id))
                # Try fallback gateway
                try:
                    fallback_gateway = await self.gateway_router.select_gateway(
                        amount=amount, currency=currency, card_brand=None,
                        merchant_id=merchant_id, exclude=[str(e)]
                    )
                    auth_result = await self._authorize_payment(
                        gateway_name=fallback_gateway, card_token=card_token,
                        amount=amount, currency=currency, payment_id=payment.id
                    )
                    payment.gateway = fallback_gateway
                    payment.gateway_payment_id = auth_result["gateway_payment_id"]
                    aggregate.transition_to("AUTHORIZED")
                    if capture_method == "automatic":
                        await self._capture_payment(fallback_gateway, auth_result["gateway_payment_id"], amount)
                        aggregate.transition_to("CAPTURED")
                except Exception as fallback_err:
                    logger.error("fallback_gateway_failed", error=str(fallback_err))
                    aggregate.transition_to("FAILED", context={"reason": "all_gateways_unavailable"})

            except GatewayDeclineError as e:
                aggregate.transition_to("FAILED", context={"reason": e.code, "message": e.message})

            except Exception as e:
                logger.error("payment_saga_unexpected_error", error=str(e), saga_id=str(saga_id))
                aggregate.transition_to("FAILED", context={"reason": "internal_error"})
                # If we authorized but failed to capture, compensate
                if payment.gateway_payment_id:
                    await self._compensate_void(payment.gateway, payment.gateway_payment_id)

            finally:
                # Write all domain events to outbox (in same transaction)
                domain_events = aggregate.collect_events()
                for event in domain_events:
                    outbox_event = OutboxEvent(
                        aggregate_id=payment.id,
                        event_type=event["event_type"],
                        payload=event["payload"],
                    )
                    self.db.add(outbox_event)

                self.db.add(payment)
                await self.db.commit()
                await self.db.refresh(payment)

            return payment

    async def _create_payment(self, **kwargs) -> Payment:
        payment = Payment(id=uuid4(), **kwargs, payment_method="CARD")
        self.db.add(payment)
        await self.db.flush()  # Get ID without committing
        return payment

    async def _check_fraud(self, payment: Payment, saga_id: UUID) -> None:
        """Basic fraud check. In production: call dedicated Fraud Service."""
        # Velocity check: same card fingerprint, multiple transactions
        await asyncio.sleep(0)  # Non-blocking placeholder

    async def _authorize_payment(
        self, gateway_name: str, card_token: str,
        amount: int, currency: str, payment_id: UUID
    ) -> Dict:
        """Route to appropriate gateway adapter."""
        from app.gateway.adapters import get_gateway_adapter
        adapter = get_gateway_adapter(gateway_name)
        return await adapter.authorize(
            token=card_token, amount=amount,
            currency=currency, payment_id=str(payment_id)
        )

    async def _capture_payment(self, gateway: str, gateway_payment_id: str, amount: int) -> Dict:
        from app.gateway.adapters import get_gateway_adapter
        adapter = get_gateway_adapter(gateway)
        return await adapter.capture(gateway_payment_id=gateway_payment_id, amount=amount)

    async def _compensate_void(self, gateway: str, gateway_payment_id: str) -> None:
        """Compensating transaction: void an authorization."""
        try:
            from app.gateway.adapters import get_gateway_adapter
            adapter = get_gateway_adapter(gateway)
            await adapter.void(gateway_payment_id=gateway_payment_id)
            logger.info("compensation_void_success", gateway=gateway, gateway_payment_id=gateway_payment_id)
        except Exception as e:
            logger.error("compensation_void_failed", error=str(e))
            # Schedule manual review via audit event


class GatewayDeclineError(Exception):
    def __init__(self, code: str, message: str):
        self.code = code
        self.message = message
        super().__init__(f"{code}: {message}")
