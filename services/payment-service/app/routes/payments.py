"""
Payment API routes — CQRS: Commands (POST) separated from Queries (GET).
All commands are idempotent via Idempotency-Key header.
"""

from uuid import UUID
from typing import Optional, Dict, Any
from datetime import datetime
from fastapi import (
    APIRouter,
    Depends,
    HTTPException,
    Header,
    BackgroundTasks,
    status,
    Request,
)
from pydantic import BaseModel, Field, field_validator
from sqlalchemy.ext.asyncio import AsyncSession
import structlog
from opentelemetry import trace

from uuid import uuid4

from app.database import get_db
from app.redis_client import get_redis
from app.gateway.router import GatewayRouter
from app.services.fraud_service import FraudServiceClient
from app.events.schema_registry import get_schema_registry
from app.saga.payment_saga import (
    PaymentSagaOrchestrator,
    PaymentDeclinedError,
    FraudRejectedError,
    GatewayTimeoutError,
    PaymentTimeoutError,
)
from app.models.payment import Payment
from app.config import Settings

logger = structlog.get_logger(__name__)
tracer = trace.get_tracer(__name__)
router = APIRouter()


# --- Request / Response Models (Pydantic) ---


class CardPaymentRequest(BaseModel):
    """Card payment initiation request."""

    amount: int = Field(gt=0, description="Amount in smallest currency unit (cents)")
    currency: str = Field(min_length=3, max_length=3)
    payment_method: str = "CARD"
    card_token: str = Field(description="Tokenized card data — never raw PAN")
    description: Optional[str] = Field(None, max_length=1000)
    statement_descriptor: Optional[str] = Field(None, max_length=22)
    capture_method: str = Field(default="automatic", pattern="^(automatic|manual)$")
    metadata: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, v: str) -> str:
        if v.upper() not in {"USD", "EUR", "GBP", "SGD", "AUD", "CAD"}:
            raise ValueError(f"Unsupported currency: {v}")
        return v.upper()


class PaymentResponse(BaseModel):
    """Payment API response."""

    id: UUID
    status: str
    amount: int
    currency: str
    payment_method: str
    gateway: Optional[str]
    gateway_payment_id: Optional[str]
    created_at: datetime
    # Reads from Payment.payment_metadata (the ORM attribute can't be named
    # `metadata` — reserved by SQLAlchemy's DeclarativeBase) but keeps the
    # external API field named `metadata`.
    metadata: Dict[str, Any] = Field(validation_alias="payment_metadata")

    class Config:
        from_attributes = True
        populate_by_name = True


class ListPaymentsResponse(BaseModel):
    data: list[PaymentResponse]
    total: int
    page: int
    per_page: int
    has_more: bool


# --- Command Handlers ---


@router.post(
    "",
    response_model=PaymentResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Initiate a payment",
    description="""
    Initiate a new payment. This endpoint is idempotent — include an
    `Idempotency-Key` header to safely retry failed requests without
    double-charging.
    
    The payment flows through: INITIATING → PENDING → AUTHORIZED → CAPTURED
    """,
)
async def create_payment(
    request_body: CardPaymentRequest,
    request: Request,
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_db),
    redis=Depends(get_redis),
    idempotency_key: Optional[str] = Header(None, alias="Idempotency-Key"),
    x_request_id: Optional[str] = Header(None, alias="X-Request-Id"),
):
    if not idempotency_key:
        raise HTTPException(
            status_code=400, detail="Idempotency-Key header is required"
        )

    with tracer.start_as_current_span("payment.create") as span:
        tenant = getattr(request.state, "tenant", None)
        merchant_id = str(
            getattr(tenant, "merchant_id", "00000000-0000-0000-0000-000000000000")
        )
        tenant_id = str(getattr(tenant, "tenant_id", "default"))

        span.set_attribute("merchant.id", merchant_id)
        span.set_attribute("payment.amount", request_body.amount)
        span.set_attribute("payment.currency", request_body.currency)

        logger.info(
            "payment_create_requested",
            merchant_id=merchant_id,
            amount=request_body.amount,
            currency=request_body.currency,
            idempotency_key=idempotency_key,
        )

        # Check idempotency (Redis fast path)
        idem_cache_key = f"idem:{tenant_id}:{merchant_id}:{idempotency_key}"
        cached_payment_id = await redis.get(idem_cache_key)
        if cached_payment_id:
            existing = await db.get(Payment, cached_payment_id)
            if existing:
                logger.info("payment_idempotency_hit", idempotency_key=idempotency_key)
                return PaymentResponse.model_validate(existing)

        # Orchestrate payment via Saga
        settings = Settings()
        saga = PaymentSagaOrchestrator(
            gateway_router=GatewayRouter(redis=redis),
            fraud_client=FraudServiceClient(base_url=settings.FRAUD_SERVICE_URL),
            session=db,
            redis=redis,
            schema_registry=get_schema_registry(),
        )
        try:
            payment = await saga.execute(
                payment_id=uuid4(),
                payment_data={
                    "tenant_id": tenant_id,
                    "merchant_id": merchant_id,
                    "amount": request_body.amount,
                    "currency": request_body.currency,
                    "card_token": request_body.card_token,
                    "payment_method": request_body.payment_method,
                    "capture_method": request_body.capture_method,
                    "idempotency_key": idempotency_key,
                    "metadata": request_body.metadata,
                    "description": request_body.description,
                },
            )
        except (FraudRejectedError, PaymentDeclinedError) as e:
            raise HTTPException(status_code=402, detail=str(e))
        except (GatewayTimeoutError, PaymentTimeoutError) as e:
            raise HTTPException(status_code=504, detail=str(e))
        except ValueError as e:
            raise HTTPException(status_code=422, detail=str(e))
        except Exception as e:
            logger.error("payment_saga_failed", error=str(e), merchant_id=merchant_id)
            raise HTTPException(status_code=500, detail="Payment processing failed")

        # Cache idempotency key
        await redis.set(idem_cache_key, str(payment.id), ex=86400)

        return PaymentResponse.model_validate(payment)


# --- Query Handlers (CQRS Read Side) ---


@router.get(
    "/{payment_id}",
    response_model=PaymentResponse,
    summary="Get payment by ID",
)
async def get_payment(
    payment_id: UUID,
    request: Request,
    db: AsyncSession = Depends(get_db),
):
    with tracer.start_as_current_span("payment.get"):
        payment = await db.get(Payment, payment_id)
        if not payment:
            raise HTTPException(
                status_code=404, detail=f"Payment {payment_id} not found"
            )

        # Tenant isolation check
        tenant = getattr(request.state, "tenant", None)
        if tenant and payment.merchant_id != getattr(tenant, "merchant_id", None):
            raise HTTPException(
                status_code=404, detail=f"Payment {payment_id} not found"
            )

        return PaymentResponse.model_validate(payment)


@router.get(
    "",
    response_model=ListPaymentsResponse,
    summary="List payments with cursor-based pagination",
)
async def list_payments(
    request: Request,
    status_filter: Optional[str] = None,
    page: int = 1,
    per_page: int = 20,
    db: AsyncSession = Depends(get_db),
):
    from sqlalchemy import select, func

    tenant = getattr(request.state, "tenant", None)
    merchant_id = getattr(tenant, "merchant_id", None)

    query = select(Payment).where(Payment.merchant_id == merchant_id)
    if status_filter:
        query = query.where(Payment.status == status_filter)

    count_query = select(func.count()).select_from(query.subquery())
    total = await db.scalar(count_query)

    payments = await db.scalars(
        query.order_by(Payment.created_at.desc())
        .offset((page - 1) * per_page)
        .limit(per_page)
    )

    payment_list = list(payments)
    return ListPaymentsResponse(
        data=[PaymentResponse.model_validate(p) for p in payment_list],
        total=total or 0,
        page=page,
        per_page=per_page,
        has_more=(page * per_page) < (total or 0),
    )
