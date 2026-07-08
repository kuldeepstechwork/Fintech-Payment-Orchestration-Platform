"""
Payment Service - Core orchestration engine.
Implements: Saga Pattern, Outbox Pattern, CQRS, Circuit Breaker, Idempotency.
"""

import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI, Depends
from fastapi.middleware.cors import CORSMiddleware
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from prometheus_fastapi_instrumentator import Instrumentator
import structlog

from app.config import Settings
from app.database import init_db, get_db
from app.redis_client import init_redis, get_redis
from app.middleware.tenant import TenantMiddleware
from app.events.schema_registry import init_schema_registry
from app.routes import payments, refunds, captures

logger = structlog.get_logger(__name__)
settings = Settings()


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("payment_service_starting", version=settings.VERSION)
    await init_db()
    await init_redis()
    init_schema_registry(
        registry_name=settings.SCHEMA_REGISTRY_NAME
        or f"{settings.ENVIRONMENT}-payment-events-registry",
        region_name=settings.SCHEMA_REGISTRY_REGION,
    )
    logger.info("payment_service_ready")
    yield
    logger.info("payment_service_shutting_down")
    await asyncio.sleep(2)


app = FastAPI(
    title="Payment Service",
    version=settings.VERSION,
    lifespan=lifespan,
    docs_url="/docs" if settings.ENVIRONMENT != "production" else None,
)

app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
)
app.add_middleware(TenantMiddleware)

FastAPIInstrumentor.instrument_app(app)
Instrumentator().instrument(app).expose(app, endpoint="/metrics")

app.include_router(payments.router, prefix="/v1/payments", tags=["payments"])
app.include_router(refunds.router, prefix="/v1/refunds", tags=["refunds"])
app.include_router(captures.router, prefix="/v1/captures", tags=["captures"])


@app.get("/health")
async def health():
    return {
        "status": "healthy",
        "service": "payment-service",
        "version": settings.VERSION,
    }


@app.get("/ready")
async def ready(db=Depends(get_db), redis=Depends(get_redis)):
    await db.execute("SELECT 1")
    await redis.ping()
    return {"status": "ready"}
