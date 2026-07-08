"""
Merchant Service — Multi-tenant merchant management.
Handles onboarding, API key management, configuration, and analytics.
"""

from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from prometheus_fastapi_instrumentator import Instrumentator
import structlog

from app.routes import merchants, api_keys, webhooks
from app.config import Settings

logger = structlog.get_logger(__name__)
settings = Settings()


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("merchant_service_starting")
    yield


app = FastAPI(title="Merchant Service", version=settings.VERSION, lifespan=lifespan)
app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
)
FastAPIInstrumentor.instrument_app(app)
Instrumentator().instrument(app).expose(app)

app.include_router(merchants.router, prefix="/v1/merchants", tags=["merchants"])
app.include_router(api_keys.router, prefix="/v1/merchants", tags=["api-keys"])
app.include_router(webhooks.router, prefix="/v1/merchants", tags=["webhooks"])


@app.get("/health")
async def health():
    return {"status": "healthy", "service": "merchant-service"}
