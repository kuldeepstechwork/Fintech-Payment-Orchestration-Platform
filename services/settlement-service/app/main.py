"""
Settlement Service — Fund movement and batch settlement processing.
Consumes PAYMENT_CAPTURED events and orchestrates fund disbursement to merchants.
"""

from contextlib import asynccontextmanager
from fastapi import FastAPI
import asyncio
import structlog
from app.consumers.kafka_consumer import SettlementKafkaConsumer

logger = structlog.get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    consumer = SettlementKafkaConsumer()
    task = asyncio.create_task(consumer.start())
    logger.info("settlement_service_starting")
    yield
    task.cancel()
    logger.info("settlement_service_stopped")


app = FastAPI(title="Settlement Service", version="1.0.0", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"status": "healthy", "service": "settlement-service"}


@app.get("/v1/settlements/{settlement_id}")
async def get_settlement(settlement_id: str):
    return {"settlement_id": settlement_id, "status": "PENDING"}


@app.get("/v1/settlements")
async def list_settlements(merchant_id: str = None, status: str = None):
    return {"data": [], "total": 0}
