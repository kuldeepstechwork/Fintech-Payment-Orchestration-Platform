"""
Notification Service — Event-driven webhook and notification delivery.
Consumes payment events, delivers to merchant endpoints with retry/DLQ.
"""

from contextlib import asynccontextmanager
from fastapi import FastAPI
import asyncio
import structlog
from app.consumers.event_consumer import NotificationEventConsumer

logger = structlog.get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    consumer = NotificationEventConsumer()
    task = asyncio.create_task(consumer.start())
    yield
    task.cancel()


app = FastAPI(title="Notification Service", version="1.0.0", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"status": "healthy", "service": "notification-service"}
