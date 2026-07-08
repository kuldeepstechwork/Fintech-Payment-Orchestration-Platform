"""
AI Operations Service — LangGraph-powered operational intelligence.

Capabilities:
1. Log Analysis: Parse and summarize error patterns in production logs
2. Root Cause Analysis: Given an incident, trace causality through events
3. Anomaly Detection: Statistical + ML-based payment anomaly detection
4. Incident Summary: Auto-generate incident reports
5. Capacity Forecasting: Predict resource needs based on trends

Architecture:
- LangGraph for stateful multi-step agent workflows
- RAG over runbooks, past incidents, and architecture docs
- OpenAI GPT-4o for reasoning and generation
- Qdrant vector store for semantic search
"""

from contextlib import asynccontextmanager
from fastapi import FastAPI
import structlog
from app.api.routes import router
from app.redis_client import init_redis

logger = structlog.get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("ai_ops_service_starting")
    await init_redis()
    from app.rag.vector_store import initialize_vector_store

    await initialize_vector_store()
    logger.info("ai_ops_service_ready")
    yield


app = FastAPI(
    title="AI Operations Service",
    description="AI-powered operational intelligence for payment platform",
    version="1.0.0",
    lifespan=lifespan,
)
app.include_router(router, prefix="/v1/ai-ops")


@app.get("/health")
async def health():
    return {"status": "healthy", "service": "ai-ops-service"}
