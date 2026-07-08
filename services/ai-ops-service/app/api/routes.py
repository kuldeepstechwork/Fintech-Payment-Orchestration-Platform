"""AI Ops API routes."""

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from typing import Optional
import os
import structlog

from app.agents.ops_agent import OpsAgent, TokenBudgetExceededError
from app.redis_client import get_redis

logger = structlog.get_logger(__name__)
router = APIRouter()


class AnalysisRequest(BaseModel):
    query: str
    session_id: Optional[str] = None
    context: Optional[dict] = None


class AnalysisResponse(BaseModel):
    analysis: str
    session_id: str
    sources: list = []


_agent: Optional[OpsAgent] = None


def get_agent() -> OpsAgent:
    global _agent
    if _agent is None:
        api_key = os.environ.get("OPENAI_API_KEY", "")
        if not api_key:
            raise HTTPException(500, "OpenAI API key not configured")
        _agent = OpsAgent(openai_api_key=api_key, redis_client=get_redis())
    return _agent


@router.post("/analyze", response_model=AnalysisResponse)
async def analyze(request: AnalysisRequest):
    """
    Submit an operational query to the AI agent.

    Examples:
    - "Why is payment service P99 latency spiking?"
    - "Summarize the last incident"
    - "What's causing the high error rate on stripe payments?"
    - "Forecast capacity needs for next Black Friday"

    Routed to gpt-4o-mini (medium complexity) — see /incident-summary for
    genuine RCA, which uses gpt-4o.
    """
    import uuid

    session_id = request.session_id or str(uuid.uuid4())
    agent = get_agent()
    try:
        result = await agent.run(
            query=request.query, session_id=session_id, complexity="medium"
        )
    except TokenBudgetExceededError as e:
        raise HTTPException(status_code=429, detail=str(e))
    return AnalysisResponse(analysis=result, session_id=session_id)


@router.post("/anomaly-detection")
async def detect_anomalies():
    """Run automated anomaly detection on current metrics."""
    from app.tools.metrics_tools import get_anomalies

    result = await get_anomalies.ainvoke({"service": None, "minutes_ago": 60})
    return {"anomalies": result}


@router.post("/incident-summary/{incident_id}")
async def generate_incident_summary(incident_id: str):
    """Generate AI-powered incident summary report — genuine RCA, uses gpt-4o."""
    agent = get_agent()
    query = f"Generate a complete incident report for incident {incident_id}. Include timeline, root cause, impact, and action items."
    try:
        result = await agent.run(
            query=query, session_id=incident_id, complexity="complex"
        )
    except TokenBudgetExceededError as e:
        raise HTTPException(status_code=429, detail=str(e))
    return {"incident_id": incident_id, "summary": result}
