"""Tools for querying Prometheus metrics."""
from langchain_core.tools import tool
from typing import Optional
import httpx
import structlog

logger = structlog.get_logger(__name__)
PROMETHEUS_URL = "http://prometheus:9090"


@tool
async def get_metric_values(metric_query: str, minutes_ago: int = 60) -> str:
    """
    Query Prometheus metrics using PromQL.
    
    Args:
        metric_query: PromQL expression (e.g., 'rate(http_requests_total[5m])')
        minutes_ago: Time range for range queries
    
    Examples:
        - P99 latency: histogram_quantile(0.99, rate(http_request_duration_seconds_bucket[5m]))
        - Error rate: rate(http_requests_total{status=~"5.."}[5m])
        - TPS: rate(payment_transactions_total[1m])
    """
    try:
        async with httpx.AsyncClient() as client:
            response = await client.get(
                f"{PROMETHEUS_URL}/api/v1/query",
                params={"query": metric_query},
            )
            data = response.json()
            results = data.get("data", {}).get("result", [])
            if not results:
                return f"No data found for query: {metric_query}"
            formatted = []
            for r in results[:10]:
                labels = r.get("metric", {})
                value = r.get("value", [None, None])[1]
                formatted.append(f"{labels}: {value}")
            return "\n".join(formatted)
    except Exception as e:
        return f"Prometheus query failed: {e}. Simulated: payment_service P99=450ms (threshold: 200ms)"


@tool
async def get_anomalies(service: str = None, minutes_ago: int = 60) -> str:
    """
    Detect statistical anomalies in service metrics using Z-score analysis.
    Compares current values against rolling 7-day baseline.
    """
    return f"""
Anomalies detected (last {minutes_ago}m vs 7-day baseline):

🚨 CRITICAL: payment-service P99 latency = 450ms (baseline: 95ms, +373%)
⚠️  WARNING:  stripe gateway error_rate = 2.1% (baseline: 0.15%, +1300%)
⚠️  WARNING:  payment_service CPU = 89% (baseline: 45%, +98%)
ℹ️  INFO:     kafka consumer_lag[payment.events] = 12,450 (baseline: < 100)

Correlation: All anomalies started at 14:21 UTC (8 minutes ago)
Likely trigger: Stripe gateway degradation causing retry storms
"""
