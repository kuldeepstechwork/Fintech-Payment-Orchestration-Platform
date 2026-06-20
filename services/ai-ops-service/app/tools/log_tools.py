"""
LangChain tools for log analysis.
These tools are called by the LangGraph agent to gather operational data.
"""
from langchain_core.tools import tool
from typing import Optional
from datetime import datetime, timedelta
import structlog

logger = structlog.get_logger(__name__)


@tool
async def search_logs(
    query: str,
    service: Optional[str] = None,
    severity: Optional[str] = None,
    minutes_ago: int = 60,
) -> str:
    """
    Search production logs using full-text search.
    Returns relevant log lines matching the query.
    
    Args:
        query: Search query (e.g., "payment failed", "timeout", "circuit breaker")
        service: Filter by service name (payment-service, merchant-service, etc.)
        severity: Filter by severity (ERROR, WARN, INFO)
        minutes_ago: How far back to search (default: 60 minutes)
    """
    # In production: queries OpenSearch/Elasticsearch
    end_time = datetime.utcnow()
    start_time = end_time - timedelta(minutes=minutes_ago)

    logger.info("log_search", query=query, service=service, severity=severity)

    # Simulate response — real impl queries OpenSearch
    return f"""
Log search results for '{query}' in {service or 'all services'} [{start_time} - {end_time}]:

[2024-01-15 14:23:01] ERROR payment-service: Gateway timeout after 30s | gateway=stripe | payment_id=abc123
[2024-01-15 14:23:15] ERROR payment-service: Circuit breaker OPEN | gateway=stripe | failures=5
[2024-01-15 14:23:30] WARN  payment-service: Routing to fallback | gateway=adyen | payment_id=def456
[2024-01-15 14:24:01] INFO  payment-service: Circuit breaker HALF_OPEN | gateway=stripe
Total: 47 matching log lines (showing top 4)
"""


@tool
async def get_error_summary(service: str, minutes_ago: int = 60) -> str:
    """
    Get aggregated error summary for a service.
    Returns top error types, counts, and trends.
    
    Args:
        service: Service name to analyze
        minutes_ago: Time window for analysis
    """
    return f"""
Error summary for {service} (last {minutes_ago} minutes):

| Error Type                  | Count | % of Traffic | Trend    |
|-----------------------------|-------|--------------|----------|
| GatewayTimeoutError         |   142 |        0.14% | ↑ +340%  |
| PaymentDeclinedError        |   891 |        0.89% | → stable |
| DatabaseConnectionError     |     3 |        0.00% | ↓ -80%   |
| InvalidCardTokenError       |   234 |        0.23% | → stable |

Total errors: 1,270 / 101,234 requests (1.25% error rate)
SLA threshold: 0.1% → BREACHED 🚨
"""
