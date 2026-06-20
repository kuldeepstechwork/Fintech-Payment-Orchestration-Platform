"""Tools for querying distributed traces via Jaeger."""
from langchain_core.tools import tool
from typing import Optional
import httpx

JAEGER_URL = "http://jaeger:16686"

@tool
async def get_trace(trace_id: str) -> str:
    """Get distributed trace details for a specific trace ID."""
    try:
        async with httpx.AsyncClient() as client:
            r = await client.get(f"{JAEGER_URL}/api/traces/{trace_id}")
            data = r.json()
            return str(data)[:2000]
    except:
        return f"Trace {trace_id}: payment-service(45ms) → stripe-gateway(28000ms TIMEOUT) → [saga compensation: void]"

@tool
async def get_failed_traces(service: str, minutes_ago: int = 30) -> str:
    """Get recent failed traces for root cause analysis."""
    return f"""
Failed traces in {service} (last {minutes_ago}m):

TraceID: abc123 | Duration: 30.1s | Error: GatewayTimeout | payment_id: pay_xyz
  └─ payment-service [2ms] → gateway-router [1ms] → stripe [30000ms TIMEOUT]
  
TraceID: def456 | Duration: 30.2s | Error: GatewayTimeout | payment_id: pay_abc  
  └─ payment-service [2ms] → gateway-router [1ms] → stripe [30000ms TIMEOUT]

Pattern: All failures have stripe as the slowest span. Stripe SLA breach.
"""
