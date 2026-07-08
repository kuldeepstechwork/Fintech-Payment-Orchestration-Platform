"""
Gateway Metrics Collector — Kubernetes CronJob (runs every 60 seconds)

Problem: The GatewayRouter._get_acceptance_rate() reads from Redis keys that need
to be populated by a background job. Without this job, all gateways default to
0.85 acceptance rate, making routing effectively random (ignoring real performance).

This job:
1. Queries Prometheus for real acceptance rates per gateway per currency (last 5 min)
2. Queries Prometheus for P99 latency per gateway (last 5 min)
3. Checks circuit breaker states in Redis
4. Updates Redis routing keys with TTL=120s (keys expire if job dies)

Redis keys updated:
  gateway:acceptance:{gateway}:{currency}  → float (e.g., "0.9423")
  gateway:latency:{gateway}               → float (ms, e.g., "145.2")
  gateway:health:{gateway}               → "1" (healthy) or "0" (unhealthy)
  gateway:metrics:last_updated           → timestamp (for staleness detection)
"""
import asyncio
import os
import time
import json
import httpx
import structlog
from redis.asyncio import Redis

logger = structlog.get_logger()

PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://prometheus:9090")
REDIS_URL = os.environ["REDIS_URL"]
GATEWAYS = os.getenv("GATEWAYS", "stripe,adyen,braintree").split(",")
CURRENCIES = os.getenv("CURRENCIES", "USD,EUR,GBP,SGD").split(",")
METRICS_TTL = int(os.getenv("METRICS_TTL_SECONDS", "120"))


async def query_prometheus(client: httpx.AsyncClient, promql: str) -> float:
    """Query Prometheus instant value. Returns 0.0 on any error."""
    try:
        response = await client.get(
            f"{PROMETHEUS_URL}/api/v1/query",
            params={"query": promql},
            timeout=5.0,
        )
        data = response.json()
        if data.get("status") == "success" and data["data"]["result"]:
            return float(data["data"]["result"][0]["value"][1])
        return 0.0
    except Exception as e:
        logger.warning("prometheus_query_failed", query=promql[:80], error=str(e))
        return 0.0


async def collect_and_update_metrics():
    """Main collection function — runs once per CronJob invocation."""
    redis = Redis.from_url(REDIS_URL, decode_responses=True)
    start_time = time.monotonic()
    updated_count = 0

    async with httpx.AsyncClient() as client:
        for gateway in GATEWAYS:
            # Query P99 latency for this gateway
            latency_query = f"""
                histogram_quantile(0.99,
                  sum(rate(payment_gateway_request_duration_seconds_bucket{{gateway="{gateway}"}}[5m])) by (le)
                ) * 1000
            """
            latency_ms = await query_prometheus(client, latency_query)

            for currency in CURRENCIES:
                # Query acceptance rate (authorized / total attempts) last 5 min
                acceptance_query = f"""
                    sum(rate(payment_gateway_authorizations_total{{gateway="{gateway}",currency="{currency}",result="success"}}[5m]))
                    /
                    sum(rate(payment_gateway_authorizations_total{{gateway="{gateway}",currency="{currency}"}}[5m]))
                """
                acceptance_rate = await query_prometheus(client, acceptance_query)

                # Clamp acceptance rate: if query returns 0 (no data), use conservative default
                if acceptance_rate <= 0:
                    acceptance_rate = 0.50  # Conservative default for unknown gateways
                    logger.warning(
                        "no_acceptance_data_using_conservative_default",
                        gateway=gateway,
                        currency=currency,
                    )

                await redis.set(
                    f"gateway:acceptance:{gateway}:{currency}",
                    str(round(acceptance_rate, 4)),
                    ex=METRICS_TTL,
                )
                updated_count += 1

            # Store latency (0 means no data — router uses default)
            await redis.set(
                f"gateway:latency:{gateway}",
                str(round(latency_ms, 2)),
                ex=METRICS_TTL,
            )

            # Health: gateway is healthy if circuit breaker is CLOSED
            cb_state = await redis.get(f"cb:state:{gateway}")
            is_healthy = "1" if (cb_state is None or cb_state == "CLOSED") else "0"
            await redis.set(f"gateway:health:{gateway}", is_healthy, ex=METRICS_TTL)

    # Update last_updated timestamp
    await redis.set("gateway:metrics:last_updated", str(time.time()), ex=300)

    duration = time.monotonic() - start_time
    logger.info(
        "gateway_metrics_updated",
        gateways=len(GATEWAYS),
        currencies=len(CURRENCIES),
        keys_updated=updated_count,
        duration_ms=round(duration * 1000, 2),
    )
    await redis.close()


if __name__ == "__main__":
    asyncio.run(collect_and_update_metrics())
