"""
Intelligent Gateway Router — selects optimal payment gateway.

Scoring algorithm weights:
- Acceptance rate: 40% (most important — directly affects revenue)
- Health score: 30% (circuit breaker state, recent error rate)
- Cost efficiency: 20% (processing fee differential)
- Latency score: 10% (P99 latency to gateway)
"""

from typing import List, Optional
import redis.asyncio as aioredis
import structlog

logger = structlog.get_logger(__name__)

GATEWAY_BASE_COSTS = {
    "stripe": {"fee_percent": 0.029, "fee_fixed": 30},  # 2.9% + $0.30
    "adyen": {"fee_percent": 0.022, "fee_fixed": 10},  # 2.2% + $0.10
    # NOTE: braintree deliberately excluded — app/gateway/adapters.py has no
    # BraintreeAdapter yet (get_gateway_adapter() only knows stripe/adyen).
    # Routing traffic to a gateway with no adapter always fails and skews
    # scoring for no benefit. Add it back here once BraintreeAdapter exists.
}


class GatewayRouter:
    """
    Selects the optimal gateway for a payment based on real-time scores.
    Scores are updated by a background job that monitors gateway health.
    """

    def __init__(self, redis: aioredis.Redis):
        self.redis = redis

    async def select_gateway(
        self,
        amount: int,
        currency: str,
        card_brand: Optional[str],
        merchant_id: str,
        exclude: List[str] = None,
    ) -> str:
        """Select optimal gateway. Returns gateway name."""
        exclude = exclude or []
        gateways = [g for g in GATEWAY_BASE_COSTS.keys() if g not in exclude]

        scores = {}
        for gateway in gateways:
            score = await self._score_gateway(gateway, amount, currency, card_brand)
            scores[gateway] = score
            logger.debug("gateway_score", gateway=gateway, score=score)

        if not scores:
            raise ValueError("No available gateways")

        selected = max(scores, key=scores.get)
        logger.info(
            "gateway_selected",
            gateway=selected,
            score=scores[selected],
            merchant_id=merchant_id,
        )
        return selected

    async def _score_gateway(
        self, gateway: str, amount: int, currency: str, card_brand: Optional[str]
    ) -> float:
        """Composite scoring: acceptance × 0.4 + health × 0.3 + cost × 0.2 + latency × 0.1"""

        acceptance_rate = await self._get_acceptance_rate(gateway, currency, card_brand)
        health_score = await self._get_health_score(gateway)
        cost_score = self._calculate_cost_score(gateway, amount)
        latency_score = await self._get_latency_score(gateway)

        score = (
            acceptance_rate * 0.4
            + health_score * 0.3
            + cost_score * 0.2
            + latency_score * 0.1
        )
        return score

    async def _get_acceptance_rate(
        self, gateway: str, currency: str, card_brand: Optional[str]
    ) -> float:
        """Get historical acceptance rate from Redis (updated by analytics job)."""
        key = f"gateway:acceptance:{gateway}:{currency}"
        rate = await self.redis.get(key)
        return float(rate) if rate else 0.85  # Default 85% if no data

    async def _get_health_score(self, gateway: str) -> float:
        """1.0 = fully healthy, 0.0 = circuit open."""
        from app.gateway.circuit_breaker import CircuitState

        state_key = f"cb:state:{gateway}"
        state = await self.redis.get(state_key)
        if not state or state == CircuitState.CLOSED:
            return 1.0
        elif state == CircuitState.HALF_OPEN:
            return 0.5
        else:
            return 0.0  # OPEN

    def _calculate_cost_score(self, gateway: str, amount: int) -> float:
        """Higher score = cheaper gateway. Normalized 0-1."""
        costs = {
            g: cfg["fee_percent"] * amount + cfg["fee_fixed"]
            for g, cfg in GATEWAY_BASE_COSTS.items()
        }
        max_cost = max(costs.values())
        min_cost = min(costs.values())
        if max_cost == min_cost:
            return 1.0
        # Invert: cheaper = higher score
        return (max_cost - costs[gateway]) / (max_cost - min_cost)

    async def _get_latency_score(self, gateway: str) -> float:
        """P99 latency score from Redis. Lower latency = higher score."""
        key = f"gateway:p99_latency:{gateway}"
        latency_ms = await self.redis.get(key)
        if not latency_ms:
            return 0.7
        latency = float(latency_ms)
        # Normalize: 0ms = 1.0, 2000ms = 0.0
        return max(0.0, 1.0 - (latency / 2000))
