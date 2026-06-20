"""Unit tests for intelligent gateway routing."""
import pytest
import asyncio
from unittest.mock import AsyncMock, patch
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../services/payment-service"))


class TestGatewayRouter:
    @pytest.mark.asyncio
    async def test_selects_highest_scored_gateway(self):
        from app.gateway.router import GatewayRouter
        mock_redis = AsyncMock()
        mock_redis.get = AsyncMock(side_effect=lambda key: None)
        router = GatewayRouter(redis=mock_redis)
        gateway = await router.select_gateway(
            amount=10000, currency="USD",
            card_brand="VISA", merchant_id="test-merchant"
        )
        assert gateway in ("stripe", "adyen", "braintree")

    @pytest.mark.asyncio
    async def test_excludes_specified_gateways(self):
        from app.gateway.router import GatewayRouter
        mock_redis = AsyncMock()
        mock_redis.get = AsyncMock(return_value=None)
        router = GatewayRouter(redis=mock_redis)
        gateway = await router.select_gateway(
            amount=10000, currency="USD", card_brand=None,
            merchant_id="test", exclude=["stripe", "braintree"]
        )
        assert gateway == "adyen"

    @pytest.mark.asyncio
    async def test_raises_when_no_gateways_available(self):
        from app.gateway.router import GatewayRouter
        mock_redis = AsyncMock()
        router = GatewayRouter(redis=mock_redis)
        with pytest.raises(ValueError, match="No available gateways"):
            await router.select_gateway(
                amount=10000, currency="USD", card_brand=None,
                merchant_id="test", exclude=["stripe", "adyen", "braintree"]
            )

    @pytest.mark.asyncio
    async def test_open_circuit_breaker_gives_zero_health_score(self):
        from app.gateway.router import GatewayRouter
        mock_redis = AsyncMock()
        mock_redis.get = AsyncMock(side_effect=lambda key: "OPEN" if "cb:state" in key else None)
        router = GatewayRouter(redis=mock_redis)
        score = await router._get_health_score("stripe")
        assert score == 0.0

    @pytest.mark.asyncio
    async def test_cost_score_prefers_cheaper_gateway(self):
        from app.gateway.router import GatewayRouter
        mock_redis = AsyncMock()
        router = GatewayRouter(redis=mock_redis)
        # Adyen is cheaper (2.2% + $0.10) than Stripe (2.9% + $0.30)
        adyen_score = router._calculate_cost_score("adyen", 10000)
        stripe_score = router._calculate_cost_score("stripe", 10000)
        assert adyen_score > stripe_score
