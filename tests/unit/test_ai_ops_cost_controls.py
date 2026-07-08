"""Unit tests for AI Ops cost controls (Finding 7.1): model selection and the
Redis-backed daily token budget guard."""
import pytest
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../services/ai-ops-service"))

from app.agents.ops_agent import select_model, DAILY_TOKEN_BUDGET, OpsAgent, TokenBudgetExceededError, _budget_key


class FakeRedis:
    def __init__(self, initial=None):
        self._store = dict(initial or {})

    async def get(self, key):
        return self._store.get(key)

    async def incrby(self, key, amount):
        self._store[key] = str(int(self._store.get(key, 0)) + amount)
        return int(self._store[key])

    async def expire(self, key, seconds):
        pass


class TestSelectModel:
    def test_simple_and_medium_use_cheap_model(self):
        assert select_model("simple") == "gpt-4o-mini"
        assert select_model("medium") == "gpt-4o-mini"

    def test_complex_uses_gpt4o(self):
        assert select_model("complex") == "gpt-4o"

    def test_unknown_complexity_defaults_to_cheap_model(self):
        assert select_model("nonsense") == "gpt-4o-mini"


@pytest.mark.asyncio
class TestTokenBudgetGuard:
    async def test_check_budget_passes_when_under_limit(self):
        redis = FakeRedis({_budget_key(): str(DAILY_TOKEN_BUDGET - 1)})
        agent = OpsAgent(openai_api_key="test-key", redis_client=redis)
        await agent._check_budget()  # should not raise

    async def test_check_budget_raises_when_at_or_over_limit(self):
        redis = FakeRedis({_budget_key(): str(DAILY_TOKEN_BUDGET)})
        agent = OpsAgent(openai_api_key="test-key", redis_client=redis)
        with pytest.raises(TokenBudgetExceededError):
            await agent._check_budget()

    async def test_check_budget_noop_without_redis(self):
        agent = OpsAgent(openai_api_key="test-key", redis_client=None)
        await agent._check_budget()  # should not raise — no budget tracking configured

    async def test_record_usage_accumulates_in_redis(self):
        redis = FakeRedis()
        agent = OpsAgent(openai_api_key="test-key", redis_client=redis)
        await agent._record_usage(500)
        await agent._record_usage(300)
        assert redis._store[_budget_key()] == "800"
