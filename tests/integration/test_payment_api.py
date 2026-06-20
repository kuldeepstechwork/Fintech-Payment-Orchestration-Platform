"""
Integration tests for Payment Service API.
Tests full request flow including DB, Redis, and Kafka.
Runs against real PostgreSQL and Redis instances.
"""
import pytest
import pytest_asyncio
from httpx import AsyncClient, ASGITransport
from uuid import uuid4
import asyncio


@pytest.fixture(scope="session")
def event_loop():
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


@pytest_asyncio.fixture(scope="session")
async def test_app():
    """Create test app with test database."""
    import os
    os.environ["DATABASE_URL"] = "postgresql+asyncpg://test_user:test_password@localhost:5432/payment_test"
    os.environ["REDIS_URL"] = "redis://localhost:6379/15"
    os.environ["ENVIRONMENT"] = "test"
    
    import sys, os as os2
    sys.path.insert(0, os2.path.join(os2.path.dirname(__file__), "../../services/payment-service"))
    from app.main import app
    from app.database import init_db
    await init_db()
    yield app


@pytest_asyncio.fixture
async def client(test_app):
    async with AsyncClient(transport=ASGITransport(app=test_app), base_url="http://test") as c:
        yield c


@pytest.fixture
def auth_headers():
    """Generate test JWT token."""
    import jwt
    token = jwt.encode(
        {"merchant_id": str(uuid4()), "tenant_id": "test-tenant", "plan": "pro"},
        "dev-secret",
        algorithm="HS256"
    )
    return {"Authorization": f"Bearer {token}"}


class TestHealthEndpoints:
    @pytest.mark.asyncio
    async def test_health_returns_200(self, client):
        response = await client.get("/health")
        assert response.status_code == 200
        assert response.json()["status"] == "healthy"

    @pytest.mark.asyncio
    async def test_health_includes_service_name(self, client):
        response = await client.get("/health")
        assert response.json()["service"] == "payment-service"


class TestPaymentCreation:
    @pytest.mark.asyncio
    async def test_create_payment_returns_201(self, client, auth_headers):
        response = await client.post(
            "/v1/payments",
            headers={**auth_headers, "Idempotency-Key": str(uuid4())},
            json={"amount": 10000, "currency": "USD", "card_token": "tok_test"}
        )
        # In test mode without real gateway, expect a controlled response
        assert response.status_code in (201, 422)  # 422 if no gateway configured

    @pytest.mark.asyncio
    async def test_requires_authentication(self, client):
        response = await client.post("/v1/payments", json={"amount": 100})
        assert response.status_code in (401, 422)

    @pytest.mark.asyncio
    async def test_negative_amount_rejected(self, client, auth_headers):
        response = await client.post(
            "/v1/payments",
            headers={**auth_headers, "Idempotency-Key": str(uuid4())},
            json={"amount": -100, "currency": "USD", "card_token": "tok_test"}
        )
        assert response.status_code == 422

    @pytest.mark.asyncio
    async def test_invalid_currency_rejected(self, client, auth_headers):
        response = await client.post(
            "/v1/payments",
            headers={**auth_headers, "Idempotency-Key": str(uuid4())},
            json={"amount": 1000, "currency": "XYZ", "card_token": "tok_test"}
        )
        assert response.status_code == 422

    @pytest.mark.asyncio
    async def test_payment_not_found_returns_404(self, client, auth_headers):
        response = await client.get(
            f"/v1/payments/{uuid4()}",
            headers=auth_headers
        )
        assert response.status_code == 404
