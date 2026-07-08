"""
Fraud service client — thin HTTP client over an external fraud-scoring service.

The saga wraps every call to check() in its own 100ms timeout with fail-open
handling (see PaymentSagaOrchestrator._fraud_check_with_timeout), so this
client stays simple: no retries, no internal timeout logic duplicated here.

If FRAUD_SERVICE_URL is not configured, check() returns approved=True —
there is no bundled fraud-scoring service in this platform, and failing
closed on every payment because a URL is unset would be a worse default
than the saga's own documented fail-open behavior.
"""

from dataclasses import dataclass
from typing import Optional
import httpx
import structlog

logger = structlog.get_logger(__name__)


@dataclass
class FraudCheckResult:
    approved: bool
    score: Optional[float] = None


class FraudServiceClient:
    def __init__(self, base_url: str = ""):
        self._base_url = base_url
        self._client: Optional[httpx.AsyncClient] = (
            httpx.AsyncClient(base_url=base_url) if base_url else None
        )

    async def check(self, payment) -> FraudCheckResult:
        if self._client is None:
            return FraudCheckResult(approved=True, score=None)

        response = await self._client.post(
            "/v1/fraud/check",
            json={
                "payment_id": str(payment.id),
                "merchant_id": str(payment.merchant_id),
                "amount": payment.amount,
                "currency": payment.currency,
            },
        )
        response.raise_for_status()
        data = response.json()
        return FraudCheckResult(
            approved=bool(data.get("approved", True)), score=data.get("score")
        )
