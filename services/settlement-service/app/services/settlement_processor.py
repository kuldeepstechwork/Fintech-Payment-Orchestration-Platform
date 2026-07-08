"""Settlement batch aggregation and processing."""

from typing import Dict, Any
from datetime import datetime, timedelta
import structlog

logger = structlog.get_logger(__name__)


class SettlementProcessor:
    """
    Processes payment events and creates settlement batches.

    Batching strategy: Group payments by (merchant_id, currency, settlement_date).
    Settlement date is next business day (T+1 for most gateways).
    """

    async def process(self, event: Dict[str, Any]) -> None:
        payload = event.get("payload", {})
        payment_id = payload.get("payment_id")
        merchant_id = payload.get("merchant_id")
        amount = payload.get("amount", 0)
        currency = payload.get("currency", "USD")
        gateway = payload.get("gateway", "unknown")

        # Calculate platform fee
        fee = self._calculate_fee(amount, gateway)
        net = amount - fee

        # Determine settlement date (T+1 business day)
        settlement_date = self._next_business_day()

        logger.info(
            "settlement_batch_entry_created",
            payment_id=payment_id,
            merchant_id=merchant_id,
            amount=amount,
            currency=currency,
            net=net,
            settlement_date=str(settlement_date),
        )
        # In production: upsert into settlement batch, trigger bank transfer

    def _calculate_fee(self, amount: int, gateway: str) -> int:
        """Calculate platform fee. Simplified: 0.5% + gateway passthrough."""
        platform_fee_rate = 0.005
        gateway_fees = {"stripe": 0.029 * amount + 30, "adyen": 0.022 * amount + 10}
        platform_fee = int(amount * platform_fee_rate)
        gateway_fee = int(gateway_fees.get(gateway, 0.029 * amount + 30))
        return platform_fee + gateway_fee

    def _next_business_day(self) -> datetime:
        """Simple next business day calculation."""
        d = datetime.utcnow() + timedelta(days=1)
        while d.weekday() >= 5:  # Skip Saturday=5, Sunday=6
            d += timedelta(days=1)
        return d
