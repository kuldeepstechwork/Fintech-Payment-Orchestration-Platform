"""
Core reconciliation logic.

Algorithm:
1. Pull internal ledger entries for target date
2. Pull gateway settlement report (SFTP/API)
3. Match on (gateway_payment_id, amount, currency)
4. Categorize unmatched entries:
   - Internal only: payment processed but not in gateway report (investigate)
   - Gateway only: in gateway report but not in internal (critical — potential fraud)
   - Amount mismatch: both present but different amounts (fee error?)
5. Write discrepancy records
6. Alert finance team if discrepancy total > threshold
"""

from datetime import date
from typing import List, Dict
from dataclasses import dataclass
import structlog

logger = structlog.get_logger(__name__)


@dataclass
class LedgerEntry:
    payment_id: str
    gateway_payment_id: str
    amount: int
    currency: str
    gateway: str


@dataclass
class Discrepancy:
    type: str  # "amount_mismatch" | "missing_in_gateway" | "missing_in_internal"
    payment_id: str
    gateway_payment_id: str
    internal_amount: int
    gateway_amount: int
    currency: str
    severity: str  # "critical" | "warning" | "info"


class ReconciliationEngine:
    """
    Compares internal payment ledger against gateway settlement reports.
    Produces a Discrepancy report for finance review.
    """

    async def reconcile(self, target_date: date, gateway: str) -> Dict:
        """Run full reconciliation for a gateway on a given date."""
        internal_entries = await self._get_internal_entries(target_date, gateway)
        gateway_entries = await self._get_gateway_entries(target_date, gateway)

        internal_map = {e.gateway_payment_id: e for e in internal_entries}
        gateway_map = {e.gateway_payment_id: e for e in gateway_entries}

        discrepancies = []
        matched = 0

        # Check all internal entries
        for gw_id, internal in internal_map.items():
            if gw_id not in gateway_map:
                discrepancies.append(
                    Discrepancy(
                        type="missing_in_gateway",
                        payment_id=internal.payment_id,
                        gateway_payment_id=gw_id,
                        internal_amount=internal.amount,
                        gateway_amount=0,
                        currency=internal.currency,
                        severity="warning",
                    )
                )
            elif internal.amount != gateway_map[gw_id].amount:
                discrepancies.append(
                    Discrepancy(
                        type="amount_mismatch",
                        payment_id=internal.payment_id,
                        gateway_payment_id=gw_id,
                        internal_amount=internal.amount,
                        gateway_amount=gateway_map[gw_id].amount,
                        currency=internal.currency,
                        severity="critical"
                        if abs(internal.amount - gateway_map[gw_id].amount) > 100
                        else "warning",
                    )
                )
            else:
                matched += 1

        # Check gateway-only entries (potential fraud risk)
        for gw_id, gateway_entry in gateway_map.items():
            if gw_id not in internal_map:
                discrepancies.append(
                    Discrepancy(
                        type="missing_in_internal",
                        payment_id="UNKNOWN",
                        gateway_payment_id=gw_id,
                        internal_amount=0,
                        gateway_amount=gateway_entry.amount,
                        currency=gateway_entry.currency,
                        severity="critical",
                    )
                )

        total_discrepancy_amount = sum(
            abs(d.internal_amount - d.gateway_amount) for d in discrepancies
        )

        logger.info(
            "reconciliation_complete",
            date=str(target_date),
            gateway=gateway,
            total=len(internal_entries),
            matched=matched,
            discrepancies=len(discrepancies),
            total_discrepancy_amount=total_discrepancy_amount,
        )

        return {
            "matched": matched,
            "discrepancies": [d.__dict__ for d in discrepancies],
            "total_discrepancy_amount": total_discrepancy_amount,
        }

    async def _get_internal_entries(
        self, target_date: date, gateway: str
    ) -> List[LedgerEntry]:
        """Query internal payment DB for settled payments on target date."""
        return []  # Production: query payment DB

    async def _get_gateway_entries(
        self, target_date: date, gateway: str
    ) -> List[LedgerEntry]:
        """Fetch gateway settlement report (SFTP file or API call)."""
        return []  # Production: parse Stripe/Adyen settlement CSV
