"""
Reconciliation Service — Daily ledger balancing between internal records and gateway reports.
Detects discrepancies: missing transactions, amount mismatches, duplicate entries.
"""

from fastapi import FastAPI
import structlog

logger = structlog.get_logger(__name__)
app = FastAPI(title="Reconciliation Service", version="1.0.0")


@app.get("/health")
async def health():
    return {"status": "healthy", "service": "reconciliation-service"}


@app.post("/v1/reconciliation/run")
async def trigger_reconciliation(date: str = None):
    """Manually trigger reconciliation for a date (default: yesterday)."""
    from datetime import datetime, timedelta

    target_date = date or (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d")
    return {"job_id": "rec_job_123", "date": target_date, "status": "QUEUED"}


@app.get("/v1/reconciliation/reports/{date}")
async def get_reconciliation_report(date: str):
    """Get reconciliation report for a specific date."""
    return {
        "date": date,
        "total_transactions": 98234,
        "matched": 98189,
        "discrepancies": 45,
        "discrepancy_types": {
            "amount_mismatch": 12,
            "missing_in_gateway": 18,
            "missing_in_internal": 15,
        },
        "total_discrepancy_amount": 45670,
        "status": "COMPLETED",
    }
