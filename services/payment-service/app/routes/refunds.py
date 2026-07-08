from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from uuid import UUID
from typing import Optional
from app.database import get_db

router = APIRouter()


class RefundRequest(BaseModel):
    amount: Optional[int] = Field(
        None, gt=0, description="Partial refund amount. Omit for full refund."
    )
    reason: Optional[str] = Field(None, max_length=500)


@router.post("/{payment_id}/refunds", status_code=201)
async def create_refund(payment_id: UUID, body: RefundRequest, db=Depends(get_db)):
    """Initiate a full or partial refund."""
    from app.models.payment import Payment, PaymentStatus

    payment = await db.get(Payment, payment_id)
    if not payment:
        raise HTTPException(404, "Payment not found")
    if payment.status not in (
        PaymentStatus.CAPTURED.value,
        PaymentStatus.SETTLED.value,
    ):
        raise HTTPException(422, f"Cannot refund payment in status {payment.status}")
    refund_amount = body.amount or payment.amount
    if refund_amount > (payment.amount - payment.refunded_amount):
        raise HTTPException(422, "Refund amount exceeds available balance")
    # Delegate to gateway adapter
    from app.gateway.adapters import get_gateway_adapter

    adapter = get_gateway_adapter(payment.gateway)
    result = await adapter.refund(payment.gateway_payment_id, refund_amount)
    payment.refunded_amount += refund_amount
    payment.status = (
        PaymentStatus.REFUNDED.value
        if payment.refunded_amount == payment.amount
        else PaymentStatus.PARTIALLY_REFUNDED.value
    )
    await db.commit()
    return {
        "refund_id": result.get("id"),
        "amount": refund_amount,
        "status": "succeeded",
    }
