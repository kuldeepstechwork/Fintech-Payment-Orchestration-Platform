from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from uuid import UUID
from typing import Optional
from app.database import get_db

router = APIRouter()


class CaptureRequest(BaseModel):
    amount: Optional[int] = Field(
        None,
        gt=0,
        description="Capture amount. Omit to capture full authorized amount.",
    )


@router.post("/{payment_id}/capture", status_code=200)
async def capture_payment(payment_id: UUID, body: CaptureRequest, db=Depends(get_db)):
    """Capture a previously authorized payment (manual capture flow)."""
    from app.models.payment import Payment, PaymentStatus

    payment = await db.get(Payment, payment_id)
    if not payment:
        raise HTTPException(404, "Payment not found")
    if payment.status != PaymentStatus.AUTHORIZED.value:
        raise HTTPException(422, f"Cannot capture payment in status {payment.status}")
    capture_amount = body.amount or payment.amount
    from app.gateway.adapters import get_gateway_adapter

    adapter = get_gateway_adapter(payment.gateway)
    await adapter.capture(payment.gateway_payment_id, capture_amount)
    payment.status = PaymentStatus.CAPTURED.value
    payment.captured_amount = capture_amount
    await db.commit()
    return {
        "payment_id": str(payment_id),
        "captured_amount": capture_amount,
        "status": "captured",
    }
