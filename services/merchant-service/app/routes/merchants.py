"""Merchant CRUD routes."""
from uuid import UUID, uuid4
from typing import Optional, List
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, EmailStr, Field
from datetime import datetime
import structlog

logger = structlog.get_logger(__name__)
router = APIRouter()


class CreateMerchantRequest(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    email: EmailStr
    business_name: str = Field(min_length=1, max_length=255)
    business_type: Optional[str] = None
    country: str = Field(min_length=2, max_length=2)
    currency: str = Field(default="USD", min_length=3, max_length=3)
    plan: str = Field(default="basic", pattern="^(basic|pro|enterprise)$")


class MerchantResponse(BaseModel):
    id: UUID
    name: str
    email: str
    business_name: str
    status: str
    plan: str
    country: str
    currency: str
    created_at: datetime

    class Config:
        from_attributes = True


@router.post("", response_model=MerchantResponse, status_code=201)
async def create_merchant(body: CreateMerchantRequest):
    """Onboard a new merchant. Triggers KYB verification workflow."""
    from app.models.merchant import Merchant
    logger.info("merchant_onboarding", email=body.email, plan=body.plan)
    # In production: trigger KYB workflow via external service
    merchant = Merchant(id=uuid4(), tenant_id="default", **body.model_dump())
    return MerchantResponse.model_validate(merchant)


@router.get("/{merchant_id}", response_model=MerchantResponse)
async def get_merchant(merchant_id: UUID):
    raise HTTPException(404, "Merchant not found")  # Placeholder


@router.patch("/{merchant_id}/routing-rules")
async def update_routing_rules(merchant_id: UUID, rules: dict):
    """Update merchant's gateway routing preferences."""
    return {"merchant_id": str(merchant_id), "routing_rules": rules}
