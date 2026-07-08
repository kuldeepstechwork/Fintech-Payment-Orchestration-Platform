"""API key management — create, list, revoke."""

import secrets
from uuid import UUID
from fastapi import APIRouter
from pydantic import BaseModel

router = APIRouter()


class ApiKeyResponse(BaseModel):
    key_id: UUID
    key: str  # Shown ONCE on creation
    key_prefix: str
    environment: str
    scopes: list


@router.post("/{merchant_id}/api-keys", response_model=ApiKeyResponse, status_code=201)
async def create_api_key(merchant_id: UUID, environment: str = "live"):
    """Create a new API key. The full key is shown only once."""
    raw_key = f"pk_{environment}_{secrets.token_urlsafe(32)}"
    # TODO: persist hashlib.sha256(raw_key.encode()).hexdigest() (never the raw key) for later validation
    key_prefix = raw_key[:16]
    from uuid import uuid4

    return ApiKeyResponse(
        key_id=uuid4(),
        key=raw_key,
        key_prefix=key_prefix,
        environment=environment,
        scopes=["payments:read", "payments:write", "refunds:write"],
    )


@router.delete("/{merchant_id}/api-keys/{key_id}", status_code=204)
async def revoke_api_key(merchant_id: UUID, key_id: UUID):
    """Revoke an API key immediately."""
    pass
