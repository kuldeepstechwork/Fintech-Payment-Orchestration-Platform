"""
Multi-tenant middleware: extracts and validates tenant context from JWT.
Propagates tenant_id/merchant_id/plan through the request lifecycle.

Local adaptation of services/shared/middleware/tenant.py — see CLAUDE.md /
ARCHITECTURE_REVIEW.md follow-up note on why payment-service carries its own
copy instead of importing the shared package (Docker build context for each
service does not include services/shared).
"""
from fastapi import Request, HTTPException, status
from starlette.middleware.base import BaseHTTPMiddleware
import jwt
from typing import Optional
import structlog

from app.config import Settings

logger = structlog.get_logger(__name__)
settings = Settings()


class TenantContext:
    """Tenant context for the current request."""

    def __init__(self, tenant_id: str, merchant_id: str, plan: str):
        self.tenant_id = tenant_id
        self.merchant_id = merchant_id
        self.plan = plan


class TenantMiddleware(BaseHTTPMiddleware):
    """
    Extracts tenant context from the JWT and injects it into request.state.tenant.
    Routes read request.state.tenant for merchant scoping and tier-based bulkhead routing.
    """

    EXCLUDED_PATHS = {"/health", "/ready", "/metrics", "/docs", "/openapi.json", "/redoc"}

    async def dispatch(self, request: Request, call_next):
        if request.url.path in self.EXCLUDED_PATHS:
            return await call_next(request)

        token = self._extract_token(request)
        if not token:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Missing authentication token",
                headers={"WWW-Authenticate": "Bearer"},
            )

        try:
            request.state.tenant = self._decode_tenant_context(token)
        except jwt.ExpiredSignatureError:
            raise HTTPException(status_code=401, detail="Token has expired")
        except jwt.InvalidTokenError as e:
            raise HTTPException(status_code=401, detail=f"Invalid token: {e}")

        return await call_next(request)

    def _extract_token(self, request: Request) -> Optional[str]:
        auth_header = request.headers.get("Authorization", "")
        if auth_header.startswith("Bearer "):
            return auth_header[7:]
        return None

    def _decode_tenant_context(self, token: str) -> TenantContext:
        payload = jwt.decode(
            token,
            settings.JWT_SECRET_KEY,
            algorithms=[settings.JWT_ALGORITHM],
            options={"verify_aud": False},
        )
        return TenantContext(
            tenant_id=payload.get("tenant_id", "default"),
            merchant_id=payload.get("merchant_id", "00000000-0000-0000-0000-000000000000"),
            plan=payload.get("plan", "basic"),
        )
