"""
Multi-tenant middleware: extracts and validates tenant context from JWT.
Propagates tenant_id/merchant_id/plan through the request lifecycle.

Local adaptation of services/shared/middleware/tenant.py — see CLAUDE.md's
"Multi-tenancy" section for why payment-service carries its own copy instead
of importing the shared package (Docker build context for each service does
not include services/shared), and for how this copy has already diverged
from the shared version (X-Merchant-Plan header support).
"""

from fastapi import Request, status
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware
import jwt
from typing import Optional
from contextvars import ContextVar
import structlog

from app.config import Settings

logger = structlog.get_logger(__name__)
settings = Settings()

# Context variable for tenant isolation — propagates through async calls
# without threading tenant context through every function signature.
current_tenant_id: ContextVar[Optional[str]] = ContextVar(
    "current_tenant_id", default=None
)
current_merchant_id: ContextVar[Optional[str]] = ContextVar(
    "current_merchant_id", default=None
)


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

    EXCLUDED_PATHS = {
        "/health",
        "/ready",
        "/metrics",
        "/docs",
        "/openapi.json",
        "/redoc",
    }

    async def dispatch(self, request: Request, call_next):
        if request.url.path in self.EXCLUDED_PATHS:
            return await call_next(request)

        token = self._extract_token(request)
        if not token:
            # Raising HTTPException here would not work as intended: this
            # middleware sits outside Starlette's ExceptionMiddleware in the
            # stack (added via app.add_middleware), so an exception raised
            # before call_next bypasses FastAPI's exception handling and
            # surfaces as a generic 500. Return the response directly instead.
            return JSONResponse(
                status_code=status.HTTP_401_UNAUTHORIZED,
                content={"detail": "Missing authentication token"},
                headers={"WWW-Authenticate": "Bearer"},
            )

        try:
            tenant = self._decode_tenant_context(token, request)
        except jwt.ExpiredSignatureError:
            return JSONResponse(
                status_code=401, content={"detail": "Token has expired"}
            )
        except jwt.InvalidTokenError as e:
            return JSONResponse(
                status_code=401, content={"detail": f"Invalid token: {e}"}
            )

        request.state.tenant = tenant
        token_t = current_tenant_id.set(tenant.tenant_id)
        token_m = current_merchant_id.set(tenant.merchant_id)
        try:
            return await call_next(request)
        finally:
            current_tenant_id.reset(token_t)
            current_merchant_id.reset(token_m)

    def _extract_token(self, request: Request) -> Optional[str]:
        auth_header = request.headers.get("Authorization", "")
        if auth_header.startswith("Bearer "):
            return auth_header[7:]
        return None

    def _decode_tenant_context(self, token: str, request: Request) -> TenantContext:
        payload = jwt.decode(
            token,
            settings.JWT_SECRET_KEY,
            algorithms=[settings.JWT_ALGORITHM],
            options={"verify_aud": False},
        )
        # api-gateway forwards the merchant's plan as an X-Merchant-Plan
        # header (see services/api-gateway/app/main.py), not as a JWT claim —
        # prefer it when present. Falling back to a JWT `plan` claim keeps
        # this middleware usable in tests/tools that encode plan directly
        # into the token instead of going through api-gateway.
        plan = request.headers.get("X-Merchant-Plan") or payload.get("plan", "basic")
        return TenantContext(
            tenant_id=payload.get("tenant_id", "default"),
            merchant_id=payload.get(
                "merchant_id", "00000000-0000-0000-0000-000000000000"
            ),
            plan=plan,
        )
