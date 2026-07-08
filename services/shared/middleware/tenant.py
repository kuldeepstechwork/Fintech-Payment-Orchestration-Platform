"""
Multi-tenant middleware: extracts and validates tenant context from JWT.
Propagates tenant_id through entire request lifecycle.
"""

from fastapi import Request, HTTPException, status
from starlette.middleware.base import BaseHTTPMiddleware
import jwt
from typing import Optional
import structlog
from contextvars import ContextVar

logger = structlog.get_logger(__name__)

# Context variable for tenant isolation — propagates through async calls
current_tenant_id: ContextVar[Optional[str]] = ContextVar(
    "current_tenant_id", default=None
)
current_merchant_id: ContextVar[Optional[str]] = ContextVar(
    "current_merchant_id", default=None
)


class TenantContext:
    """Thread-safe tenant context for the current request."""

    def __init__(self, tenant_id: str, merchant_id: str, plan: str):
        self.tenant_id = tenant_id
        self.merchant_id = merchant_id
        self.plan = plan


class TenantMiddleware(BaseHTTPMiddleware):
    """
    Extracts tenant context from JWT and injects into request state.
    All downstream services use request.state.tenant for data isolation.
    """

    EXCLUDED_PATHS = {"/health", "/metrics", "/docs", "/openapi.json", "/redoc"}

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
            tenant_ctx = self._decode_tenant_context(token)
            request.state.tenant = tenant_ctx

            # Set context variables for propagation into async tasks
            token_t = current_tenant_id.set(tenant_ctx.tenant_id)
            token_m = current_merchant_id.set(tenant_ctx.merchant_id)

            # Structured logging: bind tenant context
            logger.bind(
                tenant_id=tenant_ctx.tenant_id,
                merchant_id=tenant_ctx.merchant_id,
            )

            response = await call_next(request)

            # Reset context
            current_tenant_id.reset(token_t)
            current_merchant_id.reset(token_m)

            return response

        except jwt.ExpiredSignatureError:
            raise HTTPException(status_code=401, detail="Token has expired")
        except jwt.InvalidTokenError as e:
            raise HTTPException(status_code=401, detail=f"Invalid token: {e}")

    def _extract_token(self, request: Request) -> Optional[str]:
        auth_header = request.headers.get("Authorization", "")
        if auth_header.startswith("Bearer "):
            return auth_header[7:]
        # Also check API key header — translate to JWT context via merchant lookup
        api_key = request.headers.get("X-API-Key")
        if api_key:
            return self._api_key_to_token(api_key)
        return None

    def _decode_tenant_context(self, token: str) -> TenantContext:
        import os

        secret = os.environ["JWT_SECRET_KEY"]
        payload = jwt.decode(token, secret, algorithms=["RS256", "HS256"])
        return TenantContext(
            tenant_id=payload["tenant_id"],
            merchant_id=payload["merchant_id"],
            plan=payload.get("plan", "basic"),
        )

    def _api_key_to_token(self, api_key: str) -> Optional[str]:
        # In production: lookup API key in Redis cache → DB → return JWT context
        # This is a simplified placeholder
        return None
