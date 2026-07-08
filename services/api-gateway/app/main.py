"""
API Gateway — Single entry point for all external API calls.
Implements: Auth, Rate Limiting, Request Routing, Response Caching, Observability.

Architecture: FastAPI + httpx for async reverse proxy.
Does NOT use Nginx as a pure proxy — we need Python logic for:
- JWT decoding and tenant extraction
- Redis-based rate limiting
- API key validation with DB lookup
- Request ID injection and correlation
"""

import uuid
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, HTTPException, Header
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
import httpx
import structlog
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from prometheus_fastapi_instrumentator import Instrumentator

from app.auth.jwt_validator import JWTValidator
from app.auth.api_key_validator import ApiKeyValidator
from app.middleware.rate_limiter import RateLimiter
from app.config import Settings

logger = structlog.get_logger(__name__)
settings = Settings()

UPSTREAM_SERVICES = {
    "/v1/payments": settings.PAYMENT_SERVICE_URL,
    "/v1/refunds": settings.PAYMENT_SERVICE_URL,
    "/v1/captures": settings.PAYMENT_SERVICE_URL,
    "/v1/merchants": settings.MERCHANT_SERVICE_URL,
    "/v1/settlements": settings.SETTLEMENT_SERVICE_URL,
    "/v1/reconciliation": settings.RECONCILIATION_SERVICE_URL,
    "/v1/ai-ops": settings.AI_OPS_SERVICE_URL,
}


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.http_client = httpx.AsyncClient(timeout=httpx.Timeout(30.0))
    app.state.jwt_validator = JWTValidator()
    app.state.api_key_validator = ApiKeyValidator()
    app.state.rate_limiter = RateLimiter()
    logger.info("api_gateway_starting")
    yield
    await app.state.http_client.aclose()
    logger.info("api_gateway_stopping")


app = FastAPI(
    title="Payment Platform API Gateway",
    description="Single entry point for Payment Orchestration Platform",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"]
)
FastAPIInstrumentor.instrument_app(app)
Instrumentator().instrument(app).expose(app)


@app.get("/health")
async def health():
    return {"status": "healthy", "service": "api-gateway"}


@app.api_route("/{path:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"])
async def proxy(
    path: str,
    request: Request,
    authorization: str = Header(None),
    x_api_key: str = Header(None, alias="X-API-Key"),
    idempotency_key: str = Header(None, alias="Idempotency-Key"),
):
    """
    Reverse proxy with auth, rate limiting, and request enrichment.
    """
    request_id = str(uuid.uuid4())
    full_path = f"/{path}"

    with structlog.contextvars.bound_contextvars(request_id=request_id, path=full_path):
        # 1. Authentication
        merchant_context = None
        if authorization and authorization.startswith("Bearer "):
            token = authorization[7:]
            merchant_context = await request.app.state.jwt_validator.validate(token)
        elif x_api_key:
            merchant_context = await request.app.state.api_key_validator.validate(
                x_api_key
            )
        else:
            raise HTTPException(401, "Authentication required")

        if not merchant_context:
            raise HTTPException(401, "Invalid credentials")

        # 2. Rate limiting
        allowed = await request.app.state.rate_limiter.check(
            merchant_id=merchant_context["merchant_id"],
            plan=merchant_context.get("plan", "basic"),
            endpoint=full_path,
        )
        if not allowed:
            raise HTTPException(429, "Rate limit exceeded")

        # 3. Route to upstream service
        upstream_url = _resolve_upstream(full_path)
        if not upstream_url:
            raise HTTPException(404, f"Unknown API path: {full_path}")

        # 4. Forward request with enriched headers
        body = await request.body()
        forward_headers = dict(request.headers)
        forward_headers.update(
            {
                "X-Request-Id": request_id,
                "X-Merchant-Id": merchant_context["merchant_id"],
                "X-Tenant-Id": merchant_context["tenant_id"],
                "X-Merchant-Plan": merchant_context.get("plan", "basic"),
                "X-Forwarded-For": request.client.host if request.client else "",
            }
        )
        # Remove host header to prevent issues
        forward_headers.pop("host", None)

        target_url = f"{upstream_url}{full_path}{'?' + str(request.query_params) if request.query_params else ''}"

        try:
            upstream_response = await request.app.state.http_client.request(
                method=request.method,
                url=target_url,
                content=body,
                headers=forward_headers,
            )
        except httpx.TimeoutException:
            logger.error("upstream_timeout", service=upstream_url, path=full_path)
            raise HTTPException(504, "Upstream service timeout")
        except httpx.NetworkError as e:
            logger.error("upstream_network_error", error=str(e))
            raise HTTPException(503, "Upstream service unavailable")

        # 5. Return response with added headers
        response_headers = dict(upstream_response.headers)
        response_headers["X-Request-Id"] = request_id
        response_headers["X-Powered-By"] = "PaymentPlatform/1.0"

        return JSONResponse(
            content=upstream_response.json() if upstream_response.content else {},
            status_code=upstream_response.status_code,
            headers=response_headers,
        )


def _resolve_upstream(path: str) -> str:
    for prefix, url in UPSTREAM_SERVICES.items():
        if path.startswith(prefix):
            return url
    return None
