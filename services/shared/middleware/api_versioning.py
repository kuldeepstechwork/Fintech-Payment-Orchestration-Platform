"""
API versioning middleware for FastAPI.

Behavior:
- /v1/* endpoints: adds Deprecation: true, Sunset, Link headers
- /v2/* endpoints: no deprecation headers
- All responses: adds API-Version header
- Tracks version usage in Prometheus

The Sunset date signals when /v1 will stop working.
The Link header points to the v2 equivalent.
This gives API consumers time to migrate.

Usage in FastAPI app:
    app.add_middleware(APIVersioningMiddleware)
"""

from typing import Callable
from fastapi import Request
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import Response as StarletteResponse
from prometheus_client import Counter
import structlog

logger = structlog.get_logger()

# /v1 sunset date — communicate to merchants 6 months in advance
V1_SUNSET_DATE = "2026-12-31T23:59:59Z"
V1_DEPRECATION_NOTICE = "true"

# Prometheus metric: track which API version clients are using
api_version_requests = Counter(
    "api_requests_by_version_total",
    "API requests broken down by version",
    ["version", "path_prefix", "method"],
)


class APIVersioningMiddleware(BaseHTTPMiddleware):
    """
    Adds API versioning headers to all responses.
    For v1 endpoints, signals deprecation with standard HTTP headers.
    """

    async def dispatch(
        self, request: Request, call_next: Callable
    ) -> StarletteResponse:
        response = await call_next(request)
        path = request.url.path

        if path.startswith("/v1/"):
            # RFC 8594 Sunset header + RFC 8288 Link relation
            response.headers["Deprecation"] = V1_DEPRECATION_NOTICE
            response.headers["Sunset"] = V1_SUNSET_DATE

            # Link to v2 equivalent
            v2_path = path.replace("/v1/", "/v2/", 1)
            response.headers["Link"] = f'<{v2_path}>; rel="successor-version"'

            version = "v1"
        elif path.startswith("/v2/"):
            version = "v2"
        else:
            version = "unknown"

        # Standard API-Version header (similar to GitHub, Stripe conventions)
        response.headers["API-Version"] = version

        # Track version usage
        path_prefix = (
            "/v1"
            if path.startswith("/v1/")
            else "/v2"
            if path.startswith("/v2/")
            else "/other"
        )
        api_version_requests.labels(
            version=version,
            path_prefix=path_prefix,
            method=request.method,
        ).inc()

        return response
