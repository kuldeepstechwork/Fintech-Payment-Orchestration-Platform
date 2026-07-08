"""
JWT validation with revocation checking.
Called on every request through the API Gateway.
"""

import os
from datetime import datetime, timezone
import structlog
import jwt
from fastapi import HTTPException, Request
from redis.asyncio import Redis
from .token_revocation import RedisTokenRevocationStore

logger = structlog.get_logger()

JWT_PUBLIC_KEY = os.environ["JWT_PUBLIC_KEY"]  # RS256 public key PEM
JWT_ALGORITHM = "RS256"
JWT_AUDIENCE = os.getenv("JWT_AUDIENCE", "payment-platform")


class JWTValidator:
    def __init__(self, redis: Redis):
        self.revocation_store = RedisTokenRevocationStore(redis)

    async def validate_and_extract(self, token: str, request: Request) -> dict:
        """
        Validates JWT and returns claims dict.
        Raises HTTPException(401) on any failure.
        """
        try:
            claims = jwt.decode(
                token,
                JWT_PUBLIC_KEY,
                algorithms=[JWT_ALGORITHM],
                audience=JWT_AUDIENCE,
            )
        except jwt.ExpiredSignatureError:
            raise HTTPException(status_code=401, detail="Token expired")
        except jwt.InvalidTokenError as e:
            raise HTTPException(status_code=401, detail=f"Invalid token: {str(e)}")

        jti = claims.get("jti")
        if jti and await self.revocation_store.is_revoked(jti):
            logger.warning(
                "revoked_token_used", jti=jti, merchant_id=claims.get("merchant_id")
            )
            raise HTTPException(status_code=401, detail="Token has been revoked")

        merchant_id = claims.get("merchant_id")
        issued_at_ts = claims.get("iat")
        if merchant_id and issued_at_ts:
            issued_at = datetime.fromtimestamp(issued_at_ts, tz=timezone.utc)
            if await self.revocation_store.is_merchant_revoked(merchant_id, issued_at):
                raise HTTPException(
                    status_code=401,
                    detail="All tokens for this merchant have been revoked",
                )

        return claims

    async def inject_headers(self, claims: dict, request: Request) -> None:
        """Inject validated claims as headers for downstream services."""
        request.state.merchant_id = claims.get("merchant_id", "")
        request.state.tenant_id = claims.get("tenant_id", "")
        request.state.scopes = claims.get("scopes", [])
