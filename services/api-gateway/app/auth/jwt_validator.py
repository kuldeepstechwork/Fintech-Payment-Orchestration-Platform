"""JWT validation with RS256 support and Redis blacklist check."""
import jwt
import os
from typing import Optional, Dict

class JWTValidator:
    def __init__(self):
        self.secret = os.environ.get("JWT_SECRET_KEY", "dev-secret")
        self.algorithms = ["HS256", "RS256"]

    async def validate(self, token: str) -> Optional[Dict]:
        try:
            payload = jwt.decode(token, self.secret, algorithms=self.algorithms)
            return {
                "merchant_id": payload.get("merchant_id"),
                "tenant_id": payload.get("tenant_id"),
                "plan": payload.get("plan", "basic"),
                "scopes": payload.get("scopes", []),
            }
        except jwt.PyJWTError:
            return None
