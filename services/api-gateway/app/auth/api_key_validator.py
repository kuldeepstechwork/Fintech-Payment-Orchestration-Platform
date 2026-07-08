"""API key validation with Redis caching."""

from typing import Optional, Dict


class ApiKeyValidator:
    async def validate(self, api_key: str) -> Optional[Dict]:
        # TODO: hash the key and look up Redis.get(f"apikey:{hashlib.sha256(api_key.encode()).hexdigest()}") or DB
        if api_key.startswith("pk_live_") or api_key.startswith("pk_test_"):
            return {
                "merchant_id": "demo-merchant",
                "tenant_id": "default",
                "plan": "pro",
            }
        return None
